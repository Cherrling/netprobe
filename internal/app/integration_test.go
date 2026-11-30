package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	native "netprobe/internal/storage/clickhouse"
)

// The switch closes real Native TCP connections and refuses new ones while the
// database itself remains available to the independent reference-query client.
type networkSwitch struct {
	listener  net.Listener
	upstream  string
	available atomic.Bool
	mu        sync.Mutex
	clients   map[net.Conn]struct{}
	workers   sync.WaitGroup
}

func newSwitch(t *testing.T, upstream string) *networkSwitch {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &networkSwitch{listener: l, upstream: upstream, clients: make(map[net.Conn]struct{})}
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.clients[c] = struct{}{}
			s.mu.Unlock()
			s.workers.Add(1)
			go func() {
				defer s.workers.Done()
				defer func() { c.Close(); s.mu.Lock(); delete(s.clients, c); s.mu.Unlock() }()
				if !s.available.Load() {
					return
				}
				peer, err := net.DialTimeout("tcp", s.upstream, time.Second)
				if err != nil {
					return
				}
				defer peer.Close()
				done := make(chan struct{})
				go func() { io.Copy(peer, c); peer.Close(); close(done) }()
				io.Copy(c, peer)
				c.Close()
				<-done
			}()
		}
	}()
	t.Cleanup(func() { l.Close(); s.set(false); s.workers.Wait() })
	return s
}
func (s *networkSwitch) set(available bool) {
	s.available.Store(available)
	if !available {
		s.mu.Lock()
		for c := range s.clients {
			c.Close()
		}
		s.mu.Unlock()
	}
}

type process struct {
	cmd         *exec.Cmd
	out, errOut bytes.Buffer
	done        chan struct{}
	err         error
}

func startProcess(t *testing.T, binary, path string) *process {
	t.Helper()
	p := &process{cmd: exec.Command(binary, "run", "--config", path), done: make(chan struct{})}
	p.cmd.Stdout = &p.out
	p.cmd.Stderr = &p.errOut
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			p.cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}
func eventually(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !predicate() {
		if time.Now().After(deadline) {
			t.Fatal("integration condition timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func segmentCount(dir string) int {
	files, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	n := 0
	for _, f := range files {
		if strings.HasSuffix(f.Name(), ".npq") {
			n++
		}
	}
	return n
}

func TestThreeProcessesOutageRecoveryAndRestart(t *testing.T) {
	binary := os.Getenv("NETPROBE_BIN")
	address := os.Getenv("NETPROBE_CH_ADDR")
	if binary == "" || address == "" {
		t.Skip("requires scripts/test-clickhouse.sh")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := ch.Open(&ch.Options{Addr: []string{address}, Auth: ch.Auth{Database: "default", Username: "test", Password: "local-test-only"}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	database := fmt.Sprintf("netprobe_app_%d", time.Now().UnixNano())
	if err = admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP DATABASE "+database+" SYNC")
	ddl, err := native.MigrationSQL(database)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	network := newSwitch(t, address)
	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var accepts atomic.Uint64
	acceptedDone := make(chan struct{})
	go func() {
		defer close(acceptedDone)
		for {
			c, e := target.Accept()
			if e != nil {
				return
			}
			accepts.Add(1)
			c.Close()
		}
	}()
	defer func() { target.Close(); <-acceptedDone }()
	port := target.Addr().(*net.TCPAddr).Port
	dirs := make([]string, 3)
	paths := make([]string, 3)
	for node := 0; node < 3; node++ {
		dir := t.TempDir()
		dirs[node] = filepath.Join(dir, "spool")
		paths[node] = filepath.Join(dir, "config.yaml")
		yaml := fmt.Sprintf(`node:
  id: process-%d
clickhouse:
  addresses: [%q]
  database: %s
  username: test
  password: local-test-only
  connect_timeout: 100ms
writer:
  batch_size: 1
  buffer_batches: 2
  flush_interval: 20ms
  write_timeout: 2s
spool:
  directory: %s
  max_size: 4MiB
  segment_size: 64KiB
runtime:
  max_inflight: 16
  tcp_max_inflight: 16
  max_buffered_samples: 128
  shutdown_timeout: 5s
targets:
  - id: continuous
    host: 127.0.0.1
    protocol: tcp
    port: %d
    interval: 20ms
    window: 100ms
    timeout: 50ms
  - id: burst
    host: 127.0.0.1
    protocol: tcp
    port: %d
    mode: burst
    interval: 200ms
    count: 3
    packet_interval: 20ms
    timeout: 50ms
`, node, network.listener.Addr().String(), database, dirs[node], port, port)
		if err = os.WriteFile(paths[node], []byte(yaml), 0600); err != nil {
			t.Fatal(err)
		}
	}
	count := func() uint64 {
		var n uint64
		if e := admin.QueryRow(ctx, "SELECT sum(length(status))+sum(gap_count) FROM "+database+".events_v1 FINAL").Scan(&n); e != nil {
			t.Fatal(e)
		}
		return n
	}
	planned := make([]uint64, 3)
	sent := make([]uint64, 3)
	for phase := 0; phase < 3; phase++ {
		network.set(phase == 2)
		processes := make([]*process, 3)
		for node := range processes {
			processes[node] = startProcess(t, binary, paths[node])
		}
		if phase < 2 {
			eventually(t, func() bool {
				for _, dir := range dirs {
					if segmentCount(dir) < 3 {
						return false
					}
				}
				return true
			})
			if phase == 0 {
				if count() != 0 {
					t.Fatal("blocked database path delivered data")
				}
				if accepts.Load() < 20 {
					t.Fatal("database outage stopped probing")
				}
				network.set(true)
				eventually(t, func() bool { return count() >= 30 })
			}
		} else {
			expected := planned[0] + planned[1] + planned[2]
			eventually(t, func() bool {
				var nodes uint64
				if err := admin.QueryRow(ctx, "SELECT count() FROM (SELECT node FROM "+database+".events_v1 FINAL GROUP BY node HAVING uniqExact(run_id)=3)").Scan(&nodes); err != nil {
					t.Fatal(err)
				}
				return nodes == 3 && count() > expected
			})
		}
		// Concurrent SIGTERM requests avoid adding unrelated probe time while waiting.
		for _, p := range processes {
			p.cmd.Process.Signal(syscall.SIGTERM)
		}
		for node, p := range processes {
			n, s := processCounters(t, p)
			planned[node] += n
			sent[node] += s
		}
		if phase == 1 {
			for _, dir := range dirs {
				if segmentCount(dir) == 0 {
					t.Fatal("offline shutdown did not retain data")
				}
			}
		}
		if phase != 1 {
			for node, dir := range dirs {
				if segmentCount(dir) != 0 {
					t.Fatalf("healthy shutdown did not drain spool: %s", processes[node].out.String())
				}
			}
		}
	}
	for node := 0; node < 3; node++ {
		var actualPlanned, actualSent, runs uint64
		sql := "SELECT sum(length(status))+sum(gap_count),sum(arraySum(sent)),uniqExact(run_id) FROM " + database + ".events_v1 FINAL WHERE node=?"
		if err = admin.QueryRow(ctx, sql, fmt.Sprintf("process-%d", node)).Scan(&actualPlanned, &actualSent, &runs); err != nil {
			t.Fatal(err)
		}
		if actualPlanned != planned[node] || actualSent != sent[node] || runs != 3 {
			t.Fatalf("node=%d planned %d/%d sent %d/%d runs %d", node, actualPlanned, planned[node], actualSent, sent[node], runs)
		}
		t.Logf("node=%d process_runs=%d planned=%d sent=%d; exact counters after network recovery and disk replay", node, runs, actualPlanned, actualSent)
	}
}

func processCounters(t *testing.T, p *process) (planned, sent uint64) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(8 * time.Second):
		p.cmd.Process.Kill()
		<-p.done
		t.Fatal("CLI shutdown timed out")
	}
	if p.err != nil {
		t.Fatalf("CLI failed: %v\n%s\n%s", p.err, p.out.String(), p.errOut.String())
	}
	scan := bufio.NewScanner(bytes.NewReader(p.out.Bytes()))
	found := false
	for scan.Scan() {
		var e struct {
			Msg           string `json:"msg"`
			Planned, Sent uint64
			Clean         bool
			Dropped       uint64 `json:"dropped_records"`
			Slots         uint64 `json:"dropped_slots"`
		}
		if err := json.Unmarshal(scan.Bytes(), &e); err != nil {
			t.Fatal(err)
		}
		if e.Msg == "probe engine stopped" {
			found = true
			planned = e.Planned
			sent = e.Sent
			if !e.Clean || e.Dropped != 0 || e.Slots != 0 {
				t.Fatalf("engine lost data: %s", scan.Bytes())
			}
		}
		if e.Msg == "storage records not retained" || e.Msg == "unconsumed engine record lost" {
			t.Fatalf("storage loss: %s", scan.Bytes())
		}
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if !found || planned == 0 {
		t.Fatalf("missing final counters: %s", p.out.String())
	}
	return planned, sent
}
