package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"netprobe/internal/spool"
)

// This test fills only the harness's tiny isolated tmpfs, never the host's disk.
// The real CLI runs without capabilities and with an unreachable database.
func TestCLIDiskFailureAndCorruption(t *testing.T) {
	root, binary := os.Getenv("NETPROBE_APP_DISK_DIR"), os.Getenv("NETPROBE_BIN")
	if root == "" || binary == "" {
		t.Skip("requires scripts/test-app-disk.sh")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != 0x01021994 || fs.Blocks*uint64(fs.Bsize) > 4<<20 {
		t.Fatal("refusing to fill anything except a <=4 MiB tmpfs")
	}
	dir, err := os.MkdirTemp(root, "app-disk-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	queueDir := filepath.Join(dir, "queue")
	path := filepath.Join(t.TempDir(), "config.yaml")
	yaml := fmt.Sprintf(`node:
  id: disk-test
clickhouse:
  addresses: [127.0.0.1:1]
  username: test
  database: test
  connect_timeout: 50ms
writer:
  batch_size: 1
  buffer_batches: 2
  flush_interval: 20ms
  write_timeout: 50ms
spool:
  directory: %s
  max_size: 4MiB
  segment_size: 64KiB
runtime:
  max_inflight: 16
  tcp_max_inflight: 16
  max_buffered_samples: 128
  shutdown_timeout: 2s
targets:
  - id: local-refused
    host: 127.0.0.1
    protocol: tcp
    port: 1
    interval: 20ms
    window: 100ms
    timeout: 50ms
`, queueDir)
	if err = os.WriteFile(path, []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	p := startProcess(t, binary, path)
	eventually(t, func() bool { return segmentCount(queueDir) >= 3 })
	// Freeze the producer before snapshot/fill so existing committed files can be
	// compared byte-for-byte and no application write races the filler allocation.
	if err = p.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
		if err != nil {
			t.Fatal(err)
		}
		return bytes.Contains(status, []byte("\nState:\tT"))
	})
	before := diskSegments(t, queueDir)
	filler := filepath.Join(dir, "fill")
	file, err := os.Create(filler)
	if err != nil {
		t.Fatal(err)
	}
	block := make([]byte, 4096)
	for {
		if _, err = file.Write(block); err != nil {
			break
		}
	}
	if closeErr := file.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("expected actual ENOSPC, got %v", err)
	}
	if err = p.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	failedCLI(t, p)
	if !bytes.Contains(p.out.Bytes(), []byte(`"reason":"spool_io_failure"`)) || !bytes.Contains(p.out.Bytes(), []byte(`"uncertain":true`)) {
		t.Fatalf("disk failure was not explicitly classified: %s", p.out.String())
	}
	assertDiskSegments(t, queueDir, before)
	if err = os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	options := spool.Options{Directory: queueDir, MaxBytes: 4 << 20, SegmentBytes: 64 << 10, OverflowPolicy: "drop_oldest"}
	retained := func() (uint64, spool.Recovery) {
		t.Helper()
		q, recovery, err := spool.Open(options)
		if err != nil {
			t.Fatal(err)
		}
		var slots uint64
		err = q.CheckPayloads(func(b spool.Batch) error { slots += b.Slots; return nil })
		closeErr := q.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("recovery: %v %v", err, closeErr)
		}
		return slots, recovery
	}
	oldSlots, recovery := retained()
	if oldSlots == 0 {
		t.Fatal("ENOSPC lost all acknowledged data")
	}
	// Restart only after storage space is restored. Database remains unreachable;
	// successful shutdown must preserve both recovered and newly collected slots.
	recovered := startProcess(t, binary, path)
	countBefore := segmentCount(queueDir)
	eventually(t, func() bool { return segmentCount(queueDir) >= countBefore+3 })
	if err = recovered.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	planned, _ := processCounters(t, recovered)
	allSlots, _ := retained()
	if allSlots != oldSlots+planned {
		t.Fatalf("recovery slots=%d old=%d new=%d", allSlots, oldSlots, planned)
	}
	assertDiskSegments(t, queueDir, before)
	t.Logf("actual ENOSPC stopped CLI with uncertain-write diagnostic; preserved %d original segments; after freeing space, retained %d old + %d new = %d slots; abandoned temporary bytes=%d", len(before), oldSlots, planned, allSlots, recovery.DiscardedTemporaryBytes)

	t.Run("checksum_damage", func(t *testing.T) {
		good := diskSegments(t, queueDir)
		var name string
		for key := range good {
			name = key
			break
		}
		corrupt := append([]byte(nil), good[name]...)
		corrupt[len(corrupt)-1] ^= 0x40
		filename := filepath.Join(queueDir, name)
		if err := os.WriteFile(filename, corrupt, 0600); err != nil {
			t.Fatal(err)
		}
		damaged := diskSegments(t, queueDir)
		rejected := startProcess(t, binary, path)
		failedCLI(t, rejected)
		if bytes.Contains(rejected.out.Bytes(), []byte("probe engine started")) {
			t.Fatal("probing began with damaged committed data")
		}
		assertDiskSegments(t, queueDir, damaged)
		if segmentCount(queueDir) != len(damaged) {
			t.Fatal("startup altered committed file set")
		}
		// Explicit fixture repair restores the original bytes; the application did
		// not repair, quarantine, discard or silently bypass the damaged record.
		if err := os.WriteFile(filename, good[name], 0600); err != nil {
			t.Fatal(err)
		}
		t.Log("checksum-damaged startup rejected before probing; all committed bytes preserved")
	})
	t.Run("unsupported_payload", func(t *testing.T) {
		q, _, err := spool.Open(options)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		_, _, appendErr := q.Append(spool.Batch{Payload: []byte("NPBATCH9-unsupported"), Records: 1, Slots: 1, First: now, Last: now})
		closeErr := q.Close()
		if appendErr != nil || closeErr != nil {
			t.Fatalf("fixture append: %v %v", appendErr, closeErr)
		}
		before := diskSegments(t, queueDir)
		rejected := startProcess(t, binary, path)
		failedCLI(t, rejected)
		if bytes.Contains(rejected.out.Bytes(), []byte("probe engine started")) || !bytes.Contains(rejected.out.Bytes(), []byte("stored batch validation failed")) {
			t.Fatalf("unsupported payload handling: %s", rejected.out.String())
		}
		assertDiskSegments(t, queueDir, before)
		if segmentCount(queueDir) != len(before) {
			t.Fatal("startup altered committed file set")
		}
		t.Log("valid outer checksum with unsupported application payload rejected before probing; files preserved")
	})
}

func failedCLI(t *testing.T, p *process) {
	t.Helper()
	select {
	case <-p.done:
	case <-time.After(6 * time.Second):
		t.Fatal("faulted CLI did not exit within shutdown bound")
	}
	if p.err == nil || p.cmd.ProcessState.ExitCode() != 1 {
		t.Fatalf("expected exit 1: %v\n%s\n%s", p.err, p.out.String(), p.errOut.String())
	}
	found := false
	for _, line := range bytes.Split(p.out.Bytes(), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var entry struct{ Level, Msg string }
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatal(err)
		}
		if entry.Level == "ERROR" && entry.Msg == "probe service stopped with error" {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing fatal diagnostic: %s", p.out.String())
	}
}
func diskSegments(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string][]byte)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".npq") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		result[entry.Name()] = data
	}
	return result
}
func assertDiskSegments(t *testing.T, dir string, want map[string][]byte) {
	t.Helper()
	got := diskSegments(t, dir)
	for name, content := range want {
		if !bytes.Equal(got[name], content) {
			t.Fatalf("committed segment changed or disappeared: %s", name)
		}
	}
}
