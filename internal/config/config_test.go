package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

const base = `node:
  id: test-01
clickhouse:
  addresses: [localhost:9000]
targets:
  - id: first
    host: 127.0.0.1
    protocol: icmp
`

func parse(s string) (*Config, error) {
	return Parse(strings.NewReader(s), func(string) (string, bool) { return "secret\nwith: [yaml] ${OTHER}", true })
}

func TestDefaultsAndInheritance(t *testing.T) {
	c, err := parse(base + `probe_defaults:
  interval: 500ms
  timeout: 3s
`)
	if err != nil {
		t.Fatal(err)
	}
	a := c.Targets[0]
	if a.Mode != "continuous" || a.Interval != 500*time.Millisecond || a.Timeout != 3*time.Second || a.Window != 10*time.Second {
		t.Fatalf("unexpected options: %+v", a.Options)
	}
	if !c.Spool.Enabled || !c.Writer.WaitForAsyncInsert || c.Writer.AsyncInsert {
		t.Fatal("unsafe defaults")
	}
	c, err = parse(strings.Replace(base, "protocol: icmp", "protocol: tcp\n    port: 443\n    interval: 200ms", 1) + `probe_defaults:
  interval: 500ms
  timeout: 3s
`)
	if err != nil {
		t.Fatal(err)
	}
	if c.Targets[0].Interval != 200*time.Millisecond || c.Targets[0].Timeout != 3*time.Second || c.Targets[0].Port != 443 {
		t.Fatal("override failed")
	}
}
func TestBurstBounds(t *testing.T) {
	valid := strings.Replace(base, "protocol: icmp", `protocol: icmp
    mode: burst
    interval: 2s
    count: 11
    packet_interval: 100ms
    timeout: 1s`, 1)
	if _, err := parse(valid); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{strings.Replace(valid, "count: 11", "count: 12", 1), strings.Replace(valid, "count: 11", "count: 65536", 1)} {
		if _, err := parse(s); err == nil {
			t.Fatal("overlapping burst accepted")
		}
	}
	large := strings.Replace(base, "protocol: icmp", `protocol: icmp
    mode: burst
    interval: 24h
    count: 65535
    packet_interval: 60s`, 1)
	if _, err := parse(large); err == nil {
		t.Fatal("overflowing burst accepted")
	}
}
func TestRejectInvalidConfiguration(t *testing.T) {
	tests := map[string]string{
		"unknown root":       base + "unknown: true\n",
		"unknown nested":     strings.Replace(base, "id: test-01", "id: test-01\n  bogus: true", 1),
		"unknown target":     strings.Replace(base, "protocol: icmp", "protocol: icmp\n    typo: 1", 1),
		"duplicate key":      strings.Replace(base, "id: test-01", "id: test-01\n  id: second", 1),
		"multiple documents": base + "---\nnode: {}\n",
		"empty":              "",
		"null":               strings.Replace(base, "id: test-01", "id: null", 1),
		"null section":       base + "writer: null\n",
		"alias":              strings.Replace(base, "id: test-01", "id: &id test-01", 1),
		"bad node id":        strings.Replace(base, "test-01", "has spaces", 1),
		"duplicate target":   base + "  - id: first\n    host: 127.0.0.1\n    protocol: icmp\n",
		"no targets":         strings.Split(base, "targets:")[0],
		"bad protocol":       strings.Replace(base, "icmp", "udp", 1),
		"icmp port":          strings.Replace(base, "protocol: icmp", "protocol: icmp\n    port: 0", 1),
		"tcp missing port":   strings.Replace(base, "icmp", "tcp", 1),
		"tcp high port":      strings.Replace(base, "protocol: icmp", "protocol: tcp\n    port: 65536", 1),
		"tcp payload":        strings.Replace(base, "protocol: icmp", "protocol: tcp\n    port: 443\n    payload_size: 56", 1),
		"zero interval":      base + "probe_defaults:\n  interval: 0s\n",
		"negative interval":  base + "probe_defaults:\n  interval: -1s\n",
		"numeric duration":   base + "probe_defaults:\n  interval: 1000\n",
		"submicro duration":  base + "probe_defaults:\n  interval: 10000001ns\n",
		"offset overflow":    base + "probe_defaults:\n  window: 2h\n",
		"fractional window":  base + "probe_defaults:\n  interval: 3s\n",
		"too many samples":   base + "probe_defaults:\n  interval: 10ms\n  window: 1h\n",
		"bad mode":           base + "probe_defaults:\n  mode: other\n",
		"small payload":      base + "probe_defaults:\n  payload_size: 8\n",
		"large payload":      base + "probe_defaults:\n  payload_size: 65535\n",
		"continuous count":   strings.Replace(base, "protocol: icmp", "protocol: icmp\n    count: 20", 1),
		"bad address":        strings.Replace(base, "localhost:9000", "localhost", 1),
		"async no ack":       base + "writer:\n  async_insert: true\n  wait_for_async_insert: false\n",
		"zero batch":         base + "writer:\n  batch_size: 0\n",
		"zero queue":         base + "writer:\n  buffer_batches: 0\n",
		"no tls ca":          strings.Replace(base, "addresses: [localhost:9000]", "addresses: [localhost:9000]\n  ca_file: /tmp/ca.pem", 1),
		"batch memory limit": base + "writer:\n  buffer_batches: 65\n",
		"spool segment max":  base + "spool:\n  segment_size: 65MiB\n",
		"spool too small":    base + "spool:\n  max_size: 1KiB\n",
		"spool unit":         base + "spool:\n  max_size: 1GB\n",
		"spool overflow":     base + "spool:\n  max_size: 18446744073709551615GiB\n",
		"spool relative":     base + "spool:\n  directory: ./spool\n",
		"spool policy":       base + "spool:\n  overflow_policy: silent\n",
		"collector zero":     base + "runtime:\n  max_buffered_samples: 0\n",
		"collector high":     base + "runtime:\n  max_buffered_samples: 1000001\n",
		"DNS workers zero":   base + "runtime:\n  dns_workers: 0\n",
		"DNS timeout zero":   base + "runtime:\n  dns_lookup_timeout: 0s\n",
		"inflight zero":      base + "runtime:\n  max_inflight: 0\n",
		"inflight high":      base + "runtime:\n  max_inflight: 65536\n",
		"TCP limit":          base + "runtime:\n  max_inflight: 1\n",
		"icmp mode":          base + "runtime:\n  icmp_mode: shell\n",
		"shutdown zero":      base + "runtime:\n  shutdown_timeout: 0s\n",
		"invalid log":        base + "logging:\n  format: xml\n",
	}
	tests["database injection"] = strings.Replace(base, "addresses: [localhost:9000]", "addresses: [localhost:9000]\n  database: 'x; DROP DATABASE default'", 1)
	for name, s := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := parse(s); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
}
func TestHosts(t *testing.T) {
	for _, host := range []string{"::1", "2001:db8::1", "127.0.0.1", "localhost", "a-b.example.", "xn--bcher-kva.example"} {
		if _, err := parse(strings.Replace(base, "127.0.0.1", host, 1)); err != nil {
			t.Fatalf("valid host %s: %v", host, err)
		}
	}
	for _, host := range []string{"::ffff:0.0.0.0", "0.0.0.0", "::", "ff02::1", "224.0.0.1", "fe80::1%eth0", "[::1]", "example:443", "https://example", "bad_name", "-bad.test", "bad..test", "999.1.1.1", "1234"} {
		s := strings.Replace(base, "host: 127.0.0.1", "host: '"+host+"'", 1)
		if _, err := parse(s); err == nil {
			t.Fatalf("invalid host accepted: %s", host)
		}
	}
}
func TestPasswordExpansionAndRedaction(t *testing.T) {
	s := strings.Replace(base, "addresses: [localhost:9000]", "addresses: [localhost:9000]\n  password: prefix-${PASSWORD}-$$", 1)
	c, err := parse(s)
	if err != nil {
		t.Fatal(err)
	}
	if c.ClickHouse.Password.Value() != "prefix-secret\nwith: [yaml] ${OTHER}-$" {
		t.Fatal("password was re-expanded or altered")
	}
	serialized, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	y, err := yaml.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("config", "password", c.ClickHouse.Password, "config", c)
	for _, output := range []string{string(serialized), string(y), logs.String(), fmt.Sprintf("%+v %#v", c, c)} {
		if strings.Contains(output, "prefix-secret") {
			t.Fatal("secret leaked")
		}
	}
	if _, err = Parse(strings.NewReader(s), func(string) (string, bool) { return "", false }); err == nil {
		t.Fatal("missing env accepted")
	}
	for _, bad := range []string{"$PASSWORD", "${UNFINISHED", "${BAD-NAME}"} {
		if _, err = expandPassword(bad, nil); err == nil {
			t.Fatal("invalid expression accepted")
		}
	}
	// Invalid typed YAML and unknown keys must not leak input in decoder errors.
	for _, s := range []string{base + "writer:\n  batch_size: top-secret\n", base + "top-secret: wrong\n", base + "password: [top-secret\n"} {
		_, err := parse(s)
		if err == nil || strings.Contains(err.Error(), "top-secret") {
			t.Fatalf("unsafe parse error: %v", err)
		}
	}
}
func TestReadLimit(t *testing.T) {
	if _, err := parse(strings.Repeat(" ", maxConfigBytes+1)); err == nil {
		t.Fatal("oversized config accepted")
	}
}
func TestExample(t *testing.T) {
	b, err := os.ReadFile("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := parse(string(b))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Targets) != 4 || c.Targets[2].Mode != "burst" || c.Targets[3].Port != 443 {
		t.Fatal("example configuration changed unexpectedly")
	}
}
func FuzzParse(f *testing.F) {
	f.Add(base)
	f.Add("{}\n")
	f.Add("node: null\n")
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) > maxConfigBytes {
			return
		}
		_, _ = parse(s)
	})
}
