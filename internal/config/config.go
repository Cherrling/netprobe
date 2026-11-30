// Package config loads and validates configuration before opening sockets or files.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Secret redacts incidental logging and serialization. Value is only for authentication.
type Secret string

func (s Secret) String() string               { return "[REDACTED]" }
func (s Secret) GoString() string             { return "[REDACTED]" }
func (s Secret) LogValue() slog.Value         { return slog.StringValue("[REDACTED]") }
func (s Secret) MarshalJSON() ([]byte, error) { return []byte(`"[REDACTED]"`), nil }
func (s Secret) MarshalYAML() (any, error)    { return "[REDACTED]", nil }
func (s Secret) Value() string                { return string(s) }

type Duration time.Duration

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
		return errors.New("duration must be a string")
	}
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return errors.New("invalid duration")
	}
	*d = Duration(v)
	return nil
}

type Bytes uint64

func (b *Bytes) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode || n.Tag != "!!str" {
		return errors.New("size must include a unit")
	}
	units := []struct {
		s string
		n uint64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1}}
	for _, u := range units {
		if strings.HasSuffix(n.Value, u.s) {
			v, err := strconv.ParseUint(strings.TrimSuffix(n.Value, u.s), 10, 64)
			if err != nil || v > (^uint64(0))/u.n {
				return errors.New("invalid size")
			}
			*b = Bytes(v * u.n)
			return nil
		}
	}
	return errors.New("invalid size unit")
}

type Node struct {
	ID       string `yaml:"id"`
	Name     string `yaml:"name"`
	Region   string `yaml:"region"`
	Provider string `yaml:"provider"`
}
type ClickHouse struct {
	Addresses      []string `yaml:"addresses"`
	Database       string   `yaml:"database"`
	Username       string   `yaml:"username"`
	Password       Secret   `yaml:"password"`
	TLS            bool     `yaml:"tls"`
	CAFile         string   `yaml:"ca_file"`
	ServerName     string   `yaml:"server_name"`
	ConnectTimeout Duration `yaml:"connect_timeout"`
}
type Writer struct {
	BatchSize          int      `yaml:"batch_size"`
	FlushInterval      Duration `yaml:"flush_interval"`
	WriteTimeout       Duration `yaml:"write_timeout"`
	BufferBatches      int      `yaml:"buffer_batches"`
	AsyncInsert        bool     `yaml:"async_insert"`
	WaitForAsyncInsert bool     `yaml:"wait_for_async_insert"`
}
type Spool struct {
	Enabled        bool   `yaml:"enabled"`
	Directory      string `yaml:"directory"`
	MaxSize        Bytes  `yaml:"max_size"`
	SegmentSize    Bytes  `yaml:"segment_size"`
	OverflowPolicy string `yaml:"overflow_policy"`
}
type Runtime struct {
	MaxInflight        int      `yaml:"max_inflight"`
	MaxBufferedSamples int      `yaml:"max_buffered_samples"`
	TCPMaxInflight     int      `yaml:"tcp_max_inflight"`
	ShutdownTimeout    Duration `yaml:"shutdown_timeout"`
	DNSRefresh         Duration `yaml:"dns_refresh"`
	DNSWorkers         int      `yaml:"dns_workers"`
	DNSLookupTimeout   Duration `yaml:"dns_lookup_timeout"`
	ICMPMode           string   `yaml:"icmp_mode"`
}
type Logging struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}
type Settings struct {
	Node       Node       `yaml:"node"`
	ClickHouse ClickHouse `yaml:"clickhouse"`
	Writer     Writer     `yaml:"writer"`
	Spool      Spool      `yaml:"spool"`
	Runtime    Runtime    `yaml:"runtime"`
	Logging    Logging    `yaml:"logging"`
}
type Options struct {
	Mode           string
	Interval       time.Duration
	Timeout        time.Duration
	Window         time.Duration
	Count          int
	PacketInterval time.Duration
	PayloadSize    int
}
type Target struct {
	ID       string
	Host     string
	Protocol string
	Port     uint16
	Options
}
type Config struct {
	Settings
	Defaults Options
	Targets  []Target
}

// Pointers distinguish explicit zero from an omitted override.
type patch struct {
	Mode           *string   `yaml:"mode"`
	Interval       *Duration `yaml:"interval"`
	Timeout        *Duration `yaml:"timeout"`
	Window         *Duration `yaml:"window"`
	Count          *int      `yaml:"count"`
	PacketInterval *Duration `yaml:"packet_interval"`
	PayloadSize    *int      `yaml:"payload_size"`
}
type targetYAML struct {
	ID       string `yaml:"id"`
	Host     string `yaml:"host"`
	Protocol string `yaml:"protocol"`
	Port     *int   `yaml:"port"`
	patch    `yaml:",inline"`
}
type document struct {
	Settings `yaml:",inline"`
	Defaults patch        `yaml:"probe_defaults"`
	Targets  []targetYAML `yaml:"targets"`
}

const maxConfigBytes = 1 << 20

var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var databasePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
var envPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("cannot open configuration file")
	}
	defer f.Close()
	return Parse(f, os.LookupEnv)
}

// Parse expands only password placeholders, after YAML parsing, so injected values
// cannot add configuration keys. Errors never include user-supplied scalar values.
func Parse(r io.Reader, lookup func(string) (string, bool)) (*Config, error) {
	b, err := io.ReadAll(io.LimitReader(r, maxConfigBytes+1))
	if err != nil {
		return nil, errors.New("cannot read configuration")
	}
	if len(b) > maxConfigBytes {
		return nil, errors.New("configuration exceeds 1 MiB")
	}
	// Reject null rather than silently turning explicit nulls into omitted defaults.
	var tree yaml.Node
	if err = yaml.Unmarshal(b, &tree); err != nil {
		return nil, errors.New("invalid YAML configuration")
	}
	if err = checkTree(&tree); err != nil {
		return nil, err
	}
	d := document{Settings: Settings{
		ClickHouse: ClickHouse{Database: "netprobe", Username: "default", ConnectTimeout: Duration(5 * time.Second)},
		Writer:     Writer{BatchSize: 1000, FlushInterval: Duration(5 * time.Second), WriteTimeout: Duration(10 * time.Second), BufferBatches: 8, WaitForAsyncInsert: true},
		Spool:      Spool{Enabled: true, Directory: "/var/lib/netprobe/spool", MaxSize: 1 << 30, SegmentSize: 4 << 20, OverflowPolicy: "drop_oldest"},
		Runtime:    Runtime{MaxInflight: 4096, MaxBufferedSamples: 262144, TCPMaxInflight: 64, ShutdownTimeout: Duration(15 * time.Second), DNSRefresh: Duration(time.Minute), DNSWorkers: 4, DNSLookupTimeout: Duration(5 * time.Second), ICMPMode: "ping"},
		Logging:    Logging{Level: "info", Format: "json"},
	}}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err = dec.Decode(&d); err != nil {
		return nil, errors.New("invalid configuration: check YAML types, duplicate or unknown fields")
	}
	var extra any
	if err = dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("configuration must contain one YAML document")
	}
	c := &Config{Settings: d.Settings, Defaults: Options{Mode: "continuous", Interval: time.Second, Timeout: 2 * time.Second, Window: 10 * time.Second, Count: 20, PacketInterval: 100 * time.Millisecond, PayloadSize: 56}}
	apply(&c.Defaults, d.Defaults)
	if err = validateOptions(c.Defaults); err != nil {
		return nil, fmt.Errorf("probe_defaults: %w", err)
	}
	password, err := expandPassword(string(c.ClickHouse.Password), lookup)
	if err != nil {
		return nil, err
	}
	c.ClickHouse.Password = Secret(password)
	if err = validateSettings(c.Settings); err != nil {
		return nil, err
	}
	if len(d.Targets) == 0 || len(d.Targets) > 10000 {
		return nil, errors.New("targets: expected 1..10000 entries")
	}
	seen := map[string]bool{}
	rate := 0.0
	for i, raw := range d.Targets {
		fail := func(message string) (*Config, error) { return nil, fmt.Errorf("targets[%d]: %s", i, message) }
		if !idPattern.MatchString(raw.ID) || seen[raw.ID] {
			return fail("invalid or duplicate id")
		}
		seen[raw.ID] = true
		if !validHost(raw.Host) {
			return fail("host must be an IP literal or DNS hostname without a port or zone")
		}
		t := Target{ID: raw.ID, Host: raw.Host, Protocol: raw.Protocol, Options: c.Defaults}
		apply(&t.Options, raw.patch)
		if err = validateOptions(t.Options); err != nil {
			return fail(err.Error())
		}
		switch t.Protocol {
		case "icmp":
			if raw.Port != nil {
				return fail("icmp does not accept port")
			}
		case "tcp":
			if raw.Port == nil || *raw.Port < 1 || *raw.Port > 65535 {
				return fail("tcp requires port in 1..65535")
			}
			t.Port = uint16(*raw.Port)
			if raw.PayloadSize != nil {
				return fail("payload_size applies only to icmp")
			}
		default:
			return fail("protocol must be icmp or tcp")
		}
		if t.Mode == "continuous" {
			if raw.Count != nil || raw.PacketInterval != nil {
				return fail("count and packet_interval apply only to burst")
			}
			if t.Interval > t.Window || t.Window%t.Interval != 0 {
				return fail("continuous window must be a multiple of interval")
			}
			if t.Window/t.Interval > 65535 {
				return fail("continuous window exceeds 65535 samples")
			}
			rate += 1 / t.Interval.Seconds()
		} else {
			if raw.Window != nil {
				return fail("window applies only to continuous")
			}
			// Bounds checked above make this arithmetic overflow-safe.
			span := time.Duration(t.Count-1)*t.PacketInterval + t.Timeout
			if span > t.Interval || span > time.Hour {
				return fail("burst span including timeout must fit interval and one hour")
			}
			rate += float64(t.Count) / t.Interval.Seconds()
		}
		c.Targets = append(c.Targets, t)
	}
	if rate > 100000 {
		return nil, errors.New("configured average probe rate exceeds 100000 per second")
	}
	return c, nil
}

func checkTree(n *yaml.Node) error {
	if n.Kind == yaml.AliasNode || n.Anchor != "" || n.Tag == "!!merge" {
		return errors.New("YAML aliases, anchors and merge keys are not supported")
	}
	if n.Tag == "!!null" {
		return errors.New("explicit YAML null is not supported; omit optional fields")
	}
	for _, child := range n.Content {
		if err := checkTree(child); err != nil {
			return err
		}
	}
	return nil
}
func apply(o *Options, p patch) {
	if p.Mode != nil {
		o.Mode = *p.Mode
	}
	if p.Interval != nil {
		o.Interval = time.Duration(*p.Interval)
	}
	if p.Timeout != nil {
		o.Timeout = time.Duration(*p.Timeout)
	}
	if p.Window != nil {
		o.Window = time.Duration(*p.Window)
	}
	if p.Count != nil {
		o.Count = *p.Count
	}
	if p.PacketInterval != nil {
		o.PacketInterval = time.Duration(*p.PacketInterval)
	}
	if p.PayloadSize != nil {
		o.PayloadSize = *p.PayloadSize
	}
}
func validateOptions(o Options) error {
	if o.Mode != "continuous" && o.Mode != "burst" {
		return errors.New("mode must be continuous or burst")
	}
	for _, v := range []struct {
		name        string
		d, min, max time.Duration
	}{
		{"interval", o.Interval, 10 * time.Millisecond, 24 * time.Hour},
		{"timeout", o.Timeout, time.Microsecond, time.Minute},
		{"window", o.Window, 10 * time.Millisecond, time.Hour},
		{"packet_interval", o.PacketInterval, 10 * time.Millisecond, time.Minute},
	} {
		if v.d < v.min || v.d > v.max || v.d%time.Microsecond != 0 {
			return fmt.Errorf("%s outside supported microsecond range", v.name)
		}
	}
	if o.Count < 1 || o.Count > 65535 {
		return errors.New("count must be in 1..65535")
	}
	if o.PayloadSize < 24 || o.PayloadSize > 1400 {
		return errors.New("payload_size must be in 24..1400")
	}
	return nil
}
func validateSettings(s Settings) error {
	if !idPattern.MatchString(s.Node.ID) {
		return errors.New("node.id is invalid")
	}
	if len(s.Node.Name) > 256 || len(s.Node.Region) > 128 || len(s.Node.Provider) > 128 {
		return errors.New("node metadata exceeds length limit")
	}
	if !databasePattern.MatchString(s.ClickHouse.Database) {
		return errors.New("clickhouse.database must be a simple SQL identifier")
	}
	if s.ClickHouse.Username == "" || len(s.ClickHouse.Username) > 128 {
		return errors.New("clickhouse.username is required and limited to 128 bytes")
	}
	if len(s.ClickHouse.Addresses) == 0 || len(s.ClickHouse.Addresses) > 32 {
		return errors.New("clickhouse.addresses requires 1..32 endpoints")
	}
	for _, a := range s.ClickHouse.Addresses {
		host, port, err := net.SplitHostPort(a)
		n, e := strconv.Atoi(port)
		if err != nil || e != nil || n < 1 || n > 65535 || !validHost(host) {
			return errors.New("clickhouse.addresses requires host:port endpoints")
		}
	}
	if !s.ClickHouse.TLS && (s.ClickHouse.CAFile != "" || s.ClickHouse.ServerName != "") {
		return errors.New("ca_file and server_name require clickhouse.tls")
	}
	if s.ClickHouse.CAFile != "" && !filepath.IsAbs(s.ClickHouse.CAFile) {
		return errors.New("clickhouse.ca_file must be absolute")
	}
	if s.Writer.BatchSize < 1 || s.Writer.BatchSize > 10000 || s.Writer.BufferBatches < 1 || s.Writer.BufferBatches > 1024 {
		return errors.New("writer batch_size or buffer_batches outside bounds")
	}
	if s.Writer.AsyncInsert && !s.Writer.WaitForAsyncInsert {
		return errors.New("async_insert requires wait_for_async_insert for durable acknowledgement")
	}
	if !filepath.IsAbs(s.Spool.Directory) {
		return errors.New("spool.directory must be absolute")
	}
	if s.Spool.MaxSize < 1<<20 || s.Spool.MaxSize > 1<<40 || s.Spool.SegmentSize < 64<<10 || s.Spool.SegmentSize > s.Spool.MaxSize || s.Spool.SegmentSize > 64<<20 {
		return errors.New("spool sizes outside bounds")
	}
	if uint64(s.Writer.BufferBatches)*uint64(s.Spool.SegmentSize) > 256<<20 {
		return errors.New("writer buffered batch bytes exceed 256 MiB")
	}
	if s.Spool.OverflowPolicy != "drop_oldest" && s.Spool.OverflowPolicy != "drop_newest" {
		return errors.New("spool.overflow_policy must be drop_oldest or drop_newest")
	}
	if s.Runtime.MaxInflight < 1 || s.Runtime.MaxInflight > 65535 || s.Runtime.TCPMaxInflight < 1 || s.Runtime.TCPMaxInflight > s.Runtime.MaxInflight {
		return errors.New("runtime requires 1 <= tcp_max_inflight <= max_inflight <= 65535")
	}
	if s.Runtime.MaxBufferedSamples < s.Runtime.MaxInflight || s.Runtime.MaxBufferedSamples > 1000000 {
		return errors.New("runtime.max_buffered_samples must be between max_inflight and 1000000")
	}
	if s.Runtime.DNSWorkers < 1 || s.Runtime.DNSWorkers > 64 {
		return errors.New("runtime.dns_workers must be in 1..64")
	}
	if s.Runtime.ICMPMode != "ping" && s.Runtime.ICMPMode != "raw" {
		return errors.New("runtime.icmp_mode must be ping or raw")
	}
	for _, v := range []struct {
		name string
		d    Duration
		max  time.Duration
	}{
		{"clickhouse.connect_timeout", s.ClickHouse.ConnectTimeout, time.Minute},
		{"writer.flush_interval", s.Writer.FlushInterval, time.Minute},
		{"writer.write_timeout", s.Writer.WriteTimeout, 5 * time.Minute},
		{"runtime.shutdown_timeout", s.Runtime.ShutdownTimeout, 5 * time.Minute},
		{"runtime.dns_refresh", s.Runtime.DNSRefresh, 24 * time.Hour},
		{"runtime.dns_lookup_timeout", s.Runtime.DNSLookupTimeout, time.Minute},
	} {
		if time.Duration(v.d) < time.Millisecond || time.Duration(v.d) > v.max {
			return fmt.Errorf("%s outside supported range", v.name)
		}
	}
	switch s.Logging.Level {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("logging.level must be debug, info, warn or error")
	}
	if s.Logging.Format != "json" && s.Logging.Format != "text" {
		return errors.New("logging.format must be json or text")
	}
	return nil
}
func validHost(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Zone() == "" && !ip.Unmap().IsUnspecified() && !ip.IsMulticast()
	}
	host = strings.TrimSuffix(host, ".")
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	// Numeric dotted input must be a valid IP, not a DNS typo resolved by libc.
	numeric := true
	for _, c := range host {
		if (c < '0' || c > '9') && c != '.' {
			numeric = false
		}
	}
	if numeric {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}
func expandPassword(s string, lookup func(string) (string, bool)) (string, error) {
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] != '$' {
			b.WriteByte(s[i])
			i++
			continue
		}
		if i+1 < len(s) && s[i+1] == '$' {
			b.WriteByte('$')
			i += 2
			continue
		}
		if i+1 >= len(s) || s[i+1] != '{' {
			return "", errors.New("password variables must use ${NAME}; escape literal dollar as $$")
		}
		end := strings.IndexByte(s[i+2:], '}')
		if end < 0 {
			return "", errors.New("invalid password variable")
		}
		end += i + 2
		name := s[i+2 : end]
		if !envPattern.MatchString(name) {
			return "", errors.New("invalid password variable name")
		}
		if lookup == nil {
			return "", errors.New("password environment variable is not set")
		}
		value, ok := lookup(name)
		if !ok {
			return "", errors.New("password environment variable is not set")
		}
		b.WriteString(value)
		i = end + 1
	}
	if b.Len() > 65536 {
		return "", errors.New("expanded password exceeds 64 KiB")
	}
	return b.String(), nil
}
