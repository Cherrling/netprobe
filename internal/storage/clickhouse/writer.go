// Package clickhouse writes immutable probe records through the native protocol.
// It never creates or alters schema while writing. The bundled table remains a
// measured candidate until the broader schema/codec experiments are complete.
package clickhouse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"netprobe/internal/config"
	"netprobe/internal/model"
)

//go:embed schema.sql
var schema string

var databaseName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

func MigrationSQL(database string) (string, error) {
	if !databaseName.MatchString(database) {
		return "", errors.New("invalid database identifier")
	}
	return strings.ReplaceAll(schema, "{{database}}", "`"+database+"`"), nil
}

// Error deliberately excludes raw server/transport text, which can echo SQL,
// credentials or data. Code retains the ClickHouse exception code for diagnosis.
type Error struct {
	Operation, Kind string
	Code            int32
}

func (e *Error) Error() string {
	return fmt.Sprintf("clickhouse %s failed (%s, code %d)", e.Operation, e.Kind, e.Code)
}
func safeError(ctx context.Context, op string, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	e := &Error{Operation: op, Kind: "transport"}
	var server *ch.Exception
	if errors.As(err, &server) {
		e.Kind = "server"
		e.Code = server.Code
	}
	var cert *tls.CertificateVerificationError
	if errors.As(err, &cert) {
		e.Kind = "certificate verification"
	}
	return e
}

type Writer struct {
	conn    driver.Conn
	table   string
	timeout time.Duration
	async   bool
	gate    chan struct{}
	sockets *connections
	closed  bool
}

// New establishes no schema. Ping and Write use bounded context deadlines.
// cfg must be the validated configuration; critical SQL/TLS bounds are also
// checked here so this package cannot accidentally interpolate an identifier.
func New(cfg config.ClickHouse, w config.Writer) (*Writer, error) {
	if _, err := MigrationSQL(cfg.Database); err != nil {
		return nil, err
	}
	if len(cfg.Addresses) == 0 || len(cfg.Addresses) > 32 || cfg.Username == "" ||
		time.Duration(cfg.ConnectTimeout) < time.Millisecond || time.Duration(cfg.ConnectTimeout) > time.Minute ||
		time.Duration(w.WriteTimeout) < time.Millisecond || time.Duration(w.WriteTimeout) > 5*time.Minute ||
		(w.AsyncInsert && !w.WaitForAsyncInsert) || (!cfg.TLS && (cfg.CAFile != "" || cfg.ServerName != "")) {
		return nil, errors.New("invalid ClickHouse writer configuration")
	}
	for _, address := range cfg.Addresses {
		if _, _, err := net.SplitHostPort(address); err != nil {
			return nil, errors.New("invalid native endpoint")
		}
	}
	var secure *tls.Config
	if cfg.TLS {
		secure = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
		if cfg.CAFile != "" {
			f, err := os.Open(cfg.CAFile)
			if err != nil {
				return nil, errors.New("cannot open ClickHouse CA file")
			}
			data, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
			closeErr := f.Close()
			if err != nil || closeErr != nil || len(data) > 1<<20 {
				return nil, errors.New("cannot read ClickHouse CA file within size limit")
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(data) {
				return nil, errors.New("ClickHouse CA file contains no certificates")
			}
			secure.RootCAs = roots
		}
	}
	sockets := &connections{}
	conn, err := ch.Open(&ch.Options{Addr: append([]string(nil), cfg.Addresses...), Protocol: ch.Native,
		Auth: ch.Auth{Database: cfg.Database, Username: cfg.Username, Password: cfg.Password.Value()},
		TLS:  secure, DialContext: func(ctx context.Context, address string) (net.Conn, error) {
			return sockets.dial(ctx, address, time.Duration(cfg.ConnectTimeout), secure)
		}, DialTimeout: time.Duration(cfg.ConnectTimeout), ReadTimeout: time.Duration(w.WriteTimeout),
		MaxOpenConns: 1, MaxIdleConns: 1, ConnMaxLifetime: 5 * time.Minute,
		Compression: &ch.Compression{Method: ch.CompressionLZ4}, BlockBufferSize: 1, MaxCompressionBuffer: 1 << 20})
	if err != nil {
		return nil, safeError(context.Background(), "open", err)
	}
	return &Writer{conn: conn, table: "`" + cfg.Database + "`.events_v1", timeout: time.Duration(w.WriteTimeout), async: w.AsyncInsert, gate: make(chan struct{}, 1), sockets: sockets}, nil
}
func (w *Writer) Ping(ctx context.Context) (retErr error) {
	ctx, finish, err := w.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { finish(retErr) }()
	return safeError(ctx, "ping", w.conn.Ping(ctx))
}
func (w *Writer) Close() error {
	w.gate <- struct{}{}
	defer func() { <-w.gate }()
	if w.closed {
		return nil
	}
	w.closed = true
	return safeError(context.Background(), "close", errors.Join(w.conn.Close(), w.sockets.closeAll()))
}

// Write sends one complete immutable batch. Callers persist records and batchID
// before calling and acknowledge the disk batch only after nil is returned.
// Retries must preserve the ID, content and record ordering.
func (w *Writer) Write(ctx context.Context, batchID string, records []model.Record) (retErr error) {
	ctx, finish, err := w.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { finish(retErr) }()
	if !validIdentity(batchID) || len(records) == 0 || len(records) > 10000 {
		return errors.New("invalid immutable insert batch")
	}
	// Validate before opening an INSERT. Bound aggregate arrays independently of
	// row count so a batch of maximum-size windows cannot exhaust memory.
	samples := 0
	seen := make(map[string]bool, len(records))
	rows := make([]row, 0, len(records))
	for _, record := range records {
		if record.Window != nil {
			samples += len(record.Window.Results)
		}
		if samples > 262144 {
			return errors.New("insert batch sample limit exceeded")
		}
		r, err := makeRow(record)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("%s/%s/%d/%d", r.Node, r.RunID, r.RecordID, r.Fragment)
		if seen[key] {
			return errors.New("duplicate observation identity within batch")
		}
		seen[key] = true
		rows = append(rows, r)
	}
	opts := []ch.QueryOption{ch.WithSettings(ch.Settings{"insert_deduplicate": 1, "insert_deduplication_token": batchID,
		"async_insert": 0, "wait_for_async_insert": 1})}
	if w.async {
		opts = append(opts, ch.WithAsync(true))
	}
	ctx = ch.Context(ctx, opts...)
	batch, err := w.conn.PrepareBatch(ctx, "INSERT INTO "+w.table)
	if err != nil {
		return safeError(ctx, "prepare", err)
	}
	for i := range rows {
		if err = batch.AppendStruct(&rows[i]); err != nil {
			_ = batch.Abort()
			return safeError(ctx, "append", err)
		}
	}
	err = batch.Send()
	if err != nil {
		_ = batch.Abort()
		return safeError(ctx, "send", err)
	}
	return nil
}

// ValidateRecord checks a record before it crosses the durable boundary.
func ValidateRecord(record model.Record) error { _, err := makeRow(record); return err }
