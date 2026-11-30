package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckAndVersion(t *testing.T) {
	t.Setenv("CLICKHOUSE_PASSWORD", "do-not-print-me")
	for _, test := range []struct {
		args []string
		code int
		want string
	}{
		{[]string{"check", "--config", "../../config.example.yaml"}, 0, "configuration valid: 4 targets"},
		{[]string{"version"}, 0, "netprobe dev"},
		{nil, 2, "usage:"},
		{[]string{"unknown"}, 2, "unknown command"},
		{[]string{"check", "--password", "do-not-print-me"}, 2, "usage:"},
		{[]string{"check", "extra"}, 2, "usage:"},
		{[]string{"check", "--config", "/nonexistent-do-not-print-me"}, 1, "cannot open"},
		{[]string{"version", "extra"}, 2, "no arguments"},
	} {
		var out, err bytes.Buffer
		code := run(test.args, &out, &err)
		combined := out.String() + err.String()
		if code != test.code || !strings.Contains(combined, test.want) {
			t.Fatalf("args %v: code %d output %s", test.args, code, combined)
		}
		if strings.Contains(combined, "do-not-print-me") {
			t.Fatal("CLI leaked input")
		}
	}
}
func TestInvalidCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(path, []byte("node:\n  id: secret-value\nwriter:\n  batch_size: secret-value\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var out, err bytes.Buffer
	if code := run([]string{"check", "--config", path}, &out, &err); code != 1 {
		t.Fatal(code)
	}
	if out.Len() != 0 || strings.Contains(err.String(), "secret-value") {
		t.Fatal("unsafe validation output")
	}
}

func TestMigrationOnlyPrintsSQL(t *testing.T) {
	t.Setenv("CLICKHOUSE_PASSWORD", "never-print-this")
	var out, errOut bytes.Buffer
	if code := run([]string{"migrate", "--config", "../../config.example.yaml"}, &out, &errOut); code != 0 {
		t.Fatalf("%d %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "CREATE DATABASE IF NOT EXISTS") || !strings.Contains(out.String(), "fragment UInt32") || strings.Contains(out.String(), "never-print-this") {
		t.Fatal("invalid migration output")
	}
}
