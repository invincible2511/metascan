package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/kafka"
	"github.com/invincible2511/metascan/mysql"
	"github.com/invincible2511/metascan/postgres"
)

func TestParseExtract(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		want    extractConfig
		wantErr string
	}{
		{
			name: "postgres with schemas",
			args: []string{"--source", "postgres", "--dsn", "postgres://x", "--schema", "public,sales", "--schema", " audit ", "-o", "out.json"},
			want: extractConfig{source: "postgres", dsn: "postgres://x", schemas: []string{"public", "sales", "audit"}, output: "out.json", timeout: 5 * time.Minute},
		},
		{
			name: "dsn from environment",
			args: []string{"-source=mysql", "--output=snap.json", "--no-timestamp", "--timeout=30s"},
			env:  map[string]string{dsnEnv: "user@tcp(db)/app"},
			want: extractConfig{source: "mysql", dsn: "user@tcp(db)/app", output: "snap.json", noTimestamp: true, timeout: 30 * time.Second},
		},
		{
			name: "flag wins over environment",
			args: []string{"--source", "postgres", "--dsn", "from-flag"},
			env:  map[string]string{dsnEnv: "from-env"},
			want: extractConfig{source: "postgres", dsn: "from-flag", output: "-", timeout: 5 * time.Minute},
		},
		{
			name: "kafka",
			args: []string{"--source", "kafka", "--brokers", "a:9092,b:9092", "--tls", "--include-internal", "--all-configs"},
			want: extractConfig{source: "kafka", brokers: []string{"a:9092", "b:9092"}, tls: true, includeInternal: true, allConfigs: true, output: "-", timeout: 5 * time.Minute},
		},
		{name: "missing source", args: []string{"--dsn", "x"}, wantErr: "--source is required"},
		{name: "unknown source", args: []string{"--source", "oracle"}, wantErr: `unknown source "oracle"`},
		{name: "postgres without dsn", args: []string{"--source", "postgres"}, wantErr: "--dsn or $METASCAN_DSN is required"},
		{name: "kafka without brokers", args: []string{"--source", "kafka"}, wantErr: "--brokers is required"},
		{name: "bad timeout", args: []string{"--source", "kafka", "--brokers", "a:1", "--timeout", "0s"}, wantErr: "--timeout must be positive"},
		{name: "unexpected argument", args: []string{"--source", "kafka", "--brokers", "a:1", "extra"}, wantErr: `unexpected argument "extra"`},
		{name: "unknown flag", args: []string{"--source", "kafka", "--nope"}, wantErr: "flag provided but not defined"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			getenv := func(k string) string { return tt.env[k] }
			got, err := parseExtract(tt.args, io.Discard, getenv)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("config = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestParseDiff(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    diffConfig
		wantErr string
	}{
		{name: "defaults", args: []string{"a.json", "b.json"}, want: diffConfig{oldPath: "a.json", newPath: "b.json", failOn: "breaking"}},
		{name: "flags after files", args: []string{"a.json", "b.json", "--json", "--fail-on", "any"}, want: diffConfig{oldPath: "a.json", newPath: "b.json", json: true, failOn: "any"}},
		{name: "flags between files", args: []string{"a.json", "--fail-on=none", "b.json"}, want: diffConfig{oldPath: "a.json", newPath: "b.json", failOn: "none"}},
		{name: "double dash", args: []string{"--json", "--", "-old.json", "b.json"}, want: diffConfig{oldPath: "-old.json", newPath: "b.json", json: true, failOn: "breaking"}},
		{name: "one file", args: []string{"a.json"}, wantErr: "want 2 snapshot files, got 1"},
		{name: "three files", args: []string{"a", "b", "c"}, wantErr: "got 3"},
		{name: "bad fail-on", args: []string{"--fail-on", "sometimes", "a", "b"}, wantErr: `--fail-on must be breaking, any or none`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseDiff(tt.args, io.Discard)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("config = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestParseHelp(t *testing.T) {
	var stderr bytes.Buffer
	_, err := parseDiff([]string{"-h"}, &stderr)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("error = %v, want flag.ErrHelp", err)
	}
	if !strings.Contains(stderr.String(), "--fail-on") && !strings.Contains(stderr.String(), "-fail-on") {
		t.Errorf("help output missing flags:\n%s", stderr.String())
	}
}

func TestNewConnector(t *testing.T) {
	tests := []struct {
		cfg  extractConfig
		want metascan.Connector
	}{
		{extractConfig{source: "postgres", dsn: "d", schemas: []string{"s"}}, &postgres.Connector{DSN: "d", Schemas: []string{"s"}}},
		{extractConfig{source: "mysql", dsn: "d", schemas: []string{"s"}}, &mysql.Connector{DSN: "d", Databases: []string{"s"}}},
		{extractConfig{source: "kafka", brokers: []string{"b:1"}, includeInternal: true}, &kafka.Connector{Brokers: []string{"b:1"}, IncludeInternal: true}},
	}
	for _, tt := range tests {
		if got := newConnector(tt.cfg); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("newConnector(%s) = %#v, want %#v", tt.cfg.source, got, tt.want)
		}
	}
	if c := newConnector(extractConfig{source: "kafka", brokers: []string{"b:1"}, tls: true}).(*kafka.Connector); len(c.Options) != 1 {
		t.Errorf("--tls should add one client option, got %d", len(c.Options))
	}
}

func writeSnapshot(t *testing.T, c metascan.Catalog) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "snap.json")
	if err := metascan.WriteFile(path, c); err != nil {
		t.Fatal(err)
	}
	return path
}

func snapshot(fields ...metascan.Field) metascan.Catalog {
	return metascan.Catalog{
		SchemaVersion: metascan.SchemaVersion,
		Source:        metascan.Source{Type: "postgres"},
		Datasets:      []metascan.Dataset{{Namespace: "public", Name: "users", Kind: metascan.KindTable, Fields: fields}},
	}
}

func TestRunDiff(t *testing.T) {
	id := metascan.Field{Name: "id", Type: "bigint", Position: 1}
	note := metascan.Field{Name: "note", Type: "text", Nullable: true, Position: 2}
	base := writeSnapshot(t, snapshot(id))
	additive := writeSnapshot(t, snapshot(id, note))
	breaking := writeSnapshot(t, snapshot(note))

	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
	}{
		{"no changes", []string{base, base}, exitOK, "No schema changes."},
		{"additive change passes", []string{base, additive}, exitOK, "+ field note: text"},
		{"additive change fails with --fail-on any", []string{base, additive, "--fail-on", "any"}, exitChanges, "1 change, 0 breaking"},
		{"breaking change fails", []string{base, breaking}, exitChanges, "- field id: bigint  [breaking]"},
		{"breaking change ignored with --fail-on none", []string{"--fail-on=none", base, breaking}, exitOK, "[breaking]"},
		{"missing file", []string{base, filepath.Join(t.TempDir(), "nope.json")}, exitError, ""},
		{"usage error", []string{base}, exitError, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(append([]string{"diff"}, tt.args...), &stdout, &stderr)
			if code != tt.wantCode {
				t.Fatalf("exit code = %d, want %d (stderr: %s)", code, tt.wantCode, stderr.String())
			}
			if !strings.Contains(stdout.String(), tt.wantStdout) {
				t.Errorf("stdout = %q, want containing %q", stdout.String(), tt.wantStdout)
			}
			if code == exitError && stderr.Len() == 0 {
				t.Error("error exit without a message on stderr")
			}
		})
	}
}

func TestRunDiffJSON(t *testing.T) {
	base := writeSnapshot(t, snapshot(metascan.Field{Name: "id", Type: "bigint"}))
	changed := writeSnapshot(t, snapshot(metascan.Field{Name: "id", Type: "text"}))

	var stdout bytes.Buffer
	if code := run([]string{"diff", "--json", base, changed}, &stdout, io.Discard); code != exitChanges {
		t.Fatalf("exit code = %d, want %d", code, exitChanges)
	}
	var got struct {
		Breaking bool `json:"breaking"`
		Changes  []struct {
			Action, Object, Dataset, Name, Attribute, Old, New string
			Breaking                                           bool
		} `json:"changes"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, stdout.String())
	}
	if !got.Breaking || len(got.Changes) != 1 {
		t.Fatalf("unexpected report: %+v", got)
	}
	c := got.Changes[0]
	if c.Action != "modified" || c.Object != "field" || c.Dataset != "public.users" || c.Name != "id" ||
		c.Attribute != "type" || c.Old != "bigint" || c.New != "text" || !c.Breaking {
		t.Errorf("unexpected change: %+v", c)
	}
}

type fakeConnector struct {
	cat metascan.Catalog
	err error
}

func (f fakeConnector) Name() string { return "fake" }
func (f fakeConnector) Extract(context.Context) (metascan.Catalog, error) {
	return f.cat, f.err
}

func withConnector(t *testing.T, c metascan.Connector) {
	t.Helper()
	orig := newConnector
	newConnector = func(extractConfig) metascan.Connector { return c }
	t.Cleanup(func() { newConnector = orig })
}

func TestRunExtract(t *testing.T) {
	cat := metascan.New("postgres")
	cat.Datasets = []metascan.Dataset{{Namespace: "public", Name: "users", Kind: metascan.KindTable}}
	withConnector(t, fakeConnector{cat: cat})

	out := filepath.Join(t.TempDir(), "snap.json")
	var stdout, stderr bytes.Buffer
	code := run([]string{"extract", "--source", "postgres", "--dsn", "x", "--no-timestamp", "-o", out}, &stdout, &stderr)
	if code != exitOK {
		t.Fatalf("exit code = %d (stderr: %s)", code, stderr.String())
	}
	got, err := metascan.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !got.ExtractedAt.IsZero() {
		t.Error("--no-timestamp left extracted_at set")
	}
	if _, ok := got.Dataset("public", "users"); !ok {
		t.Error("dataset missing from snapshot")
	}
	if !strings.Contains(stderr.String(), "wrote 1 datasets") {
		t.Errorf("stderr = %q", stderr.String())
	}
}

func TestRunExtractToStdout(t *testing.T) {
	withConnector(t, fakeConnector{cat: metascan.New("kafka")})
	var stdout bytes.Buffer
	if code := run([]string{"extract", "--source", "kafka", "--brokers", "x:1"}, &stdout, io.Discard); code != exitOK {
		t.Fatalf("exit code = %d", code)
	}
	if _, err := metascan.Decode(&stdout); err != nil {
		t.Errorf("stdout is not a valid snapshot: %v", err)
	}
}

func TestRunExtractFailureWritesNothing(t *testing.T) {
	withConnector(t, fakeConnector{err: errors.New("connection refused")})
	out := filepath.Join(t.TempDir(), "snap.json")
	var stderr bytes.Buffer
	if code := run([]string{"extract", "--source", "postgres", "--dsn", "x", "-o", out}, io.Discard, &stderr); code != exitError {
		t.Fatalf("exit code = %d, want %d", code, exitError)
	}
	if !strings.Contains(stderr.String(), "connection refused") {
		t.Errorf("stderr = %q", stderr.String())
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Error("snapshot file written despite extraction failure")
	}
}

func TestRunTopLevel(t *testing.T) {
	tests := []struct {
		args []string
		want int
	}{
		{nil, exitError},
		{[]string{"bogus"}, exitError},
		{[]string{"help"}, exitOK},
		{[]string{"version"}, exitOK},
		{[]string{"diff", "-h"}, exitOK},
	}
	for _, tt := range tests {
		if got := run(tt.args, io.Discard, io.Discard); got != tt.want {
			t.Errorf("run(%q) = %d, want %d", tt.args, got, tt.want)
		}
	}
}
