package env

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/secrets"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// TestWriteEnvFilePreservesComments verifies that mutating Connections and
// writing back via WriteEnvFile keeps user comments and unrelated top-level
// keys intact. This is the analogue of the AI-block preservation test: same
// Node graft path, exercised through the conns set/unset code path.
func TestWriteEnvFilePreservesComments(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")

	original := `# Sling environment file — managed by you.
# These connections move data between systems.

connections:
  # Production warehouse
  PG_PROD:
    type: postgres
    host: db.example.com
    user: app
  # Staging warehouse
  PG_STAGE:
    type: postgres
    host: stage.db.example.com

# Variables shared across runs
variables:
  region: us-west-2

# Custom block we don't manage — must survive untouched.
custom_section:
  retain: yes
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := LoadEnvFile(path)
	ef.Connections["NEW_PG"] = map[string]any{
		"type": "postgres",
		"host": "new.db.example.com",
		"user": "app",
	}
	if err := ef.WriteEnvFile(); err != nil {
		t.Fatalf("WriteEnvFile: %v", err)
	}

	got, _ := os.ReadFile(path)
	out := string(got)

	wantSubstrings := []string{
		"# Sling environment file — managed by you.",
		"# These connections move data between systems.",
		"# Production warehouse",
		"# Staging warehouse",
		"# Custom block we don't manage — must survive untouched.",
		"custom_section:",
		"retain: yes",
		"PG_PROD:",
		"PG_STAGE:",
		"NEW_PG:",
		"region: us-west-2",
	}
	for _, sub := range wantSubstrings {
		if !strings.Contains(out, sub) {
			t.Errorf("expected output to contain %q\n--- got ---\n%s", sub, out)
		}
	}
	// Legacy `variables:` block migrates to `env:` on save; the block contents
	// survive but the heading comment attached to the renamed key does not.
	if strings.Contains(out, "variables:") {
		t.Errorf("expected legacy variables: block to be renamed to env:\n--- got ---\n%s", out)
	}
	if !strings.Contains(out, "env:") {
		t.Errorf("expected env: block after legacy migration\n--- got ---\n%s", out)
	}
}

// TestWriteEnvFilePreservesInnerConnectionComments verifies that comments
// *inside* a connection mapping (above and trailing individual fields) survive
// mutating an unrelated field. This is the harder case the recursive merge is
// designed for: per-field HeadComment/LineComment inside nested mappings.
func TestWriteEnvFilePreservesInnerConnectionComments(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")

	original := `connections:
  PG_PROD:
    type: postgres
    # primary writer
    host: db.example.com # main DSN
    user: app
    # rotated quarterly
    password: ${PG_PASSWORD}
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := LoadEnvFile(path)
	// Mutate an unrelated field — the user changes.
	ef.Connections["PG_PROD"]["user"] = "app_v2"
	if err := ef.WriteEnvFile(); err != nil {
		t.Fatalf("WriteEnvFile: %v", err)
	}

	got, _ := os.ReadFile(path)
	out := string(got)

	for _, sub := range []string{
		"# primary writer",
		"# main DSN",
		"# rotated quarterly",
		"user: app_v2",
	} {
		if !strings.Contains(out, sub) {
			t.Errorf("expected output to contain %q\n--- got ---\n%s", sub, out)
		}
	}
}

// TestWriteEnvFileAssistRoundTrip verifies that the assist profile, stored as
// env.SLING_ASSIST (an inline map), gets serialized into env: and round-trips
// cleanly across Load/Save. The assist package owns the typed shape; from
// EnvFile's POV it's just a nested map under env.
func TestWriteEnvFileAssistRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")

	ef := LoadEnvFile(path)
	ef.Path = path
	if ef.Env == nil {
		ef.Env = map[string]any{}
	}
	ef.Env["SLING_ASSIST"] = map[string]any{
		"agent":          "claude",
		"hint_in_errors": true,
	}
	if err := ef.WriteEnvFile(); err != nil {
		t.Fatalf("WriteEnvFile: %v", err)
	}

	got, _ := os.ReadFile(path)
	out := string(got)

	for _, sub := range []string{"env:", "SLING_ASSIST:", "agent: claude", "hint_in_errors: true"} {
		if !strings.Contains(out, sub) {
			t.Errorf("expected output to contain %q\n--- got ---\n%s", sub, out)
		}
	}

	// Round-trip: load again, mutate, save, ensure env: stays a single block.
	ef2 := LoadEnvFile(path)
	raw, ok := ef2.Env["SLING_ASSIST"]
	if !ok {
		t.Fatalf("expected env.SLING_ASSIST after reload, got %+v", ef2.Env)
	}
	m, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("expected env.SLING_ASSIST to be map[string]any, got %T", raw)
	}
	if m["agent"] != "claude" {
		t.Fatalf("expected agent=claude after reload, got %+v", m)
	}
	m["hint_in_errors"] = false
	ef2.Env["SLING_ASSIST"] = m
	if err := ef2.WriteEnvFile(); err != nil {
		t.Fatalf("second WriteEnvFile: %v", err)
	}
	got, _ = os.ReadFile(path)
	out = string(got)
	// Match the start-of-line env: header, regardless of whether it's the very
	// first line (no preceding newline) or further down.
	headers := strings.Count(out, "\nenv:") + boolToInt(strings.HasPrefix(out, "env:"))
	if headers != 1 {
		t.Errorf("expected exactly one env: block, got\n%s", out)
	}
	if !strings.Contains(out, "hint_in_errors: false") {
		t.Errorf("SLING_ASSIST block did not update on second save\n--- got ---\n%s", out)
	}
}

// TestWriteEnvFileKeepsOnDiskEnvRefs fails if write materializes a ${VAR}
// that loadEnvFile interpolated from the process environment.
func TestWriteEnvFileKeepsOnDiskEnvRefs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	const leak = "hunter2-LEAK-TEST"
	t.Setenv("MY_PG_PASSWORD", leak)

	original := `connections:
  MY_PG:
    type: postgres
    host: localhost
    password: ${MY_PG_PASSWORD}
    port: 5432
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := LoadEnvFile(path)
	gotPass, _ := ef.Connections["MY_PG"]["password"].(string)
	if gotPass != leak {
		t.Fatalf("load should interpolate password, got %q", gotPass)
	}

	ef.Connections["MY_PG"]["port"] = "5433"
	if err := ef.WriteEnvFile(); err != nil {
		t.Fatalf("WriteEnvFile: %v", err)
	}

	got, _ := os.ReadFile(path)
	out := string(got)
	if !strings.Contains(out, "${MY_PG_PASSWORD}") {
		t.Errorf("expected on-disk ${MY_PG_PASSWORD} ref\n--- got ---\n%s", out)
	}
	if strings.Contains(out, leak) {
		t.Errorf("merge wrote interpolated secret %q\n--- got ---\n%s", leak, out)
	}
	if !strings.Contains(out, "5433") {
		t.Errorf("expected updated port\n--- got ---\n%s", out)
	}
}

func TestLookupConnectionLines(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `connections:
  MY_PG:
    type: postgres
    host: localhost
    password: ${MY_PG_PASSWORD}
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := LoadEnvFile(path)
	loc, err := ef.LookupConnection("MY_PG")
	if err != nil {
		t.Fatalf("LookupConnection: %v", err)
	}
	if loc.Path != path {
		t.Errorf("path: got %q want %q", loc.Path, path)
	}
	if loc.Connection != "MY_PG" {
		t.Errorf("connection: got %q", loc.Connection)
	}
	if loc.Line != 2 {
		t.Errorf("connection line: got %d want 2\n%s", loc.Line, original)
	}
	if len(loc.Missing) != 1 {
		t.Fatalf("missing: got %#v", loc.Missing)
	}
	if loc.Missing[0].Key != "password" {
		t.Errorf("missing key: got %q", loc.Missing[0].Key)
	}
	if loc.Missing[0].Var != "MY_PG_PASSWORD" {
		t.Errorf("missing var: got %q", loc.Missing[0].Var)
	}
	if loc.Missing[0].Line != 5 {
		t.Errorf("missing line: got %d want 5", loc.Missing[0].Line)
	}
}

func TestIsEnvVarRef(t *testing.T) {
	if !IsEnvVarRef("${MY_PG_PASSWORD}") {
		t.Error("expected ${MY_PG_PASSWORD} to be a ref")
	}
	if IsEnvVarRef("${my_pg_password}") {
		t.Error("lowercase var names are not refs")
	}
	if IsEnvVarRef("mypass") {
		t.Error("plaintext is not a ref")
	}
	if EnvVarRefName("${MY_PG_PASSWORD}") != "MY_PG_PASSWORD" {
		t.Error("EnvVarRefName")
	}
}

func TestParseDotEnv(t *testing.T) {
	tests := []struct {
		name     string
		content  string
		expected map[string]string
	}{
		{
			name:    "simple key=value",
			content: "FOO=bar",
			expected: map[string]string{
				"FOO": "bar",
			},
		},
		{
			name:    "single-line single-quoted JSON",
			content: `KEY='{"a": "b"}'`,
			expected: map[string]string{
				"KEY": `{"a": "b"}`,
			},
		},
		{
			name:    "single-line double-quoted JSON",
			content: `KEY="{\"a\": \"b\"}"`,
			expected: map[string]string{
				"KEY": `{\"a\": \"b\"}`,
			},
		},
		{
			name: "multi-line single-quoted JSON",
			content: `KEY='{
  "a": "b"
}'`,
			expected: map[string]string{
				"KEY": "{\n  \"a\": \"b\"\n}",
			},
		},
		{
			name:    "multi-line double-quoted value",
			content: "KEY=\"hello\nworld\"",
			expected: map[string]string{
				"KEY": "hello\nworld",
			},
		},
		{
			name: "multi-line with multiple keys",
			content: `BEFORE=hello
JSON_VAL='{
  "key": "value",
  "num": 42
}'
AFTER=world`,
			expected: map[string]string{
				"BEFORE":   "hello",
				"JSON_VAL": "{\n  \"key\": \"value\",\n  \"num\": 42\n}",
				"AFTER":    "world",
			},
		},
		{
			name: "comments and blank lines are skipped",
			content: `# this is a comment
FOO=bar

# another comment
BAZ=qux`,
			expected: map[string]string{
				"FOO": "bar",
				"BAZ": "qux",
			},
		},
		{
			name:    "value with equals sign",
			content: `CONN=postgres://user:pass@host/db?sslmode=require`,
			expected: map[string]string{
				"CONN": "postgres://user:pass@host/db?sslmode=require",
			},
		},
		{
			name: "multi-line with nested braces",
			content: `CONFIG='{
  "database": {
    "host": "localhost",
    "port": 5432
  }
}'`,
			expected: map[string]string{
				"CONFIG": "{\n  \"database\": {\n    \"host\": \"localhost\",\n    \"port\": 5432\n  }\n}",
			},
		},
		{
			name:    "unquoted value",
			content: `KEY=some value here`,
			expected: map[string]string{
				"KEY": "some value here",
			},
		},
		{
			name:    "empty value",
			content: `KEY=`,
			expected: map[string]string{
				"KEY": "",
			},
		},
		{
			name:    "double-quoted value with single quotes inside",
			content: `KEY="{'a': 'b'}"`,
			expected: map[string]string{
				"KEY": "{'a': 'b'}",
			},
		},
		{
			name:    "multi-line double-quoted with single quotes inside",
			content: "KEY=\"{\n  'a': 'b'\n}\"",
			expected: map[string]string{
				"KEY": "{\n  'a': 'b'\n}",
			},
		},
		{
			name:     "line without equals is skipped",
			content:  "NOPE",
			expected: map[string]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ParseDotEnv(tt.content)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestMergeDeclaredEnv(t *testing.T) {
	t.Setenv("MERGE_DECLARED_PROBE", "from-process")
	t.Setenv("MERGE_DECLARED_OVERRIDE", "from-process")

	got := MergeDeclaredEnv(map[string]any{
		"MERGE_DECLARED_OVERRIDE": "from-yaml",
		"MERGE_DECLARED_ONLY":     7,
	})

	assert.Equal(t, "from-process", got["MERGE_DECLARED_PROBE"])
	assert.Equal(t, "from-yaml", got["MERGE_DECLARED_OVERRIDE"])
	assert.Equal(t, 7, got["MERGE_DECLARED_ONLY"])

	empty := MergeDeclaredEnv(nil)
	assert.Equal(t, "from-process", empty["MERGE_DECLARED_PROBE"])
	assert.NotContains(t, empty, "MERGE_DECLARED_ONLY")
}

func TestValidateKeyAndEnvKey(t *testing.T) {
	for _, key := range []string{"MY_PG", "my-pg", "_PRIVATE", "PG1"} {
		if err := ValidateKey(key); err != nil {
			t.Errorf("ValidateKey(%q) unexpected error: %v", key, err)
		}
	}
	for _, key := range []string{"", " MY_PG", "MY_PG ", "MY PG", "1PG", "MY.PG"} {
		if err := ValidateKey(key); err == nil {
			t.Errorf("ValidateKey(%q) expected error", key)
		}
	}

	for _, key := range []string{"MY_PG_PASSWORD", "_X", "A1"} {
		if err := ValidateEnvKey(key); err != nil {
			t.Errorf("ValidateEnvKey(%q) unexpected error: %v", key, err)
		}
	}
	for _, key := range []string{"", "my_var", "MY-VAR", "MY.VAR", "1VAR"} {
		if err := ValidateEnvKey(key); err == nil {
			t.Errorf("ValidateEnvKey(%q) expected error", key)
		}
	}
}

func TestSetConnectionNodePreservesRestOfFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `# Sling environment file — managed by you.

connections:
  # Production warehouse
  PG_PROD:
    type: postgres
    host: db.example.com
    user: app
  PG_STAGE:
    type: postgres
    host: stage.db.example.com

# Variables shared across runs
env:
  region: us-west-2

# Custom block — must survive untouched.
custom_section:
  retain: yes
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := EnvFile{Path: path}
	err := ef.SetConnectionNode("PG_PROD", map[string]any{
		"type": "postgres",
		"host": "new.db.example.com",
		"user": "app",
		"port": 5432,
	}, map[string]any{"PG_PROD_TOKEN": "tok"})
	if err != nil {
		t.Fatalf("SetConnectionNode: %v", err)
	}

	out, _ := os.ReadFile(path)
	got := string(out)

	for _, sub := range []string{
		"# Sling environment file — managed by you.",
		"# Production warehouse",
		"PG_STAGE:",
		"stage.db.example.com",
		"# Variables shared across runs",
		"region: us-west-2",
		"# Custom block — must survive untouched.",
		"custom_section:",
		"host: new.db.example.com",
		"port: 5432",
		"PG_PROD_TOKEN: tok",
	} {
		if !strings.Contains(got, sub) {
			t.Errorf("expected output to contain %q\n--- got ---\n%s", sub, got)
		}
	}
	if strings.Contains(got, "host: db.example.com") {
		t.Errorf("old host value survived\n--- got ---\n%s", got)
	}

	// every original line except the edited field must survive verbatim, in order
	j := 0
	outLines := strings.Split(got, "\n")
	for _, line := range strings.Split(original, "\n") {
		if strings.TrimSpace(line) == "" || strings.Contains(line, "host: db.example.com") {
			continue
		}
		found := false
		for ; j < len(outLines); j++ {
			if outLines[j] == line {
				found = true
				j++
				break
			}
		}
		if !found {
			t.Errorf("original line did not survive in order: %q\n--- got ---\n%s", line, got)
		}
	}

	// a brand-new connection appends under connections:
	if err := ef.SetConnectionNode("PG_NEW", map[string]any{"type": "postgres", "host": "n"}, nil); err != nil {
		t.Fatalf("SetConnectionNode: %v", err)
	}
	out, _ = os.ReadFile(path)
	got = string(out)
	if !strings.Contains(got, "PG_NEW:") || !strings.Contains(got, "PG_STAGE:") {
		t.Errorf("new connection missing or staging dropped\n--- got ---\n%s", got)
	}
	// the unmanaged block must be after connections: (order preserved)
	if strings.Index(got, "custom_section:") < strings.Index(got, "PG_NEW:") {
		t.Errorf("custom block moved before connections\n--- got ---\n%s", got)
	}
}

// TestSetConnectionNodeNeverExpandsRefs is the regression guard for the GUI
// write path: the file on disk keeps ${VAR}, and the resolved value is never
// written, whatever the writing process's environment looks like.
func TestSetConnectionNodeNeverExpandsRefs(t *testing.T) {
	const leak = "hunter2-LEAK-TEST"

	cases := []struct {
		name    string
		mutate  func(t *testing.T)
		writeAt func(t *testing.T)
	}{
		{
			name:    "var still set at write",
			mutate:  func(t *testing.T) { t.Setenv("MY_PG_PASSWORD", leak) },
			writeAt: func(t *testing.T) { t.Setenv("MY_PG_PASSWORD", leak) },
		},
		{
			name:    "var unset before write",
			mutate:  func(t *testing.T) { t.Setenv("MY_PG_PASSWORD", leak) },
			writeAt: func(t *testing.T) { os.Unsetenv("MY_PG_PASSWORD") },
		},
		{
			name:    "process env differs from load time",
			mutate:  func(t *testing.T) { t.Setenv("MY_PG_PASSWORD", leak) },
			writeAt: func(t *testing.T) { t.Setenv("MY_PG_PASSWORD", "other-value") },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "env.yaml")
			original := `connections:
  MY_PG:
    type: postgres
    host: localhost
    password: ${MY_PG_PASSWORD}
    port: 5432
`
			if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
				t.Fatal(err)
			}

			tc.mutate(t)
			ef := LoadEnvFile(path) // expands in memory, as the CLI does
			tc.writeAt(t)

			// the GUI payload carries the on-disk ref, not the resolved value
			err := ef.SetConnectionNode("MY_PG", map[string]any{
				"type":     "postgres",
				"host":     "localhost",
				"password": "${MY_PG_PASSWORD}",
				"port":     5433,
			}, nil)
			if err != nil {
				t.Fatalf("SetConnectionNode: %v", err)
			}

			out, _ := os.ReadFile(path)
			got := string(out)
			if !strings.Contains(got, "${MY_PG_PASSWORD}") {
				t.Errorf("expected on-disk ${MY_PG_PASSWORD} ref\n--- got ---\n%s", got)
			}
			if strings.Contains(got, leak) {
				t.Errorf("resolved secret written to disk\n--- got ---\n%s", got)
			}
			if !strings.Contains(got, "5433") {
				t.Errorf("expected updated port\n--- got ---\n%s", got)
			}
		})
	}
}

// TestSetConnectionNodeKeepsUnchangedRefs verifies that an untouched ref field
// stays a ref (the incoming value is identical, so no expansion is involved).
func TestSetConnectionNodeKeepsUnchangedRefs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `connections:
  MY_PG:
    type: postgres
    password: ${MY_PG_PASSWORD}
    ssh_private_key: ${MY_PG_SSH_PRIVATE_KEY}
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := EnvFile{Path: path}
	err := ef.SetConnectionNode("MY_PG", map[string]any{
		"type":            "postgres",
		"password":        "${MY_PG_PASSWORD}",
		"ssh_private_key": "${MY_PG_SSH_PRIVATE_KEY}",
	}, nil)
	if err != nil {
		t.Fatalf("SetConnectionNode: %v", err)
	}

	out, _ := os.ReadFile(path)
	got := string(out)
	if !strings.Contains(got, "${MY_PG_PASSWORD}") || !strings.Contains(got, "${MY_PG_SSH_PRIVATE_KEY}") {
		t.Errorf("refs were not kept\n--- got ---\n%s", got)
	}
}

func TestDeleteConnectionNodePreservesNeighborsAndTrailingComment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `# top
connections:
  PG_A:
    type: postgres
  # keep me (block trailing)
  PG_B:
    type: mysql
    # deeper trailing

env:
  region: us-west-2
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := EnvFile{Path: path}
	if err := ef.DeleteConnectionNode("PG_A"); err != nil {
		t.Fatalf("DeleteConnectionNode: %v", err)
	}
	out, _ := os.ReadFile(path)
	got := string(out)
	if strings.Contains(got, "PG_A") {
		t.Errorf("PG_A not removed\n--- got ---\n%s", got)
	}
	for _, sub := range []string{"PG_B:", "# keep me (block trailing)", "region: us-west-2"} {
		if !strings.Contains(got, sub) {
			t.Errorf("expected %q to survive\n--- got ---\n%s", sub, got)
		}
	}

	// deleting the LAST entry keeps the block trailing comment
	if err := ef.DeleteConnectionNode("PG_B"); err != nil {
		t.Fatalf("DeleteConnectionNode: %v", err)
	}
	out, _ = os.ReadFile(path)
	got = string(out)
	if strings.Contains(got, "PG_B") {
		t.Errorf("PG_B not removed\n--- got ---\n%s", got)
	}
	for _, sub := range []string{"connections:", "env:", "region: us-west-2"} {
		if !strings.Contains(got, sub) {
			t.Errorf("expected %q to survive\n--- got ---\n%s", sub, got)
		}
	}
	if !strings.Contains(got, "deeper trailing") {
		t.Errorf("block trailing comment was eaten\n--- got ---\n%s", got)
	}

	// missing connection is an error
	if err := ef.DeleteConnectionNode("NOPE"); err == nil {
		t.Error("expected error for missing connection")
	}
}

func TestConnectionNamesAndEnvKeysRaw(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `connections:
  MY_PG:
    type: postgres
    password: ${SOME_UNSET_REF}
  my_mongo:
    type: mongodb
variables:
  LEGACY_VAR: ${SOME_UNSET_REF}
  OTHER: x
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := EnvFile{Path: path}
	names, err := ef.ConnectionNames()
	if err != nil {
		t.Fatalf("ConnectionNames: %v", err)
	}
	assert.Equal(t, []string{"MY_PG", "my_mongo"}, names)

	keys, err := ef.EnvKeys()
	if err != nil {
		t.Fatalf("EnvKeys: %v", err)
	}
	assert.Equal(t, []string{"LEGACY_VAR", "OTHER"}, keys)

	// raw parse must not expand ${VAR}
	raw, err := ef.RawConnections()
	if err != nil {
		t.Fatalf("RawConnections: %v", err)
	}
	assert.Equal(t, "${SOME_UNSET_REF}", raw["MY_PG"]["password"])
}

func TestParseEnvFileConnectionsKeepsRefs(t *testing.T) {
	t.Setenv("PARSE_TEST_PASSWORD", "hunter2-PARSE-TEST")
	raw, err := ParseEnvFileConnections(`connections:
  MY_PG:
    type: postgres
    password: ${PARSE_TEST_PASSWORD}
`)
	if err != nil {
		t.Fatalf("ParseEnvFileConnections: %v", err)
	}
	if got := raw["MY_PG"]["password"]; got != "${PARSE_TEST_PASSWORD}" {
		t.Fatalf("expected raw ref, got %v", got)
	}
}

func TestSetEnvNodes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `connections:
  MY_PG:
    type: postgres
env:
  EXISTING: one
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := EnvFile{Path: path}
	// new key + unchanged existing value: allowed
	err := ef.SetEnvNodes(map[string]any{"EXISTING": "one", "NEW_KEY": "two"}, false)
	if err != nil {
		t.Fatalf("SetEnvNodes: %v", err)
	}
	out, _ := os.ReadFile(path)
	got := string(out)
	if !strings.Contains(got, "NEW_KEY: two") || !strings.Contains(got, "EXISTING: one") {
		t.Errorf("env updates missing\n--- got ---\n%s", got)
	}

	// changing an existing value requires allowOverwrite
	err = ef.SetEnvNodes(map[string]any{"EXISTING": "changed"}, false)
	if err == nil {
		t.Fatal("expected refusal to overwrite existing env var")
	}
	if err = ef.SetEnvNodes(map[string]any{"EXISTING": "changed"}, true); err != nil {
		t.Fatalf("SetEnvNodes with overwrite: %v", err)
	}
	out, _ = os.ReadFile(path)
	got = string(out)
	if !strings.Contains(got, "EXISTING: changed") {
		t.Errorf("env var not updated\n--- got ---\n%s", got)
	}
	if !strings.Contains(got, "MY_PG:") {
		t.Errorf("connections block lost\n--- got ---\n%s", got)
	}

	// invalid env var name
	if err = ef.SetEnvNodes(map[string]any{"lower": "x"}, true); err == nil {
		t.Error("expected error for lowercase env var name")
	}
}

func TestSetEnvNodesLegacyVariablesBlock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `connections:
  MY_PG:
    type: postgres
variables:
  LEGACY: one
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := EnvFile{Path: path}
	if err := ef.SetEnvNodes(map[string]any{"NEW_ONE": "x"}, false); err != nil {
		t.Fatalf("SetEnvNodes: %v", err)
	}
	out, _ := os.ReadFile(path)
	got := string(out)
	if !strings.Contains(got, "variables:") || !strings.Contains(got, "NEW_ONE: x") {
		t.Errorf("expected writes to land in the legacy variables block\n--- got ---\n%s", got)
	}
	if strings.Contains(got, "\nenv:") {
		t.Errorf("should not create a second env block\n--- got ---\n%s", got)
	}
}

func TestDeleteConnectionNodeOnlyEntryKeepsComment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "env.yaml")
	original := `connections:
  ONLY:
    type: postgres
  # block trailing
env:
  A: b
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	ef := EnvFile{Path: path}
	if err := ef.DeleteConnectionNode("ONLY"); err != nil {
		t.Fatalf("DeleteConnectionNode: %v", err)
	}
	out, _ := os.ReadFile(path)
	got := string(out)
	if strings.Contains(got, "ONLY") {
		t.Errorf("entry not removed\n--- got ---\n%s", got)
	}
	if !strings.Contains(got, "# block trailing") {
		t.Errorf("trailing comment was eaten\n--- got ---\n%s", got)
	}
	if !strings.Contains(got, "A: b") {
		t.Errorf("env block lost\n--- got ---\n%s", got)
	}
}

// --- EnvFileEditor golden tests (plan 8.9) ---
//
// Every case under testdata is `<case>.in.yaml` fed through one
// edit operation and compared byte-for-byte with `<case>.out.yaml`. Cases
// without an .out.yaml must fail without touching the file.

// editTestPath materializes body at env.yaml inside a temp dir and loads it.
func editTestPath(t *testing.T, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "env.yaml")
	if len(body) > 0 {
		if err := os.WriteFile(path, body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func TestEnvFileEditorGolden(t *testing.T) {
	// templateOrder fakes the registration core/dbio/connection does at init:
	// type first, then the template property order of the type.
	savedOrder := TemplateKeyOrder
	TemplateKeyOrder = func(props map[string]any) []string {
		if cast.ToString(props["type"]) == "sqlite" {
			return []string{"instance", "database"}
		}
		return nil
	}
	defer func() { TemplateKeyOrder = savedOrder }()

	cases := map[string]func(e *EnvFileEditor) error{
		"update": func(e *EnvFileEditor) error {
			return e.Set("PG_PROD", g.M("type", "postgres", "host", "db2.example.com"), EditOptions{AllowOverwrite: true})
		},
		"replace": func(e *EnvFileEditor) error {
			return e.Set("PG_STAGE", g.M("type", "postgres", "host", "stage.db.example.com", "tls", false),
				EditOptions{Replace: true, AllowOverwrite: true})
		},
		"new-entry": func(e *EnvFileEditor) error {
			return e.Set("SQLITE_MAIN", g.M("type", "sqlite", "port", 1235, "instance", "main.db", "extra", "x"), EditOptions{})
		},
		"rename": func(e *EnvFileEditor) error {
			return e.Rename("PG_STAGE", "PG_STAGING")
		},
		"delete-first": func(e *EnvFileEditor) error {
			return e.Delete("A")
		},
		"delete-middle": func(e *EnvFileEditor) error {
			return e.Delete("B")
		},
		"delete-last": func(e *EnvFileEditor) error {
			return e.Delete("C")
		},
		"delete-only": func(e *EnvFileEditor) error {
			return e.Delete("ONLY")
		},
		"empty": func(e *EnvFileEditor) error {
			return e.Set("FIRST", g.M("type", "duckdb", "instance", "a.db"), EditOptions{})
		},
		"crlf": func(e *EnvFileEditor) error {
			return e.Set("A", g.M("type", "postgres", "host", "changed.example.com"), EditOptions{AllowOverwrite: true})
		},
		"url-entry": func(e *EnvFileEditor) error {
			return e.Set("PG_URL", g.M("url", "postgres://user:pass@db.example.com:5432/mydb"), EditOptions{AllowOverwrite: true})
		},
		"setenv": func(e *EnvFileEditor) error {
			return e.SetEnv(g.M("SLING_BUCKET", "s3://acme-bucket"), true)
		},
		"setenv-legacy": func(e *EnvFileEditor) error {
			return e.SetEnv(g.M("NEW_VAR", "x"), true)
		},
		"promote": func(e *EnvFileEditor) error {
			// the shape PromoteLiteralSecrets leaves behind: the prop holds
			// the ref, the literal travels in EnvUpdates
			return e.Set("PG_NEW", g.M("type", "postgres", "host", "h", "password", "${PG_NEW_PASSWORD}"),
				EditOptions{EnvUpdates: g.M("PG_NEW_PASSWORD", "hunter3")})
		},
	}

	for name, op := range cases {
		t.Run(name, func(t *testing.T) {
			inPath := filepath.Join("testdata", name+".in.yaml")
			outPath := filepath.Join("testdata", name+".out.yaml")

			in, inErr := os.ReadFile(inPath)
			if inErr != nil && !os.IsNotExist(inErr) {
				t.Fatal(inErr)
			}
			path := editTestPath(t, in)

			e, err := LoadEnvEditor(path)
			if err != nil {
				t.Fatalf("LoadEnvEditor: %v", err)
			}
			if err := op(e); err != nil {
				t.Fatalf("op: %v", err)
			}
			if err := e.Save(""); err != nil {
				t.Fatalf("Save: %v", err)
			}

			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if os.Getenv("WRITE_GOLDEN") != "" {
				if err := os.WriteFile(outPath, got, 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatalf("missing golden %s: %v", outPath, err)
			}
			if string(got) != string(want) {
				t.Errorf("golden mismatch\n--- got ---\n%s\n--- want ---\n%s", got, want)
			}
		})
	}
}

// TestEnvFileEditorRefusals covers the cases where the editor must fail
// without changing the file: YAML anchors in Replace mode and a multi-doc file.
func TestEnvFileEditorRefusals(t *testing.T) {
	t.Run("anchors refused in replace mode", func(t *testing.T) {
		path := editTestPath(t, []byte(`connections:
  BASE: &base
    type: postgres
    host: base.example.com
  PG_COPY:
    <<: *base
    port: 5433
`))
		before, _ := os.ReadFile(path)
		e, err := LoadEnvEditor(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Set("PG_COPY", g.M("type", "postgres", "port", 5434), EditOptions{Replace: true, AllowOverwrite: true}); err == nil {
			t.Fatal("expected an anchor error")
		} else if !strings.Contains(err.Error(), "anchors") {
			t.Errorf("error should mention anchors: %v", err)
		}
		after, _ := os.ReadFile(path)
		if string(before) != string(after) {
			t.Errorf("the file changed on a refused edit\n--- before ---\n%s\n--- after ---\n%s", before, after)
		}

		// merge mode keeps today's behavior: the entry is merged in place
		if err := e.Set("PG_COPY", g.M("port", 5434), EditOptions{AllowOverwrite: true}); err != nil {
			t.Fatalf("merge set: %v", err)
		}
	})

	t.Run("multi-document refused", func(t *testing.T) {
		path := editTestPath(t, []byte("connections:\n  A:\n    type: postgres\n---\nenv:\n  K: v\n"))
		if _, err := LoadEnvEditor(path); err == nil {
			t.Fatal("expected a multi-document error")
		}
	})
}

// TestEnvFileEditorSave covers the sha guard and the atomic write of Save.
func TestEnvFileEditorSave(t *testing.T) {
	body := "connections:\n  A:\n    type: postgres\n    host: a\n"

	t.Run("sha mismatch keeps the file", func(t *testing.T) {
		path := editTestPath(t, []byte(body))
		e, _ := LoadEnvEditor(path)
		if err := e.Set("B", g.M("type", "duckdb", "instance", "b.db"), EditOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := e.Save("not-the-sha"); err == nil {
			t.Fatal("expected ErrStaleEnvFile")
		} else if err != ErrStaleEnvFile {
			t.Errorf("got %v, want ErrStaleEnvFile", err)
		}
		after, _ := os.ReadFile(path)
		if string(after) != body {
			t.Errorf("a refused save changed the file:\n%s", after)
		}
		// saving against the loaded sha works
		if err := e.Save(e.Sha()); err != nil {
			t.Fatalf("Save(sha): %v", err)
		}
	})

	t.Run("two editors: the second save fails", func(t *testing.T) {
		path := editTestPath(t, []byte(body))
		e1, _ := LoadEnvEditor(path)
		e2, _ := LoadEnvEditor(path)
		if err := e1.Set("B", g.M("type", "duckdb", "instance", "b.db"), EditOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := e1.Save(e1.Sha()); err != nil {
			t.Fatalf("first save: %v", err)
		}
		if err := e2.Set("C", g.M("type", "sqlite", "instance", "c.db"), EditOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := e2.Save(e2.Sha()); err != ErrStaleEnvFile {
			t.Errorf("second save: %v, want ErrStaleEnvFile", err)
		}
		// C must not be on disk: the stale save wrote nothing
		final, _ := os.ReadFile(path)
		if strings.Contains(string(final), "C:") {
			t.Errorf("the stale save landed:\n%s", final)
		}
	})

	t.Run("atomic save keeps the file mode", func(t *testing.T) {
		path := editTestPath(t, []byte(body))
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
		e, _ := LoadEnvEditor(path)
		if err := e.Set("B", g.M("type", "duckdb", "instance", "b.db"), EditOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := e.Save(""); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("mode = %v, want 0600", info.Mode().Perm())
		}
		entries, err := os.ReadDir(filepath.Dir(path))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 {
			names := []string{}
			for _, entry := range entries {
				names = append(names, entry.Name())
			}
			t.Errorf("temp files left behind: %v", names)
		}
	})

	t.Run("save to a missing file creates it", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "sub", "env.yaml")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		e, err := LoadEnvEditor(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Set("FIRST", g.M("type", "duckdb", "instance", "a.db"), EditOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := e.Save(""); err != nil {
			t.Fatalf("Save: %v", err)
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(got), "type: duckdb") {
			t.Errorf("the created file is not a valid env file:\n%s", got)
		}
	})
}

// TestEnvFileEditorGet covers Names and the raw Get of the editor: refs stay
// refs, a URL entry reports its url, and the location carries the line.
func TestEnvFileEditorGet(t *testing.T) {
	path := editTestPath(t, []byte(`# head
connections:
  # the production warehouse
  PG_PROD:
    type: postgres
    host: db.example.com
    password: ${PG_PROD_PASSWORD}
  PG_URL: postgres://u:p@h:5432/d
`))
	e, err := LoadEnvEditor(path)
	if err != nil {
		t.Fatal(err)
	}
	names := e.Names()
	if len(names) != 2 || names[0] != "PG_PROD" || names[1] != "PG_URL" {
		t.Errorf("Names() = %v", names)
	}

	props, loc, found := e.Get("pg_prod") // case-insensitive
	if !found {
		t.Fatal("PG_PROD not found")
	}
	if props["password"] != "${PG_PROD_PASSWORD}" {
		t.Errorf("password = %v, want the raw ref", props["password"])
	}
	if loc.Line != 4 {
		t.Errorf("line = %d, want 4", loc.Line)
	}
	if len(loc.Missing) != 1 || loc.Missing[0].Var != "PG_PROD_PASSWORD" {
		t.Errorf("missing = %+v", loc.Missing)
	}

	props, loc, found = e.Get("PG_URL")
	if !found {
		t.Fatal("PG_URL not found")
	}
	if props["url"] != "postgres://u:p@h:5432/d" {
		t.Errorf("url props = %v", props)
	}
	if _, _, notFound := e.Get("NOPE"); notFound {
		t.Error("NOPE should not be found")
	}
	_ = loc
}

func TestEnvFileEditorGetSkipsEnvKeys(t *testing.T) {
	path := editTestPath(t, []byte(`connections:
  PG_PROD:
    type: postgres
    password: ${PG_PROD_PASSWORD}
env:
  PG_PROD_PASSWORD: secret
`))
	e, err := LoadEnvEditor(path)
	require.NoError(t, err)
	_, loc, found := e.Get("PG_PROD")
	require.True(t, found)
	assert.Empty(t, loc.Missing)
}

func TestEnvFileEditorEnv(t *testing.T) {
	path := editTestPath(t, []byte(`connections:
  PG_PROD:
    type: postgres
env:
  A: one
  B: ${A}
`))
	e, err := LoadEnvEditor(path)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"A": "one", "B": "${A}"}, e.Env())

	path = editTestPath(t, []byte("variables:\n  V: legacy\n"))
	e, err = LoadEnvEditor(path)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"V": "legacy"}, e.Env())
}

func TestLookupConnectionSkipsEnvBlockRefs(t *testing.T) {
	body := `connections:
  PG:
    type: postgres
    host: ${A}
    user: ${B}
    password: ${C}
    database: ${E}
    port: ${F}
env:
  A: plain
  C: ${D}
  E: ""
variables:
  F: legacy
`
	loc, err := LookupConnectionBody(body, "PG", "env.yaml")
	require.NoError(t, err)
	got := map[string]int{}
	for _, m := range loc.Missing {
		got[m.Var] = m.Line
	}
	assert.Equal(t, map[string]int{"B": 5, "C": 6, "E": 7, "F": 8}, got)

	// no env block: the legacy variables block counts
	body = `connections:
  PG:
    type: postgres
    port: ${F}
variables:
  F: legacy
`
	loc, err = LookupConnectionBody(body, "PG", "env.yaml")
	require.NoError(t, err)
	assert.Empty(t, loc.Missing)
}

func TestOAuthAppsFor(t *testing.T) {
	apps := OAuthApps{
		"gmail":       {"client_id": "g"},
		"hubspot":     {"client_id": "h"},
		"hubspot-dev": {"client_id": "hd"},
	}
	for spec, want := range map[string]string{
		"gmail":       "g",
		"GMAIL":       "g",
		"gmail-dev":   "g",
		"hubspot-dev": "hd",
		"hubspot":     "h",
	} {
		app, ok := apps.For(spec)
		require.True(t, ok, spec)
		assert.Equal(t, want, app["client_id"], spec)
	}
	for _, spec := range []string{"", "stripe-dev", "https://example.com/gmail.yaml"} {
		_, ok := apps.For(spec)
		assert.False(t, ok, spec)
	}
}

func TestWriteRefusesInvalidEnvFile(t *testing.T) {
	cases := map[string]string{
		"tab":        "connections:\n  PG1:\n\t host: h\n    type: postgres\n",
		"bad conn":   "connections:\n  PG1:\n    type: postgres\n  PG2: [bad]\n",
		"conns list": "connections:\n  - PG1\nenv:\n  KEEP: me\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "env.yaml")
			assert.NoError(t, os.WriteFile(path, []byte(body), 0o644))

			ef := LoadEnvFile(path)
			ef.Connections["PG3"] = map[string]any{"type": "postgres"}
			assert.ErrorContains(t, ef.WriteEnvFile(), "Fix it before sling changes the file")
			assert.ErrorContains(t, ef.CheckFile(), "Fix it before sling changes the file")

			after, _ := os.ReadFile(path)
			assert.Equal(t, body, string(after))
		})
	}
}

func TestRepairEnvYAML(t *testing.T) {
	const nb = " "
	cases := []struct {
		name, body string
		repaired   bool
	}{
		{"nbsp everywhere", "connections:\n" + nb + nb + "MSSQL:\n" + nb + nb + nb + nb + "type:" + nb + "sqlserver\n" + nb + nb + nb + nb + "host:" + nb + "TEST101\n", true},
		{"nbsp indent only", "connections:\n" + nb + nb + "MSSQL:\n" + nb + nb + nb + nb + "type: sqlserver\n" + nb + nb + nb + nb + "host: TEST101\n", true},
		{"tabs only", "connections:\n\tMSSQL:\n\t\ttype: sqlserver\n\t\thost: TEST101\n", true},
		{"spaces then tab", "connections:\r\n  MSSQL:\r\n\ttype: sqlserver\r\n\thost: TEST101\r\n", true},
		{"valid with nbsp in value", "connections:\n  MSSQL:\n    type: sqlserver\n    host: TEST101\n    password: 'a" + nb + "b'\n", false},
		{"unrepairable", "connections:\n  MSSQL:\n\t host: TEST101\n    type: sqlserver\n", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := string(repairEnvYAML([]byte(c.body)))
			if !c.repaired {
				assert.Equal(t, c.body, got)
				return
			}
			ef, err := loadEnvFile(c.body, "")
			assert.NoError(t, err)
			assert.Equal(t, "sqlserver", ef.Connections["MSSQL"]["type"])
			assert.Equal(t, "TEST101", ef.Connections["MSSQL"]["host"])
			assert.NotContains(t, got, nb)
			assert.NotContains(t, got, "\t")
		})
	}
}

func TestWriteRepairsEnvFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "env.yaml")
	body := "connections:\n  KEEP:\n    type: postgres\n    host: h\n"
	assert.NoError(t, os.WriteFile(path, []byte(body), 0o644))

	ef := LoadEnvFile(path)
	assert.NoError(t, ef.CheckFile())
	ef.Connections["NEW"] = map[string]any{"type": "postgres", "host": "n"}
	assert.NoError(t, ef.WriteEnvFile())

	after, _ := os.ReadFile(path)
	assert.NotContains(t, string(after), " ")
	reloaded := LoadEnvFile(path)
	assert.Equal(t, "h", reloaded.Connections["KEEP"]["host"])
	assert.Equal(t, "n", reloaded.Connections["NEW"]["host"])
}

// TestRepairKeepsValues breaks MSSQL with NBSP indentation, so a repair runs
// over the whole file, and checks that the OTHER password is never changed.
func TestRepairKeepsValues(t *testing.T) {
	const nb = " "
	broken := "connections:\n" + nb + nb + "MSSQL:\n" + nb + nb + nb + nb + "type: sqlserver\n"
	cases := []struct {
		name, other, password string
		repaired              bool
	}{
		{"quoted colon nbsp", "    password: 'ab:" + nb + "cd'\n", "ab:" + nb + "cd", true},
		{"plain colon nbsp", "    password: ab:" + nb + "cd\n", "ab:" + nb + "cd", true},
		{"leading nbsp in value", "    password: \"" + nb + "abc\"\n", nb + "abc", true},
		{"tab in block scalar", "    password: |\n      line1\n      \tline2\n", "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := broken + "  OTHER:\n    type: postgres\n" + c.other
			ef, err := loadEnvFile(body, "")
			assert.Equal(t, c.repaired, ef.Repaired)
			if !c.repaired {
				assert.Error(t, err)
				assert.Equal(t, body, string(repairEnvYAML([]byte(body))))
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, "sqlserver", ef.Connections["MSSQL"]["type"])
			assert.Equal(t, c.password, ef.Connections["OTHER"]["password"])
		})
	}

	ef, err := loadEnvFile("connections:\n  PG:\n    password: 'a"+nb+"b'\n", "")
	assert.NoError(t, err)
	assert.False(t, ef.Repaired)
}

func TestSecretValuesRedact(t *testing.T) {
	s := &secretValues{set: map[string]struct{}{}}
	assert.Equal(t, "pass abc", s.Redact("pass abc"))

	s.Add("abc") // too short
	s.Add("s3cr3t")
	s.Add("s3cr3t-long")
	assert.Equal(t, "pass *** and *** abc", s.Redact("pass s3cr3t-long and s3cr3t abc"))

	ll := &g.LogLine{Text: "token is %s", Args: []any{"s3cr3t", g.M("k", "v")}}
	out := s.RedactLogLine(ll)
	assert.Equal(t, "token is ***", out.Text)
	assert.Equal(t, []any{g.M("k", "v")}, out.Args)
	assert.Equal(t, "token is %s", ll.Text, "original stays")

	clean := &g.LogLine{Text: "nothing %s", Args: []any{"here"}}
	assert.Same(t, clean, s.RedactLogLine(clean))
}

func TestRedactJSON(t *testing.T) {
	defer func(r, e *secretValues) { resolvedSecrets, envRefValues = r, e }(resolvedSecrets, envRefValues)
	resolvedSecrets = &secretValues{set: map[string]struct{}{}}
	envRefValues = &secretValues{set: map[string]struct{}{}}

	key := "-----BEGIN KEY-----\nabc\"<&>\n-----END KEY-----"
	AddSecretValue(key)
	envRefValues.addAll(g.M("DB_USER", "postgres", "NESTED", []any{"list-value-1"}))

	doc := g.Marshal(g.M(
		"conn_type", "postgres", "user", "postgres", "rows", int64(9223372036854775000),
		"error", "failed: "+key, "list", []any{"list-value-1"},
		"task", g.Marshal(g.M("private_key", key)),
	))
	out, err := g.UnmarshalMap(RedactJSON(doc))
	assert.NoError(t, err)
	assert.Equal(t, "postgres", out["conn_type"], "the Platform reads the connection type")
	assert.Equal(t, "***", out["user"])
	assert.Equal(t, "failed: ***", out["error"])
	assert.Equal(t, []any{"***"}, out["list"])
	assert.Equal(t, `{"private_key":"***"}`, out["task"])
	assert.Contains(t, RedactJSON(doc), "9223372036854775000")
}

func TestIsSecretPath(t *testing.T) {
	secret := [][]string{
		{}, {"password"}, {"PASSWORD"}, {"token"}, {"motherduck_token"}, {"url"}, {"http_url"},
		{"catalog_uri"}, {"conn_string"}, {"ssh_private_key"}, {"private_key_passphrase"},
		{"client_secret"}, {"secrets", "database"}, {"secrets", "url"}, {"inputs", "api_key"},
		{"ODOO_PASSWORD"}, {"DATABASE_URL"}, {"DB_URL_808"}, {"key"}, {"headers", "Authorization"},
		{"secrets", "apiKey"}, {"ssh_tunnel"}, {"azure_sas_svc_url"},
	}
	for _, path := range secret {
		assert.True(t, IsSecretPath(path), path)
	}
	public := [][]string{
		{"host"}, {"database"}, {"user"}, {"username"}, {"port"}, {"account"}, {"region"},
		{"inputs", "url"}, {"inputs", "base_url"}, {"inputs", "database"}, {"ODOO_DATABASE"},
		{"client_id"}, {"keyspace"}, {"monkey"}, {"curls"},
	}
	for _, path := range public {
		assert.False(t, IsSecretPath(path), path)
	}
}

func TestLoadEnvFileExpandsOwnVariables(t *testing.T) {
	unset := func(keys ...string) {
		t.Cleanup(func() {
			for _, k := range keys {
				os.Unsetenv(k)
			}
		})
	}

	for _, block := range []string{"variables", "env"} {
		t.Run(block+" block first load", func(t *testing.T) {
			key := "ELX_HOST_" + strings.ToUpper(block)
			unset(key)
			body := block + ":\n  " + key + ": h1\nconnections:\n  C:\n    type: postgres\n    host: ${" + key + "}\n"
			ef, err := loadEnvFile(body, "")
			assert.NoError(t, err)
			assert.Equal(t, "h1", ef.Connections["C"]["host"])
			assert.Equal(t, "h1", os.Getenv(key))
		})
	}

	t.Run("block value references real env", func(t *testing.T) {
		t.Setenv("ELX_REAL", "abc")
		unset("ELX_K")
		body := "env:\n  ELX_K: ${ELX_REAL}-x\nconnections:\n  C:\n    type: postgres\n    host: ${ELX_K}\n"
		ef, err := loadEnvFile(body, "")
		assert.NoError(t, err)
		assert.Equal(t, "abc-x", ef.Connections["C"]["host"])
		assert.Equal(t, "abc-x", os.Getenv("ELX_K"))
	})

	t.Run("block value references other block key", func(t *testing.T) {
		unset("ELX_A", "ELX_B")
		body := "env:\n  ELX_A: one\n  ELX_B: ${ELX_A}-two\nconnections:\n  C:\n    type: postgres\n    host: ${ELX_B}\n"
		ef, err := loadEnvFile(body, "")
		assert.NoError(t, err)
		assert.Equal(t, "one-two", ef.Connections["C"]["host"])
	})

	t.Run("real env var wins", func(t *testing.T) {
		t.Setenv("ELX_P", "real")
		body := "env:\n  ELX_P: file\nconnections:\n  C:\n    type: postgres\n    host: ${ELX_P}\n"
		ef, err := loadEnvFile(body, "")
		assert.NoError(t, err)
		assert.Equal(t, "real", ef.Connections["C"]["host"])
		assert.Equal(t, "real", os.Getenv("ELX_P"))
	})

	t.Run("unknown ref stays literal", func(t *testing.T) {
		body := "connections:\n  C:\n    type: postgres\n    host: ${ELX_UNSET}\n"
		ef, err := loadEnvFile(body, "")
		assert.NoError(t, err)
		assert.Equal(t, "${ELX_UNSET}", ef.Connections["C"]["host"])
	})
}

func TestLoadEnvFileReloadsEditedVariables(t *testing.T) {
	t.Cleanup(func() { os.Unsetenv("ELR_K") })
	load := func(val string) EnvFile {
		body := "env:\n  ELR_K: " + val + "\nconnections:\n  C:\n    type: postgres\n    host: ${ELR_K}\n"
		ef, err := loadEnvFile(body, "")
		assert.NoError(t, err)
		return ef
	}

	assert.Equal(t, "v1", load("v1").Connections["C"]["host"])
	ef := load("v2")
	assert.Equal(t, "v2", ef.Connections["C"]["host"])
	assert.Equal(t, "v2", os.Getenv("ELR_K"))
}

// TestWriteEnvFileKeepsOwnVariableRefs fails if write materializes a ${VAR}
// that the file defines in its own variables block, after another load changed
// the process env.
func TestWriteEnvFileKeepsOwnVariableRefs(t *testing.T) {
	t.Cleanup(func() { os.Unsetenv("EWR_PASS") })
	path := filepath.Join(t.TempDir(), "env.yaml")
	original := `variables:
  EWR_PASS: secretA
connections:
  MY_PG:
    type: postgres
    host: localhost
    password: ${EWR_PASS}
    port: 5432
`
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ef := LoadEnvFile(path)
	if got, _ := ef.Connections["MY_PG"]["password"].(string); got != "secretA" {
		t.Fatalf("load should expand password, got %q", got)
	}

	// another file load changes the process env
	if _, err := loadEnvFile("env:\n  EWR_PASS: other\n", ""); err != nil {
		t.Fatal(err)
	}

	ef.Connections["MY_PG"]["port"] = "5433"
	if err := ef.WriteEnvFile(); err != nil {
		t.Fatalf("WriteEnvFile: %v", err)
	}

	got, _ := os.ReadFile(path)
	out := string(got)
	if !strings.Contains(out, "password: ${EWR_PASS}") {
		t.Errorf("expected on-disk ${EWR_PASS} ref\n--- got ---\n%s", out)
	}
	connBlock := strings.SplitN(out[strings.Index(out, "connections:"):], "\nenv:", 2)[0]
	if strings.Contains(connBlock, "secretA") {
		t.Errorf("merge wrote expanded secret\n--- got ---\n%s", out)
	}
}

// TestEnvVarSource checks that each of the three sources is named correctly.
func TestEnvVarSource(t *testing.T) {
	// a real process env var
	t.Setenv("SOURCE_TEST_PROCESS", "from-shell")
	src, _ := EnvVarSource("SOURCE_TEST_PROCESS")
	assert.Equal(t, "process", src)

	// a key that is not set at all
	src, path := EnvVarSource("SOURCE_TEST_MISSING")
	assert.Equal(t, "", src)
	assert.Equal(t, "", path)

	// a key from the env block of env.yaml
	t.Setenv("SOURCE_TEST_FILE", "")
	os.Unsetenv("SOURCE_TEST_FILE")
	_, err := loadEnvFile("env:\n  SOURCE_TEST_FILE: from-file\n", "")
	require.NoError(t, err)
	t.Cleanup(func() {
		os.Unsetenv("SOURCE_TEST_FILE")
		loadedEnvVars.mu.Lock()
		delete(loadedEnvVars.set, "SOURCE_TEST_FILE")
		loadedEnvVars.mu.Unlock()
	})
	src, path = EnvVarSource("SOURCE_TEST_FILE")
	assert.Equal(t, "env.yaml", src)
	assert.Equal(t, HomeDirEnvFile, path)

	// a key from .env.sling
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".env.sling"), []byte("SOURCE_TEST_DOTENV=from-dotenv\n"), 0o644))
	t.Cleanup(func() { os.Unsetenv("SOURCE_TEST_DOTENV"); dotEnvMap.Remove("SOURCE_TEST_DOTENV") })
	LoadDotEnvSlingFrom(dir)
	src, path = EnvVarSource("SOURCE_TEST_DOTENV")
	assert.Equal(t, ".env.sling", src)
	assert.Contains(t, path, ".env.sling")
}

func TestChildEnv(t *testing.T) {
	restore := SetFrozenPythonSettingsForTest(`{"version":"3.12"}`)
	defer restore()

	t.Setenv("SLING_PYTHON_SETTINGS", `{"version":"3.9"}`)
	t.Setenv("ENV_YAML", "{}")
	t.Setenv("MY_VAR", "v")

	childEnv := ChildEnv(nil)
	assert.Equal(t, "v", childEnv["MY_VAR"])
	assert.Equal(t, "{}", childEnv["ENV_YAML"])
	assert.Equal(t, `{"version":"3.12"}`, childEnv["SLING_PYTHON_SETTINGS"])

	childEnv = ChildEnv(map[string]string{"SLING_CLI_TOKEN": "c", "A": "1", "MY_VAR": "over", "SLING_PYTHON_SETTINGS": "{}"})
	assert.Equal(t, "c", childEnv["SLING_CLI_TOKEN"])
	assert.Equal(t, "1", childEnv["A"])
	assert.Equal(t, "over", childEnv["MY_VAR"])
	assert.Equal(t, `{"version":"3.12"}`, childEnv["SLING_PYTHON_SETTINGS"])

	SetFrozenPythonSettingsForTest("")
	assert.NotContains(t, ChildEnv(nil), "SLING_PYTHON_SETTINGS")
}

func TestResolveSecretEnvHostIsolated(t *testing.T) {
	SetHostIsolated(true, "test")
	t.Cleanup(func() { SetHostIsolated(false, "") })

	secretFile := filepath.Join(t.TempDir(), "secret.txt")
	require.NoError(t, os.WriteFile(secretFile, []byte("top-secret"), 0600))

	got, err := ResolveSecretEnv(context.Background(), map[string]any{"K": "ref+file://" + secretFile})
	require.NoError(t, err)
	assert.Equal(t, "ref+file://"+secretFile, got["K"])

	got = ExpandConfigEnv(map[string]any{"H": "${HOME}"})
	assert.Equal(t, "${HOME}", got["H"])
	assert.True(t, secrets.CurrentPolicy().DenyAll)

	SetHostIsolated(false, "")
	assert.False(t, secrets.CurrentPolicy().DenyAll)
	t.Setenv("ZZ_EXPAND_TEST", "val")
	got = ExpandConfigEnv(map[string]any{"H": "${ZZ_EXPAND_TEST}"})
	assert.Equal(t, "val", got["H"])
}

func TestLoadSlingEnvFileBodyHostIsolated(t *testing.T) {
	SetHostIsolated(true, "test")
	t.Cleanup(func() {
		SetHostIsolated(false, "")
		os.Unsetenv("ZZ_TEST_ISOLATED")
	})

	ef, err := LoadSlingEnvFileBody("env:\n  ZZ_TEST_ISOLATED: x\n  Q: ${HOME}\n")
	require.NoError(t, err)
	_, set := os.LookupEnv("ZZ_TEST_ISOLATED")
	assert.False(t, set)
	assert.Equal(t, "${HOME}", ef.Env["Q"])
	assert.Equal(t, "x", ef.Env["ZZ_TEST_ISOLATED"])
}
