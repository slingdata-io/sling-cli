package sling

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/connection"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/slingdata-io/sling-cli/core/secrets"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplicationConfig(t *testing.T) {
	yaml := `
source: BIGQUERY
target: AWS_S3
defaults:
	object: s3://{target_bucket}/{source_name}/{stream_schema}/{stream_table}/{run_timestamp}.csv
	mode: full-refresh
  source_options:
    flatten: true
streams:
	public.*:
	`
	yaml = strings.ReplaceAll(yaml, "\t", "  ")
	replication, err := UnmarshalReplication(yaml)
	assert.NoError(t, err)
	if assert.NotEmpty(t, replication.Defaults.SourceOptions) {
		assert.True(t, cast.ToBool(replication.Defaults.SourceOptions.Flatten))
		g.PP(replication.Defaults.SourceOptions)
	}

	err = replication.ProcessWildcards()
	assert.NoError(t, err)

	g.PP(replication)
}

func TestReplicationWildcards(t *testing.T) {

	type test struct {
		name     string
		connName string
		patterns []string
		expected []string
	}

	tests := []test{
		{
			connName: "sftp",
			patterns: []string{
				"/_/analytics/sling/*.yaml",
			},
			expected: []string{
				"/_/analytics/sling/clickhouse-duckdb.yaml",
				"/_/analytics/sling/clickhouse-hydra.yaml",
				"/_/analytics/sling/clickhouse-motherduck.yaml",
			},
		},
		{
			connName: "sftp",
			patterns: []string{
				"/_/analytics/sling/clickhouse-?????.yaml",
			},
			expected: []string{
				"/_/analytics/sling/clickhouse-hydra.yaml",
			},
		},
		{
			connName: "aws_s3",
			patterns: []string{
				"sling_test/*",
			},
			expected: []string{
				"sling_test/csv/",
				"sling_test/files/",
				"sling_test/lineitem_iceberg/",
				"sling_test/delta/",
			},
		},
		{
			connName: "aws_s3",
			patterns: []string{
				"sling_test/**",
			},
			expected: []string{
				"sling_test/csv/part.01.0001.csv",
				"sling_test/csv/part.01.0002.csv",
				"sling_test/csv/part.01.0003.csv",
				"sling_test/csv/part.01.0004.csv",
				"sling_test/csv/part.01.0005.csv",
				"sling_test/csv/part.01.0006.csv",
				"sling_test/csv/part.01.0007.csv",
				"sling_test/csv/part.01.0008.csv",
				"sling_test/csv/part.01.0009.csv",
				"sling_test/csv/part.01.0010.csv",
				"sling_test/csv/part.01.0011.csv",
				"sling_test/delta/_delta_log/",
				"sling_test/delta/_delta_log/00000000000000000000.json",
				"sling_test/delta/",
				"sling_test/delta/country=Argentina/",
				"sling_test/delta/country=Argentina/part-00000-8d0390a3-f797-4265-b9c2-da1c941680a3.c000.snappy.parquet",
				"sling_test/delta/country=China/",
				"sling_test/delta/country=China/part-00000-88fba1af-b28d-4303-9c85-9a97be631d40.c000.snappy.parquet",
				"sling_test/delta/country=Germany/",
				"sling_test/delta/country=Germany/part-00000-030076e1-5ec9-47c2-830a-1569f823b6ee.c000.snappy.parquet",
				"sling_test/files/test1k_s3.csv",
				"sling_test/files/test1k_s3.json",
				"sling_test/files/test1k_s3.parquet",
				"sling_test/lineitem_iceberg/",
				"sling_test/lineitem_iceberg/data/",
				"sling_test/lineitem_iceberg/data/00000-411-0792dcfe-4e25-4ca3-8ada-175286069a47-00001.parquet",
				"sling_test/lineitem_iceberg/data/00041-414-f3c73457-bbd6-4b92-9c15-17b241171b16-00001.parquet",
				"sling_test/lineitem_iceberg/metadata/",
				"sling_test/lineitem_iceberg/metadata/10eaca8a-1e1c-421e-ad6d-b232e5ee23d3-m0.avro",
				"sling_test/lineitem_iceberg/metadata/10eaca8a-1e1c-421e-ad6d-b232e5ee23d3-m1.avro",
				"sling_test/lineitem_iceberg/metadata/cf3d0be5-cf70-453d-ad8f-48fdc412e608-m0.avro",
				"sling_test/lineitem_iceberg/metadata/snap-3776207205136740581-1-cf3d0be5-cf70-453d-ad8f-48fdc412e608.avro",
				"sling_test/lineitem_iceberg/metadata/snap-7635660646343998149-1-10eaca8a-1e1c-421e-ad6d-b232e5ee23d3.avro",
				"sling_test/lineitem_iceberg/metadata/v1.metadata.json",
				"sling_test/lineitem_iceberg/metadata/v2.metadata.json",
				"sling_test/lineitem_iceberg/metadata/version-hint.text",
				"sling_test/lineitem_iceberg/README.md",
			},
		},
		{
			connName: "postgres",
			patterns: []string{
				"public.test1k_bigquery*",
			},
			expected: []string{
				"\"public\".\"test1k_bigquery_pg\"",
				"\"public\".\"test1k_bigquery_pg_vw\"",
				"\"public\".\"test1k_bigquery_pg_orig\"",
			},
		},
	}

	// Set all the connections
	conns := connection.GetLocalConns()
	connsMap := map[string]connection.Connection{}
	for _, test := range tests {
		if _, ok := connsMap[test.connName]; !ok {
			connsMap[test.connName] = conns.Get(test.connName).Connection
		}
	}

	for _, test := range tests {
		test.name = g.F("%s|%s", test.connName, test.patterns)

		t.Run(g.F("%s", test.name), func(t *testing.T) {

			// Set up the ReplicationConfig
			config := ReplicationConfig{
				Source:  test.connName,
				Target:  test.connName,
				Streams: map[string]*ReplicationStreamConfig{},
			}

			// Add streams to config
			for _, streamName := range test.patterns {
				config.Streams[streamName] = &ReplicationStreamConfig{}
			}

			// properly generate the config
			config, err := UnmarshalReplication(g.Marshal(config))
			if !assert.NoError(t, err) {
				return
			}

			conn := connsMap[test.connName]
			wildcards := Wildcards{}
			if conn.Type.IsFile() {
				wildcards, err = config.ProcessWildcardsFile(conn, test.patterns)
				assert.NoError(t, err)
			} else if conn.Type.IsDb() {
				wildcards, err = config.ProcessWildcardsDatabase(conn, test.patterns)
				assert.NoError(t, err)
			} else {
				assert.Fail(t, "Connection type not supported")
			}

			streams := []string{}
			for _, wildcard := range wildcards {
				streams = append(streams, wildcard.StreamNames...)
			}

			// assert that the streams are correct
			assert.Equal(t, len(test.expected), len(streams))
			for _, streamName := range streams {
				assert.Contains(t, test.expected, streamName)
			}
		})

	}
}

// assertMatchesPattern validates that a value matches a regex pattern
func assertMatchesPattern(t *testing.T, pattern, value, message string) bool {
	matched, err := regexp.MatchString(pattern, value)
	if err != nil {
		t.Errorf("Invalid regex pattern %s: %v", pattern, err)
		return false
	}
	if !matched {
		t.Errorf("%s: expected pattern %s, got %s", message, pattern, value)
		return false
	}
	return true
}

func TestReplicationCompile(t *testing.T) {
	type expectedTask struct {
		StreamName    string
		StreamSQL     string // Source.Query if SQL specified
		ObjectName    string // Target.Object after variable expansion
		ObjectPattern string // Regex pattern for dynamic values (timestamps, etc.)
	}

	type testCase struct {
		Name          string
		YamlBody      string
		ExpectedTasks []expectedTask
		ShouldError   bool // True if compilation should fail
	}

	tests := []testCase{
		// Test 1: Simple stream variable expansion
		{
			Name: "simple_stream_table_variable",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: public.{stream_table}_copy
streams:
  public.users:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.users",
					ObjectName: `"public"."users_copy"`,
				},
			},
		},

		// Test 2: Schema and table variables
		{
			Name: "stream_schema_and_table",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: backup.{stream_schema}_{stream_table}
streams:
  public.customers:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.customers",
					ObjectName: `"backup"."public_customers"`,
				},
			},
		},

		// Test 3: Case transformation - uppercase
		{
			Name: "case_transformation_upper",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{stream_schema_upper}.{stream_table_upper}"
streams:
  public.orders:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.orders",
					ObjectName: `"PUBLIC"."ORDERS"`,
				},
			},
		},

		// Test 4: Case transformation - lowercase
		{
			Name: "case_transformation_lower",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{stream_schema_lower}.{stream_table_lower}"
streams:
  PUBLIC.PRODUCTS:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "PUBLIC.PRODUCTS",
					ObjectName: `"public"."products"`,
				},
			},
		},

		// Test 5: Multiple streams
		{
			Name: "multiple_streams",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: backup.{stream_table}
streams:
  public.users:
  public.orders:
  public.products:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.users",
					ObjectName: `"backup"."users"`,
				},
				{
					StreamName: "public.orders",
					ObjectName: `"backup"."orders"`,
				},
				{
					StreamName: "public.products",
					ObjectName: `"backup"."products"`,
				},
			},
		},

		// Test 6: SQL query with sql field
		{
			Name: "sql_query",
			YamlBody: `
source: postgres
target: postgres
streams:
  analytics_summary:
    sql: SELECT * FROM public.analytics WHERE year = 2024
    object: public.analytics_2024
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "analytics_summary",
					StreamSQL:  "SELECT * FROM public.analytics WHERE year = 2024",
					ObjectName: `"public"."analytics_2024"`,
				},
			},
		},

		// Test 7: Select columns
		{
			Name: "select_columns",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: public.{stream_table}_subset
streams:
  public.users:
    select: [id, email, created_at]
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.users",
					ObjectName: `"public"."users_subset"`,
				},
			},
		},

		// Test 8: Where clause
		{
			Name: "where_clause",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: public.{stream_table}_filtered
streams:
  public.logs:
    where: "created_at > '2024-01-01'"
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.logs",
					ObjectName: `"public"."logs_filtered"`,
				},
			},
		},

		// Test 9: Nested variable format - source
		{
			Name: "nested_source_variable",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{source.name}_{stream_table}"
streams:
  public.events:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.events",
					ObjectName: `"public"."postgres_events"`,
				},
			},
		},

		// Test 10: Nested variable format - target
		{
			Name: "nested_target_variable",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{target.name}_{ upper(stream_table) }"
streams:
  public.metrics:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.metrics",
					ObjectName: `"public"."postgres_METRICS"`,
				},
			},
		},

		// Test 11: Source and target type variables
		{
			Name: "source_target_type_variables",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{source.type}_{target.type}_{stream_table}"
streams:
  public.data:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.data",
					ObjectName: `"public"."postgres_postgres_data"`,
				},
			},
		},

		// Test 12: Timestamp variables with pattern (simple filename)
		{
			Name: "timestamp_variables",
			YamlBody: `
source: postgres
target: local
defaults:
  mode: full-refresh
  object: "file://./exports/daily_report_{timestamp.YYYY}_{timestamp.MM}_{timestamp.DD}.csv"
streams:
  public.daily_report:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName:    "public.daily_report",
					ObjectPattern: `^file://\./exports/daily_report_\d{4}_\d{2}_\d{2}\.csv$`,
				},
			},
		},

		// Test 13: Timestamp file_name format
		{
			Name: "timestamp_file_name_format",
			YamlBody: `
source: postgres
target: local
defaults:
  mode: full-refresh
  object: "file://./backups/backup_{timestamp.file_name}.csv"
streams:
  public.backup:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName:    "public.backup",
					ObjectPattern: `^file://\./backups/backup_\d{4}_\d{2}_\d{2}_\d{6}\.csv$`,
				},
			},
		},

		// Test 14: Mixed variables in single pattern
		{
			Name: "mixed_variables_pattern",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "public.{source.type}_{stream_table}"
streams:
  public.mixed_test:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.mixed_test",
					ObjectName: `"public"."postgres_mixed_test"`,
				},
			},
		},

		// Test 15: Complex pattern with multiple variables
		{
			Name: "complex_pattern_multiple_vars",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{stream_schema}_{stream_table}_{source.type}"
streams:
  public.complex:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.complex",
					ObjectName: `"public"."public_complex_postgres"`,
				},
			},
		},

		// Test 16: Stream-specific object override
		{
			Name: "stream_specific_object",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: default.{stream_table}
streams:
  public.users:
    object: custom.users_table
  public.orders:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.users",
					ObjectName: `"custom"."users_table"`,
				},
				{
					StreamName: "public.orders",
					ObjectName: `"default"."orders"`,
				},
			},
		},

		// Test 17: Mixed case stream variables
		{
			Name: "mixed_case_variables",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: "{stream_schema_upper}_{stream_table_lower}"
streams:
  Public.MixedCase:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "Public.MixedCase",
					ObjectName: `"public"."PUBLIC_mixedcase"`,
				},
			},
		},

		// Test 18: Multiple streams with different schemas
		{
			Name: "multiple_schemas",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: backup.{stream_schema}_{stream_table}
streams:
  public.table1:
  analytics.table2:
  reporting.table3:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.table1",
					ObjectName: `"backup"."public_table1"`,
				},
				{
					StreamName: "analytics.table2",
					ObjectName: `"backup"."analytics_table2"`,
				},
				{
					StreamName: "reporting.table3",
					ObjectName: `"backup"."reporting_table3"`,
				},
			},
		},

		// Test 19: Stream with SQL and variables. no_exist should be kept intact
		{
			Name: "sql_with_variables",
			YamlBody: `
source: postgres
target: postgres
streams:
  filtered_users:
    sql: SELECT id, name, '{env.DATE}' as date FROM public.users WHERE date = '{DATE}' -- {no_exist}
    object: public.{stream_name}_active
env:
	DATE: '2025-11-01'
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "filtered_users",
					StreamSQL:  "SELECT id, name, '2025-11-01' as date FROM public.users WHERE date = '2025-11-01' -- {no_exist}",
					ObjectName: `"public"."filtered_users_active"`,
				},
			},
		},

		// Test 20: Object variables in target
		{
			Name: "object_variables",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: staging.{stream_table}
streams:
  public.staging_test:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName: "public.staging_test",
					ObjectName: `"staging"."staging_test"`,
				},
			},
		},

		// Test 21: Combination of timestamp and source type
		{
			Name: "timestamp_and_source_type",
			YamlBody: `
source: postgres
target: local
defaults:
  mode: full-refresh
  object: "file://./archives/{source.type}_data_{timestamp.YYYY}{MM}.csv"
streams:
  public.monthly_data:
`,
			ExpectedTasks: []expectedTask{
				{
					StreamName:    "public.monthly_data",
					ObjectPattern: `^file://\./archives/postgres_data_\d{4}\d{2}\.csv$`,
				},
			},
		},

		// NEGATIVE TEST CASES

		// Test 22: Missing source connection
		{
			Name: "error_missing_source",
			YamlBody: `
target: postgres
defaults:
  mode: full-refresh
  object: public.test
streams:
  test_stream:
`,
			ShouldError: true,
		},

		// Test 23: Missing target connection
		{
			Name: "error_missing_target",
			YamlBody: `
source: postgres
defaults:
  mode: full-refresh
  object: public.test
streams:
  test_stream:
`,
			ShouldError: true,
		},

		// Test 24: Missing stream object
		{
			Name: "error_missing_object",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
streams:
  public.users:
`,
			ShouldError: true,
		},

		// Test 25: Invalid YAML syntax
		{
			Name: "error_invalid_yaml",
			YamlBody: `
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: test
streams:
  public.users
    bad syntax here
`,
			ShouldError: true,
		},

		// Test 26: Non-existent connection
		{
			Name: "error_nonexistent_connection",
			YamlBody: `
source: nonexistent_connection_xyz
target: postgres
defaults:
  mode: full-refresh
  object: public.test
streams:
  test_stream:
`,
			ShouldError: true,
		},
	}

	// Normalize YAML indentation for all tests
	for i := range tests {
		tests[i].YamlBody = strings.ReplaceAll(tests[i].YamlBody, "\t", "  ")
	}

	for _, tt := range tests {
		t.Run(tt.Name, func(t *testing.T) {
			// Unmarshal YAML
			replication, err := UnmarshalReplication(tt.YamlBody)
			if tt.ShouldError {
				// For error cases, we expect either unmarshal or compile to fail
				if err != nil {
					return // Test passed - unmarshal failed as expected
				}
			} else {
				if !assert.NoError(t, err, "Failed to unmarshal") {
					return
				}
			}

			// Compile replication
			err = replication.Compile(nil)
			if tt.ShouldError {
				// Expect compilation to fail
				assert.Error(t, err, "Expected compilation to fail")
				return
			}
			g.LogError(err)
			if !assert.NoError(t, err, "Failed to compile") {
				return
			}

			// Validate task count
			if !assert.Equal(t, len(tt.ExpectedTasks), len(replication.Tasks),
				"Task count mismatch") {
				g.Warn("Expected %d tasks, got %d", len(tt.ExpectedTasks), len(replication.Tasks))
				for i, task := range replication.Tasks {
					g.Warn("Task[%d]: StreamName=%s, Object=%s", i, task.StreamName, task.Target.Object)
				}
				return
			}

			// Validate each task
			for i, expected := range tt.ExpectedTasks {
				task := replication.Tasks[i]

				assert.Equal(t, expected.StreamName, task.StreamName,
					"Task[%d] StreamName mismatch", i)

				if expected.StreamSQL != "" {
					assert.Equal(t, expected.StreamSQL, task.Source.Query,
						"Task[%d] SQL mismatch", i)
				}

				// Validate object name - exact match or pattern
				if expected.ObjectPattern != "" {
					assertMatchesPattern(t, expected.ObjectPattern, task.Target.Object,
						g.F("Task[%d] Object pattern mismatch", i))
				} else if expected.ObjectName != "" {
					assert.Equal(t, expected.ObjectName, task.Target.Object,
						"Task[%d] Object mismatch", i)
				}
			}
		})
	}
}

func TestExpandSelectColumns(t *testing.T) {
	cols := []string{"full_name", "id", "html_url"}

	tests := []struct {
		name       string
		selectList []string
		columns    []string
		want       []string
		wantErr    bool
	}{
		{
			name:       "no token passes through unchanged",
			selectList: []string{"id", "name"},
			columns:    cols,
			want:       []string{"id", "name"},
		},
		{
			name:       "empty select passes through",
			selectList: nil,
			columns:    cols,
			want:       nil,
		},
		{
			name:       "token alone expands to columns in declared order",
			selectList: []string{"@columns"},
			columns:    cols,
			want:       []string{"full_name", "id", "html_url"},
		},
		{
			name:       "token then wildcard pins columns first",
			selectList: []string{"@columns", "*"},
			columns:    cols,
			want:       []string{"full_name", "id", "html_url", "*"},
		},
		{
			name:       "expansion dedupes a name listed again after the token",
			selectList: []string{"@columns", "id", "extra"},
			columns:    cols,
			want:       []string{"full_name", "id", "html_url", "extra"},
		},
		{
			name:       "token not first is an error",
			selectList: []string{"id", "@columns"},
			columns:    cols,
			wantErr:    true,
		},
		{
			name:       "token with no columns is an error",
			selectList: []string{"@columns"},
			columns:    nil,
			wantErr:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := expandSelectColumns(tt.selectList, tt.columns)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			if !assert.NoError(t, err) {
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestReplicationHookModifiers(t *testing.T) {
	cfg, err := LoadReplicationConfig(`
source: local
target: local
defaults:
  hooks:
    pre: [d_pre]
    post: [d_post]
    post_merge: [d_post_merge]
streams:
  none: {}
  replace:
    hooks:
      post: [s_post]
  modifiers:
    hooks:
      +pre: [s_pre_pre]
      pre+: [s_pre_app]
      +post: [s_post_pre]
      post+: [s_post_app]
      +pre_merge: [s_pre_merge_pre]
      post_merge+: [s_post_merge_app]
  wrap:
    hooks:
      +post: [s_post_pre]
      post: [s_post]
      post+: [s_post_app]
`)
	if !assert.NoError(t, err) {
		return
	}

	resolve := func(name string) HookMap {
		stream := g.PtrVal(cfg.Streams[name])
		SetStreamDefaults(name, &stream, cfg)
		return stream.Hooks
	}

	expected := map[string]HookMap{
		"none": {
			Pre:       []any{"d_pre"},
			Post:      []any{"d_post"},
			PostMerge: []any{"d_post_merge"},
		},
		"replace": {
			Pre:       []any{"d_pre"},
			Post:      []any{"s_post"},
			PostMerge: []any{"d_post_merge"},
		},
		"modifiers": {
			Pre:       []any{"s_pre_pre", "d_pre", "s_pre_app"},
			Post:      []any{"s_post_pre", "d_post", "s_post_app"},
			PreMerge:  []any{"s_pre_merge_pre"},
			PostMerge: []any{"d_post_merge", "s_post_merge_app"},
		},
		"wrap": {
			Pre:       []any{"d_pre"},
			Post:      []any{"s_post_pre", "s_post", "s_post_app"},
			PostMerge: []any{"d_post_merge"},
		},
	}

	for name, want := range expected {
		got := resolve(name)
		assert.Equal(t, want, got, name)

		// a second resolve (e.g. chunked streams) must not apply the modifiers again
		again := got.WithDefaults(cfg.Defaults.Hooks)
		assert.Equal(t, want, again, name+" (again)")
	}
}

func TestReplicationLegacySQLHooks(t *testing.T) {
	sqlFile := filepath.Join(t.TempDir(), "pre.sql")
	assert.NoError(t, os.WriteFile(sqlFile, []byte("select 'from_file'"), 0644))

	rd, err := LoadReplicationConfig(g.F(`
source: postgres
target: postgres
defaults:
  mode: full-refresh
  object: public.{stream_table}_copy
  hooks:
    pre: [{type: log, message: d_pre}]
    post_merge: [{type: log, message: d_post_merge}]
streams:
  public.users:
    target_options:
      pre_sql: "select '{object_name}'"
      post_sql: "select '{\"a\":1}'"
  public.orders: {}
  public.items:
    target_options:
      pre_sql: "file://%s"
      post_sql: "  "
`, sqlFile))
	if !assert.NoError(t, err) {
		return
	}
	if !assert.NoError(t, rd.Compile(nil)) {
		return
	}

	tasks := map[string]*Config{}
	for _, task := range rd.Tasks {
		tasks[task.StreamName] = task
	}
	queries := func(hooks []any) (out []string) {
		for _, hook := range hooks {
			m, _ := hook.(map[string]any)
			if m["legacy_sql"] != nil {
				assert.Equal(t, "query", m["type"])
				assert.Equal(t, "postgres", m["connection"])
				assert.Equal(t, "error", m["on_failure"])
				out = append(out, "legacy:"+cast.ToString(m["query"]))
			} else {
				out = append(out, cast.ToString(m["message"]))
			}
		}
		return out
	}

	users := tasks["public.users"]
	if assert.NotNil(t, users) {
		assert.Equal(t, []string{"d_pre", `legacy:select '"public"."users_copy"'`}, queries(users.ReplicationStream.Hooks.Pre))
		assert.Equal(t, []string{"d_post_merge"}, queries(users.ReplicationStream.Hooks.PostMerge))
		assert.Equal(t, []string{`legacy:select '{"a":1}'`}, queries(users.ReplicationStream.Hooks.Post))
		assert.Nil(t, users.Target.Options.PreSQL)
		assert.Nil(t, users.Target.Options.PostSQL)

		// a second prepare must not inject again
		assert.NoError(t, users.Prepare())
		assert.Len(t, users.ReplicationStream.Hooks.Pre, 2)
		assert.Len(t, users.ReplicationStream.Hooks.PostMerge, 1)
		assert.Len(t, users.ReplicationStream.Hooks.Post, 1)
		assert.Empty(t, users.ReplicationStream.Hooks.PreMerge)
	}

	if orders := tasks["public.orders"]; assert.NotNil(t, orders) {
		assert.Equal(t, []string{"d_pre"}, queries(orders.ReplicationStream.Hooks.Pre))
		assert.Equal(t, []string{"d_post_merge"}, queries(orders.ReplicationStream.Hooks.PostMerge))
	}

	if items := tasks["public.items"]; assert.NotNil(t, items) {
		assert.Equal(t, []string{"d_pre", "legacy:select 'from_file'"}, queries(items.ReplicationStream.Hooks.Pre))
		assert.Equal(t, []string{"d_post_merge"}, queries(items.ReplicationStream.Hooks.PostMerge))
	}

	// shared stream config and defaults do not change
	assert.Len(t, rd.Defaults.Hooks.Pre, 1)
	assert.Len(t, rd.Defaults.Hooks.PostMerge, 1)
	assert.NotNil(t, rd.Streams["public.users"].TargetOptions.PreSQL)
}

func TestMatchStreamsChunkParts(t *testing.T) {
	rd := ReplicationConfig{Streams: map[string]*ReplicationStreamConfig{
		"t_surat (part-001)": {},
		"t_surat (part-002)": {},
		"t_other":            {},
	}}

	// base name selects all parts
	assert.Len(t, rd.MatchStreams("t_surat"), 2)

	// a pinned part selects only that part
	assert.Len(t, rd.MatchStreams("t_surat (part-002)"), 1)

	// a pinned part still matches the unchunked stream
	assert.Len(t, rd.MatchStreams("t_other (part-001)"), 1)

	assert.Len(t, rd.MatchStreams("t_sura"), 0)
}

func TestChunkBaseName(t *testing.T) {
	base, isPart := ChunkBaseName("t_surat (part-002)")
	assert.Equal(t, "t_surat", base)
	assert.True(t, isPart)

	base, isPart = ChunkBaseName("t_surat")
	assert.Equal(t, "t_surat", base)
	assert.False(t, isPart)
}

func TestReplicationCheckConnections(t *testing.T) {
	t.Setenv("CHECK_CONN_PG", "postgres://u:p@localhost:5432/db")
	connection.GetLocalConns(true) // reload the cache with the env var

	// both names in one error
	rd := ReplicationConfig{Source: "MISSING_SRC_X1", Target: "missing_tgt_x2"}
	err := rd.checkConnections()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "could not find connection(s): MISSING_SRC_X1, missing_tgt_x2")
	}

	// defined, local and URL names pass
	rd = ReplicationConfig{Source: "check_conn_pg", Target: "LOCAL"}
	assert.NoError(t, rd.checkConnections())
	rd = ReplicationConfig{Source: "file://", Target: "postgres://u:p@localhost:5432/db"}
	assert.NoError(t, rd.checkConnections())

	// one missing name
	rd = ReplicationConfig{Source: "CHECK_CONN_PG", Target: "MISSING_TGT_X3"}
	err = rd.checkConnections()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "could not find connection(s): MISSING_TGT_X3.")
	}

	// a connection that failed to load says why
	t.Setenv("ENV_YAML", `
connections:
  CLE_BAD2:
    type: sqlserver
    host: ${CLE_UNSET_HOST2}
    user: ${CLE_UNSET_USER2}
    password: ${CLE_UNSET_PASS2}
`)
	connection.GetLocalConns(true)
	rd = ReplicationConfig{Source: "CLE_BAD2", Target: "LOCAL"}
	err = rd.checkConnections()
	if assert.Error(t, err) {
		assert.Equal(t, "could not find connection(s): CLE_BAD2 (could not load: could not parse provided credentials / url for CLE_BAD2). Add them to the environment", g.ErrMsgSimple(err))
	}
}

// RuntimeState must not race with Env and Store writes (SLING-153).
// Run with -race.
func TestRuntimeStateConcurrentAccess(t *testing.T) {
	replication, err := LoadReplicationConfig(`
source: local
target: local
defaults:
  mode: full-refresh
streams:
  file:///tmp/sling_race_a.csv:
    object: file:///tmp/sling_race_a_out.csv
  file:///tmp/sling_race_b.csv:
    object: file:///tmp/sling_race_b_out.csv
`)
	if !assert.NoError(t, err) || !assert.NoError(t, replication.Compile(nil)) {
		return
	}
	task := replication.Tasks[1]
	state, err := replication.RuntimeState()
	if !assert.NoError(t, err) {
		return
	}

	// writers, as in runTask, hooks and the API store merge
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			task.SetEnv(g.F("KEY_%d", i%10), cast.ToString(i))
			state.SetStoreData(g.F("key_%d", i%10), i, false)
			state.MergeStore(map[string]any{"merged": i})
		}
	}()

	// readers, as in the StateSet ticker
	for i := 0; i < 200; i++ {
		_, err = replication.RuntimeState()
		assert.NoError(t, err)
		_, err = task.GetFormatMap()
		assert.NoError(t, err)
		state.GetStore()
		state.Marshall()
	}
	<-done

	state, _ = replication.RuntimeState()
	assert.Equal(t, "1999", state.Env["KEY_9"])
	assert.Equal(t, 1999, state.GetStore()["merged"])
}

// Threaded streams call StateSet at the same time on one replication state.
// Run with -race.
func TestStateSetConcurrentTasks(t *testing.T) {
	t.Setenv("SLING_CLI_ARGS_MAP", `{"streams":["a"]}`)
	replication, err := LoadReplicationConfig(`
source: local
target: local
defaults:
  mode: full-refresh
streams:
  file:///tmp/sling_race_c.csv:
    object: file:///tmp/sling_race_c_out.csv
  file:///tmp/sling_race_d.csv:
    object: file:///tmp/sling_race_d_out.csv
`)
	if !assert.NoError(t, err) || !assert.NoError(t, replication.Compile(nil)) {
		return
	}

	var wg sync.WaitGroup
	for _, task := range replication.Tasks {
		te := &TaskExecution{Config: task, Replication: &replication, Context: g.NewContext(context.Background()), Status: ExecStatusRunning}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				te.StateSet()
			}
		}()
	}
	wg.Wait()

	state, _ := replication.RuntimeState()
	assert.Len(t, state.Runs, 2)
	assert.Equal(t, 2, state.Execution.Status.Count)
}

// The ticker calls StateSet while the task goroutine sets status, error and
// end time. Run with -race.
func TestStateSetConcurrentStatusWrites(t *testing.T) {
	replication, err := LoadReplicationConfig(`
source: local
target: local
defaults:
  mode: full-refresh
streams:
  file:///tmp/sling_race_e.csv:
    object: file:///tmp/sling_race_e_out.csv
`)
	if !assert.NoError(t, err) || !assert.NoError(t, replication.Compile(nil)) {
		return
	}

	te := &TaskExecution{
		Config:      replication.Tasks[0],
		Replication: &replication,
		Context:     g.NewContext(context.Background()),
		Status:      ExecStatusRunning,
		StartTime:   g.Ptr(time.Now()),
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 300 {
			te.StateSet()
		}
	}()
	go func() {
		defer wg.Done()
		for range 300 {
			te.setStatus(ExecStatusRunning)
			te.setErr(g.Error("boom"))
			te.setEndTime(time.Now())
		}
	}()
	wg.Wait()

	te.setStatus(ExecStatusSuccess)
	te.StateSet()

	state, _ := replication.RuntimeState()
	if assert.Len(t, state.Runs, 1) {
		for _, run := range state.Runs {
			assert.Equal(t, ExecStatusSuccess, run.Status)
		}
	}
}

func TestRuntimeStateKeepsTaskFields(t *testing.T) {
	homeDir, isThreadChild := env.HomeDir, env.IsThreadChild
	t.Cleanup(func() { env.HomeDir, env.IsThreadChild = homeDir, isThreadChild })
	env.HomeDir = t.TempDir()

	const hookRunID = "__sling_replication_hook_start__"
	content := func(ids ...string) string {
		cfg := `
source: local
target: local
env:
  KEY: file
hooks:
  start:
    - type: check
      check: source.type == "file" && target.type == "file"
defaults:
  mode: full-refresh
streams:
`
		for i, id := range ids {
			cfg += g.F("  file:///tmp/sling_fields_%d.csv:\n    id: %s\n    object: file:///tmp/sling_fields_out_%d.csv\n", i, id, i)
		}
		return cfg
	}
	override := func() *Config {
		return &Config{Source: Source{Options: &SourceOptions{}}, Env: map[string]string{"KEY": "override"}}
	}
	compile := func(t *testing.T, ids ...string) *ReplicationConfig {
		rd, err := LoadReplicationConfig(content(ids...))
		require.NoError(t, err)
		require.NoError(t, rd.Compile(override()))
		return &rd
	}
	// loadTasks compiles the first stream from the payload of compiled tasks
	loadTasks := func(t *testing.T) *ReplicationConfig {
		t.Setenv("SLING_REPLICATION_TASKS", g.Marshal(compile(t, "a", "b", "c").Tasks))
		rd, err := LoadReplicationConfig(content("a", "b", "c"))
		require.NoError(t, err)
		require.NoError(t, rd.Compile(nil, rd.Tasks[0].StreamName))
		return &rd
	}

	cases := []struct {
		name string
		make func(t *testing.T) *ReplicationConfig
		runs []string
	}{
		{"second call", func(t *testing.T) *ReplicationConfig {
			return compile(t, "a", "b", "c")
		}, []string{"a", "b", "c"}},
		{"start hook", func(t *testing.T) *ReplicationConfig {
			rd := compile(t, "a", "b", "c")
			require.NoError(t, rd.ExecuteReplicationHook(HookStageStart))
			return rd
		}, []string{"a", "b", "c", hookRunID}},
		{"shared run id", func(t *testing.T) *ReplicationConfig {
			return compile(t, "a", "a", "c")
		}, []string{"a", "c"}},
		{"state replaced", func(t *testing.T) *ReplicationConfig {
			rd := compile(t, "a", "b", "c")
			rd.SetRuntimeState(NewReplicationState())
			return rd
		}, []string{"a", "b", "c"}},
		{"compiled tasks", loadTasks, []string{"a"}},
		{"thread child", func(t *testing.T) *ReplicationConfig {
			state, err := compile(t, "a", "b", "c").RuntimeState()
			require.NoError(t, err)
			stateFile := env.RuntimeFilePath("file:///tmp/sling_fields_0.csv")
			require.NoError(t, os.MkdirAll(filepath.Dir(stateFile), 0755))
			require.NoError(t, os.WriteFile(stateFile, []byte(state.Marshall()), 0644))

			env.IsThreadChild = true
			t.Cleanup(func() { env.IsThreadChild = isThreadChild })
			return loadTasks(t)
		}, []string{"a", "b", "c"}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rd := c.make(t)
			for range 2 {
				state, err := rd.RuntimeState()
				require.NoError(t, err)
				for _, conn := range []ConnState{state.Source, state.Target} {
					assert.Equal(t, dbio.TypeFileLocal, conn.Type)
					assert.Equal(t, dbio.KindFile, conn.Kind)
				}
				assert.Equal(t, "override", state.Env["KEY"])
				assert.ElementsMatch(t, c.runs, lo.Keys(state.Runs))
			}
		})
	}
}

// The cost of a status report must not grow with the number of streams.
func TestStateSetAllocs(t *testing.T) {
	setup := func(streams, tables int, fail bool) *TaskExecution {
		cfg := "source: local\ntarget: local\ndefaults:\n  mode: full-refresh\nstreams:\n"
		for i := range streams {
			cfg += g.F("  file:///tmp/sling_allocs_%d.csv:\n    object: file:///tmp/sling_allocs_out_%d.csv\n", i, i)
		}
		rd, err := LoadReplicationConfig(cfg)
		require.NoError(t, err)
		require.NoError(t, rd.Compile(nil))

		state, err := rd.RuntimeState()
		require.NoError(t, err)
		names := make([]string, tables)
		for i := range names {
			names[i] = g.F("schema.table_%d", i)
		}
		state.SetStateData("read_cdc", map[string]any{"tables": names})
		if fail {
			for id, run := range state.Runs {
				run.Status, run.Error = ExecStatusError, g.Ptr("failed "+id)
			}
		}

		return &TaskExecution{
			Config:      rd.Tasks[0],
			Replication: &rd,
			Context:     g.NewContext(context.Background()),
			Status:      ExecStatusRunning,
		}
	}
	allocs := func(te *TaskExecution) float64 {
		te.StateSet()
		return testing.AllocsPerRun(3, te.StateSet)
	}

	small, large := allocs(setup(3, 3, false)), allocs(setup(300, 5000, false))
	assert.Less(t, large, 2*small, "3 streams: %.0f, 300 streams: %.0f", small, large)

	failed := allocs(setup(300, 5000, true))
	assert.Less(t, (failed-large)/300, 10.0, "allocations for each failed run")
}

func TestStateSetExecutionError(t *testing.T) {
	rd, err := LoadReplicationConfig(`
source: local
target: local
defaults:
  mode: full-refresh
streams:
  file:///tmp/sling_error_a.csv:
    object: file:///tmp/sling_error_a_out.csv
  file:///tmp/sling_error_b.csv:
    object: file:///tmp/sling_error_b_out.csv
`)
	require.NoError(t, err)
	require.NoError(t, rd.Compile(nil))

	for i, task := range rd.Tasks {
		te := &TaskExecution{
			Config:      task,
			Replication: &rd,
			Context:     g.NewContext(context.Background()),
			Status:      ExecStatusError,
			Err:         g.Error("failure 100%% %d", i),
		}
		te.StateSet()
	}

	state, err := rd.RuntimeState()
	require.NoError(t, err)
	if assert.NotNil(t, state.Execution.Error) {
		lines := strings.Split(*state.Execution.Error, "\n\n")
		for i := range lines {
			lines[i] = strings.TrimSpace(lines[i])
		}
		assert.ElementsMatch(t, []string{"failure 100% 0", "failure 100% 1"}, lines)
	}
}

func TestStateSetRendersStore(t *testing.T) {
	rd, err := LoadReplicationConfig(`
source: local
target: postgresql://user:pass@localhost:1/db
streams:
  file:///tmp/sling_store_a.csv:
    object: public.sling_store_a
    target_options:
      table_tmp: '"public"."tmp_{store.suffix}"'
`)
	require.NoError(t, err)
	require.NoError(t, rd.Compile(nil))

	state, err := rd.RuntimeState()
	require.NoError(t, err)
	state.SetStoreData("suffix", "xyz", false)

	te := &TaskExecution{
		Config:      rd.Tasks[0],
		Replication: &rd,
		Context:     g.NewContext(context.Background()),
		Status:      ExecStatusRunning,
	}
	te.StateSet()
	assert.Equal(t, "tmp_xyz", state.Run.Object.TempTable)
}

func TestExecuteReplicationHookSetsError(t *testing.T) {
	runID := "__sling_replication_hook_end__"
	cases := []struct {
		name   string
		check  string
		status ExecStatus
	}{
		{name: "fail", check: "1 == 2", status: ExecStatusError},
		{name: "pass", check: "1 == 1", status: ExecStatusSuccess},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rd, err := LoadReplicationConfig(g.F(`
source: local
target: local
hooks:
  end:
    - type: check
      check: "%s"
streams:
  none: {}
`, c.check))
			if !assert.NoError(t, err) {
				return
			}
			rd.Context = g.NewContext(context.Background())
			if !assert.NoError(t, rd.ParseReplicationHook(HookStageEnd)) {
				return
			}

			err = rd.ExecuteReplicationHook(HookStageEnd)

			state, _ := rd.RuntimeState()
			run := state.Runs[runID]
			if !assert.NotNil(t, run, "missing run %s", runID) {
				return
			}
			assert.Equal(t, c.status, run.Status)

			if c.status == ExecStatusError {
				assert.Error(t, err)
				if assert.NotNil(t, run.Error) {
					assert.Contains(t, *run.Error, "check failure")
					assert.Contains(t, *run.Error, c.check)
				}
			} else {
				assert.NoError(t, err)
				assert.Nil(t, run.Error)
			}
		})
	}
}

func TestReplicationContinuousConfig(t *testing.T) {
	const base = `
source: MY_PG
target: MY_TGT
defaults:
  mode: change-capture
  object: public.{stream_table}
streams:
  public.orders:
`

	// build a compiled replication without connections
	newReplication := func(t *testing.T, yaml string, srcType, tgtType dbio.Type) *ReplicationConfig {
		rd, err := UnmarshalReplication(yaml)
		if !assert.NoError(t, err) {
			t.FailNow()
		}
		for _, name := range rd.StreamsOrdered() {
			stream := ReplicationStreamConfig{}
			if rd.Streams[name] != nil {
				stream = *rd.Streams[name]
			}
			SetStreamDefaults(name, &stream, rd)
			rd.Tasks = append(rd.Tasks, &Config{
				Mode:              stream.Mode,
				StreamName:        name,
				ReplicationStream: &stream,
				SrcConn:           connection.Connection{Type: srcType},
				TgtConn:           connection.Connection{Type: tgtType},
			})
		}
		return &rd
	}

	pg, tgt := dbio.TypeDbPostgres, dbio.TypeDbPostgres

	t.Run("defaults", func(t *testing.T) {
		rd := newReplication(t, base, pg, tgt)
		assert.Nil(t, rd.Continuous)
		s, err := rd.ValidateContinuous()
		assert.NoError(t, err)
		assert.Equal(t, ContinuousSettings{
			Interval:       time.Minute,
			StatusInterval: 60 * time.Second,
			BehindAfter:    5 * time.Minute,
			MaxSession:     24 * time.Hour,
			MaxRows:        100000,
			OnStreamError:  "stop",
			RetryAttempts:  3,
			RetryDelay:     5 * time.Second,
		}, s)
	})

	t.Run("retry options", func(t *testing.T) {
		yaml := strings.Replace(base, "  object:", "  change_capture_options:\n    retry_attempts: 5\n    retry_delay: 250ms\n  object:", 1)
		s, err := newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.NoError(t, err)
		assert.Equal(t, 5, s.RetryAttempts)
		assert.Equal(t, 250*time.Millisecond, s.RetryDelay)

		yaml = strings.Replace(base, "  object:", "  change_capture_options:\n    retry_attempts: 0\n    retry_delay: 0s\n  object:", 1)
		s, err = newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.NoError(t, err)
		assert.Equal(t, 0, s.RetryAttempts)
		assert.Equal(t, time.Duration(0), s.RetryDelay)

		yaml = strings.Replace(base, "  object:", "  change_capture_options:\n    retry_delay: soon\n  object:", 1)
		_, err = newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.ErrorContains(t, err, "invalid retry_delay")
	})

	t.Run("min_interval auto", func(t *testing.T) {
		for tgtType, expected := range map[dbio.Type]time.Duration{
			dbio.TypeDbSnowflake: time.Minute,
			dbio.TypeDbBigQuery:  5 * time.Minute,
			dbio.TypeDbPostgres:  0,
		} {
			s, err := (*ContinuousConfig)(nil).Resolve(tgtType, 0)
			assert.NoError(t, err)
			assert.Equal(t, expected, s.MinInterval, string(tgtType))

			s, err = newReplication(t, base, pg, tgtType).ValidateContinuous()
			assert.NoError(t, err)
			assert.Equal(t, expected, s.MinInterval, string(tgtType))
		}

		s, err := (&ContinuousConfig{MinInterval: g.String("30s")}).Resolve(dbio.TypeDbSnowflake, 0)
		assert.NoError(t, err)
		assert.Equal(t, 30*time.Second, s.MinInterval)
	})

	t.Run("max_rows", func(t *testing.T) {
		yaml := strings.Replace(base, "  object:", "  change_capture_options:\n    run_max_events: 500\n  object:", 1)
		s, err := newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.NoError(t, err)
		assert.Equal(t, 500, s.MaxRows)

		yaml = yaml + "continuous:\n  max_rows: 7\n  max_bytes: 1024\n"
		s, err = newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.NoError(t, err)
		assert.Equal(t, 7, s.MaxRows)
		assert.Equal(t, int64(1024), s.MaxBytes)
	})

	t.Run("block is parsed", func(t *testing.T) {
		yaml := base + "continuous:\n  interval: 30s\n  max_session: 2h\n  on_stream_error: STOP\n"
		rd := newReplication(t, yaml, pg, tgt)
		if assert.NotNil(t, rd.Continuous) {
			s, err := rd.ValidateContinuous()
			assert.NoError(t, err)
			assert.Equal(t, 30*time.Second, s.Interval)
			assert.Equal(t, 2*time.Hour, s.MaxSession)
			assert.Equal(t, "stop", s.OnStreamError)
		}
		assert.Contains(t, rd.JSON(), `"continuous"`)
	})

	errCases := []struct {
		name, yaml, errContains string
		srcType, tgtType        dbio.Type
	}{
		{"negative interval", base + "continuous:\n  interval: -1m\n", "continuous.interval", pg, tgt},
		{"zero interval", base + "continuous:\n  interval: 0s\n", "continuous.interval", pg, tgt},
		{"bad duration", base + "continuous:\n  status_interval: soon\n", "continuous.status_interval", pg, tgt},
		{"negative max_rows", base + "continuous:\n  max_rows: -1\n", "continuous.max_rows", pg, tgt},
		{"negative max_bytes", base + "continuous:\n  max_bytes: -1\n", "continuous.max_bytes", pg, tgt},
		{"on_stream_error skip", base + "continuous:\n  on_stream_error: skip\n", "continuous.on_stream_error", pg, tgt},
		{"on_stream_error quarantine", base + "continuous:\n  on_stream_error: quarantine\n", "not supported yet", pg, tgt},
		{"incremental stream", strings.Replace(base, "mode: change-capture", "mode: incremental", 1), "supports only change-capture streams", pg, tgt},
		{"file target", base, "needs a database target", pg, dbio.TypeFileLocal},
		{"stream pre hook", base + "    hooks:\n      pre:\n        - type: log\n          message: hi\n", "stream hooks are not supported yet", pg, tgt},
		{"defaults post hook", strings.Replace(base, "  object:", "  hooks:\n    post:\n      - type: log\n        message: hi\n  object:", 1), "stream hooks are not supported yet", pg, tgt},
	}
	for _, c := range errCases {
		t.Run(c.name, func(t *testing.T) {
			_, err := newReplication(t, c.yaml, c.srcType, c.tgtType).ValidateContinuous()
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), c.errContains)
			}
		})
	}

	t.Run("no tasks", func(t *testing.T) {
		_, err := (&ReplicationConfig{}).ValidateContinuous()
		if assert.Error(t, err) {
			assert.Contains(t, err.Error(), "did not match any streams")
		}
	})

	t.Run("replication hooks are allowed", func(t *testing.T) {
		yaml := base + "hooks:\n  start:\n    - type: log\n      message: hi\n"
		_, err := newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.NoError(t, err)
	})

	t.Run("run_max_duration warns", func(t *testing.T) {
		yaml := strings.Replace(base, "  object:", "  change_capture_options:\n    run_max_duration: 5m\n  object:", 1)
		s, err := newReplication(t, yaml, pg, tgt).ValidateContinuous()
		assert.NoError(t, err)
		assert.Equal(t, time.Minute, s.Interval)
	})

	t.Run("JSON without block", func(t *testing.T) {
		rd := newReplication(t, base, pg, tgt)
		assert.NotContains(t, rd.JSON(), "continuous")
	})
}

func TestProcessWildcardsSchemaless(t *testing.T) {
	t.Setenv("ENV_YAML", `
connections:
  FB_SCHEMALESS_TEST:
    type: odbc
    conn_template: firebird
    conn_string: "Driver={Firebird};Dbname=localhost:/none.fdb;Uid=u;Pwd=p"
  PG_SCHEMALESS_TEST:
    type: postgres
    url: postgres://u:p@localhost:1/db
`)
	connection.GetLocalConns(true)
	t.Cleanup(func() { connection.GetLocalConns(true) })

	newConfig := func(source string, streams ...string) *ReplicationConfig {
		rd := &ReplicationConfig{Source: source, Streams: map[string]*ReplicationStreamConfig{}}
		rd.Defaults.Object = "t_{stream_table}"
		for _, name := range streams {
			rd.Streams[name] = &ReplicationStreamConfig{}
			rd.streamsOrdered = append(rd.streamsOrdered, name)
		}
		return rd
	}

	// a schema-less source passes "*" on to discovery
	rd := newConfig("FB_SCHEMALESS_TEST", "*")
	err := rd.ProcessWildcards()
	if assert.Error(t, err, "expects a connection error, since no server runs") {
		assert.NotContains(t, err.Error(), "Must specify schema")
	}

	// other sources keep the error
	rd = newConfig("PG_SCHEMALESS_TEST", "*")
	err = rd.ProcessWildcards()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "Must specify schema")
	}

	// any schema is removed from stream names
	rd = newConfig("FB_SCHEMALESS_TEST", "main.TBL_A", "MAIN.tbl_b", "OTHER", "dbo.TBL_C", `"main"."My.T"`)
	assert.NoError(t, rd.ProcessWildcards())
	assert.Equal(t, []string{"TBL_A", "tbl_b", "OTHER", "TBL_C", `"My.T"`}, rd.streamsOrdered)
	for _, name := range rd.streamsOrdered {
		assert.Contains(t, rd.Streams, name)
	}
	assert.NotContains(t, rd.Streams, "main.TBL_A")

	// file and sql streams keep their names
	rd = newConfig("FB_SCHEMALESS_TEST", "file://q.sql", "custom.label")
	rd.Streams["custom.label"].SQL = "select 1 from rdb$database"
	assert.NoError(t, rd.ProcessWildcards())
	assert.Equal(t, []string{"file://q.sql", "custom.label"}, rd.streamsOrdered)

	// the other sources keep "main."
	rd = newConfig("PG_SCHEMALESS_TEST", "main.t")
	assert.NoError(t, rd.ProcessWildcards())
	assert.Equal(t, []string{"main.t"}, rd.streamsOrdered)
}

func TestPipelineLoadRefusesExecRef(t *testing.T) {
	_, err := LoadPipelineConfig("env:\n  K: ref+exec://id\nsteps: []\n")
	assert.ErrorIs(t, err, secrets.ErrInvalidBackend)
	assert.Contains(t, err.Error(), `"exec" is not a valid secret backend`)

	_, err = LoadPipelineConfig("steps:\n  - type: log\n    message: '{secret(\"ref+exec://id\")}'\n")
	assert.ErrorIs(t, err, secrets.ErrInvalidBackend)
}

func TestPipelineLoadHostIsolated(t *testing.T) {
	env.SetHostIsolated(true, "test")
	t.Cleanup(func() { env.SetHostIsolated(false, "") })

	secretFile := filepath.Join(t.TempDir(), "secret.txt")
	assert.NoError(t, os.WriteFile(secretFile, []byte("top-secret"), 0600))

	p, err := LoadPipelineConfig("env:\n  A: ${HOME}\n  T: ref+file://" + secretFile + "\nsteps: []\n")
	if assert.NoError(t, err) {
		assert.Equal(t, "${HOME}", p.Env["A"])
		assert.Equal(t, "ref+file://"+secretFile, p.Env["T"])
	}
}

func TestReplicationLoadRefusesExecRef(t *testing.T) {
	_, err := LoadReplicationConfig("source: A\ntarget: B\nenv:\n  K: ref+exec://id\nstreams: {}\n")
	assert.ErrorContains(t, err, `"exec" is not a valid secret backend`)
}
