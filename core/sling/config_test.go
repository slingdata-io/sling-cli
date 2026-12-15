package sling

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/connection"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
)

func TestGetRate(t *testing.T) {
	now := time.Now()
	now2 := time.Now()
	df := iop.Dataflow{}
	task := TaskExecution{
		StartTime: &now,
		EndTime:   &now2,
		//df:        &df,
	}
	rate, _ := task.GetRate(10)

	st := *task.StartTime
	et := *task.EndTime

	g.P(et.UnixNano())
	g.P(st.UnixNano())
	g.P(df.Count())
	g.P(rate)

	g.P(et.UnixNano() - st.UnixNano())

	secElapsed := cast.ToFloat64(et.UnixNano()-st.UnixNano()) / 1000000000.0
	g.P(secElapsed)
	g.P(math.Round(cast.ToFloat64(df.Count()) / secElapsed))
	rate = cast.ToInt64(math.Round(cast.ToFloat64(df.Count()) / secElapsed))
	g.P(rate)
}

func TestColumnCasing(t *testing.T) {
	df := iop.NewDataflow(0)

	normalizeCasing := iop.NormalizeColumnCasing
	sourceCasing := iop.SourceColumnCasing
	snakeCasing := iop.SnakeColumnCasing
	targetCasing := iop.TargetColumnCasing

	df.Columns = iop.NewColumns(iop.Column{Name: "myCol"})
	applyColumnCasingToDf(df, dbio.TypeDbSnowflake, &sourceCasing)
	assert.Equal(t, "myCol", df.Columns[0].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "myCol"}, iop.Column{Name: "hey-hey"})
	applyColumnCasingToDf(df, dbio.TypeDbSnowflake, &snakeCasing)
	assert.Equal(t, "MY_COL", df.Columns[0].Name)
	assert.Equal(t, "HEY_HEY", df.Columns[1].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "myCol"}, iop.Column{Name: "hey-hey"})
	applyColumnCasingToDf(df, dbio.TypeDbSnowflake, &normalizeCasing)
	assert.Equal(t, "myCol", df.Columns[0].Name)
	assert.Equal(t, "hey-hey", df.Columns[1].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "myCol"})
	applyColumnCasingToDf(df, dbio.TypeDbSnowflake, &targetCasing)
	assert.Equal(t, "MYCOL", df.Columns[0].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "DHL OriginalTracking-Number"})
	applyColumnCasingToDf(df, dbio.TypeDbDuckDb, &targetCasing)
	assert.Equal(t, "dhl_originaltracking_number", df.Columns[0].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "DHL OriginalTracking-Number"})
	applyColumnCasingToDf(df, dbio.TypeDbDuckDb, &snakeCasing)
	assert.Equal(t, "dhl_original_tracking_number", df.Columns[0].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "DHL OriginalTracking-Number"})
	applyColumnCasingToDf(df, dbio.TypeDbDuckDb, &normalizeCasing)
	assert.Equal(t, "DHL OriginalTracking-Number", df.Columns[0].Name)

	df.Columns = iop.NewColumns(iop.Column{Name: "HAPPY"})
	applyColumnCasingToDf(df, dbio.TypeDbDuckDb, &normalizeCasing)
	assert.Equal(t, "happy", df.Columns[0].Name)
	applyColumnCasingToDf(df, dbio.TypeDbSnowflake, &normalizeCasing)
	assert.Equal(t, "HAPPY", df.Columns[0].Name)
}

func TestGetFormatMapAPISourceStreamTable(t *testing.T) {
	cfg := &Config{
		Source:     Source{Conn: "MOCK_API", Stream: "users"},
		Target:     Target{Conn: "DUCKDB", Object: "main.{stream_table}"},
		StreamName: "users",
	}
	cfg.SrcConn.Type = dbio.TypeApi
	cfg.TgtConn.Type = dbio.TypeDbDuckDb
	cfg.initEvaluator()

	m, err := cfg.GetFormatMap()
	if err != nil {
		t.Fatal(err)
	}
	if got := cast.ToString(m["stream_table"]); got != "users" {
		t.Fatalf("stream_table=%q want users", got)
	}
	if got := cast.ToString(m["stream_name"]); got != "users" {
		t.Fatalf("stream_name=%q want users", got)
	}

	cfg.Target.Object = "main.{stream_table}"
	cfg.Target.Options = &TargetOptions{}
	if err := cfg.FormatTargetObjectName(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(cfg.Target.Object, "{stream_table}") {
		t.Fatalf("object still has placeholder: %s", cfg.Target.Object)
	}
	if cfg.Target.Options.TableTmp == "" {
		t.Fatal("expected duckdb temp table")
	}
	if strings.Contains(cfg.Target.Options.TableTmp, "{stream_table}") {
		t.Fatalf("temp table still has placeholder: %s", cfg.Target.Options.TableTmp)
	}
	if !strings.Contains(strings.ToLower(cfg.Target.Options.TableTmp), "users") {
		t.Fatalf("temp table should include endpoint name, got %s", cfg.Target.Options.TableTmp)
	}
}

func newFormatNamesConfig() *Config {
	cfg := &Config{
		Source:     Source{Conn: "POSTGRES", Stream: "select 1 as id"},
		Target:     Target{Conn: "CLICKHOUSE", Object: "default.t_{stream_name}", Options: &TargetOptions{TableTmp: "default.t_{stream_table}_tmp"}},
		StreamName: "{source_name}_s1",
	}
	cfg.SrcConn.Type = dbio.TypeDbPostgres
	cfg.TgtConn.Type = dbio.TypeDbClickhouse
	cfg.initEvaluator()
	return cfg
}

func TestFormatMapKeepsConfig(t *testing.T) {
	cfg := newFormatNamesConfig()

	m, names, err := cfg.formatMap(true)
	assert.NoError(t, err)
	assert.Equal(t, "select 1 as id", cfg.Source.Stream)
	assert.Equal(t, "{source_name}_s1", cfg.StreamName)
	assert.Equal(t, "default.t_{stream_name}", cfg.Target.Object)
	assert.Equal(t, "default.t_{stream_table}_tmp", cfg.Target.Options.TableTmp)
	assert.Equal(t, "postgres_s1", m["stream_name"])
	assert.Equal(t, "default.t_postgres_s1", m["object_name"])
	assert.Equal(t, "postgres_s1", names.streamName)
	assert.Equal(t, "default.t_postgres_s1", names.targetObject)
	assert.Equal(t, "default.t_postgres_s1_tmp", names.tableTmp)

	_, err = cfg.GetFormatMap()
	assert.NoError(t, err)
	assert.Equal(t, "select 1 as id", cfg.Source.Stream)
	assert.Equal(t, "postgres_s1", cfg.StreamName)
	assert.Equal(t, "default.t_postgres_s1", cfg.Target.Object)
	assert.Equal(t, "default.t_postgres_s1_tmp", cfg.Target.Options.TableTmp)
}

func TestFormatMapConcurrentStreamID(t *testing.T) {
	cfg := newFormatNamesConfig()
	_, err := cfg.GetFormatMap()
	assert.NoError(t, err)

	want := cfg.StreamID()
	task := &TaskExecution{Config: cfg}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_, _, _ = cfg.formatMap(true)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			assert.Equal(t, want, cfg.StreamID())
			_, _ = task.GetSourceTable()
		}
	}()
	wg.Wait()
}

func TestFormatTargetObjectNameSchemaless(t *testing.T) {
	cfg := &Config{
		Source:     Source{Conn: "PG", Stream: "public.users"},
		Target:     Target{Conn: "FB", Object: "{stream_schema}.{stream_table}", Options: &TargetOptions{TableTmp: "tmp.users_tmp"}},
		StreamName: "public.users",
	}
	cfg.SrcConn.Type = dbio.TypeDbPostgres
	cfg.TgtConn.Type = dbio.TypeDbODBC
	cfg.TgtConn.Data = g.M("conn_template", "firebird")
	cfg.initEvaluator()

	assert.NoError(t, cfg.FormatTargetObjectName())
	assert.Equal(t, `"USERS"`, cfg.Target.Object)
	assert.Equal(t, `"USERS_TMP"`, cfg.Target.Options.TableTmp)

	// other targets keep the schema
	cfg.Target.Object = "{stream_schema}.{stream_table}"
	cfg.TgtConn.Type = dbio.TypeDbPostgres
	cfg.TgtConn.Data = g.M()
	assert.NoError(t, cfg.FormatTargetObjectName())
	assert.Equal(t, `"public"."users"`, cfg.Target.Object)
}

func TestPrepareLegacySQLHooks(t *testing.T) {
	newCfg := func(src dbio.Type, postSQL *string) *Config {
		cfg := &Config{
			Source: Source{Conn: "SRC", Stream: "users"},
			Target: Target{Conn: "PG", Object: "public.users", Options: &TargetOptions{
				PreSQL: g.String("select 1"), PostSQL: postSQL,
			}},
			StreamName: "users",
		}
		if src == "" {
			cfg.Source = Source{}
		}
		cfg.SrcConn.Type = src
		cfg.TgtConn.Type = dbio.TypeDbPostgres
		cfg.initEvaluator()
		return cfg
	}
	legacyKeys := func(hooks []any) (keys []string) {
		for _, hook := range hooks {
			keys = append(keys, cast.ToString(hook.(map[string]any)["legacy_sql"]))
		}
		return keys
	}

	// library path (sling.Sling / NewConfig): no ReplicationStream yet
	cfg := newCfg(dbio.TypeFileLocal, g.String("select 2"))
	if assert.NoError(t, cfg.injectLegacySQLHooks(map[string]any{})) && assert.NotNil(t, cfg.ReplicationStream) {
		assert.Equal(t, []string{"pre_sql"}, legacyKeys(cfg.ReplicationStream.Hooks.Pre))
		assert.Equal(t, []string{"post_sql"}, legacyKeys(cfg.ReplicationStream.Hooks.Post))
		assert.Empty(t, cfg.ReplicationStream.Hooks.PreMerge)
		assert.Empty(t, cfg.ReplicationStream.Hooks.PostMerge)
		assert.Nil(t, cfg.Target.Options.PreSQL)
		assert.Nil(t, cfg.Target.Options.PostSQL)
	}

	// target only: post_sql is the task itself (DbSQL), no hook
	cfg = newCfg("", g.String("select 2"))
	assert.True(t, cfg.isDbSQL())
	if assert.NoError(t, cfg.injectLegacySQLHooks(map[string]any{})) {
		assert.Nil(t, cfg.ReplicationStream)
		assert.Equal(t, g.String("select 2"), cfg.Target.Options.PostSQL)
	}

	// API source with post_sql is not DbSQL
	cfg = newCfg(dbio.TypeApi, g.String("select 2"))
	assert.False(t, cfg.isDbSQL())
	if assert.NoError(t, cfg.injectLegacySQLHooks(map[string]any{})) && assert.NotNil(t, cfg.ReplicationStream) {
		assert.Equal(t, []string{"post_sql"}, legacyKeys(cfg.ReplicationStream.Hooks.Post))
	}

	// file target: no injection
	cfg = newCfg(dbio.TypeDbPostgres, g.String("select 2"))
	cfg.TgtConn.Type = dbio.TypeFileLocal
	if assert.NoError(t, cfg.injectLegacySQLHooks(map[string]any{})) {
		assert.Nil(t, cfg.ReplicationStream)
		assert.NotNil(t, cfg.Target.Options.PreSQL)
	}
}

func TestUnmarshalTaskEnv(t *testing.T) {
	t.Setenv("SLING_TEST_TASK_SCHEMA", "dbo")

	// larger than the 128 KiB limit of one env value on Linux
	sql := "select * from $SLING_TEST_TASK_SCHEMA.t where c in ('" + strings.Repeat("x", 140*1024) + "')"
	task := Config{
		Source:            Source{Conn: "MSSQL", Stream: sql},
		Target:            Target{Conn: "POSTGRES", Object: "public.t"},
		Mode:              FullRefreshMode,
		StreamName:        "dbo.t",
		ReplicationStream: &ReplicationStreamConfig{SQL: sql},
	}
	payload := g.Marshal(task)

	var inline Config
	if !assert.NoError(t, inline.UnmarshalTaskEnv(payload)) {
		return
	}
	assert.Equal(t, "dbo.t", inline.StreamName)
	assert.True(t, strings.HasPrefix(inline.Source.Stream, "select * from dbo.t "))

	path := filepath.Join(t.TempDir(), "task_config.json")
	assert.NoError(t, os.WriteFile(path, []byte(payload), 0600))

	for _, val := range []string{path, "file://" + path} {
		var cfg Config
		if assert.NoError(t, cfg.UnmarshalTaskEnv(val), val) {
			assert.Equal(t, g.Marshal(inline), g.Marshal(cfg), val)
		}
	}

	var missing Config
	assert.Error(t, missing.UnmarshalTaskEnv("file://"+path+".missing"))
}

func TestValidateFileTargetLimits(t *testing.T) {
	newCfg := func(url string, rows, bytes int64) *Config {
		opts := &TargetOptions{Format: dbio.FileTypeParquet}
		if rows > 0 {
			opts.FileMaxRows = g.Ptr(rows)
		}
		if bytes > 0 {
			opts.FileMaxBytes = g.Ptr(bytes)
		}
		cfg := &Config{}
		cfg.TgtConn = connection.Connection{Type: dbio.TypeFileLocal, Data: g.M("url", url)}
		cfg.Target = Target{Object: url, Options: opts}
		return cfg
	}

	partitioned := "file://out/{part_year}/{part_month}"
	assert.ErrorContains(t, newCfg(partitioned, 100, 0).validateFileTargetLimits(), "not supported with partitioned file targets")
	assert.ErrorContains(t, newCfg(partitioned, 0, 1000).validateFileTargetLimits(), "not supported with partitioned file targets")
	assert.NoError(t, newCfg(partitioned, 0, 0).validateFileTargetLimits())
	assert.NoError(t, newCfg("file://out/orders/", 100, 1000).validateFileTargetLimits())
	assert.NoError(t, newCfg("file://out/orders.parquet", 100, 0).validateFileTargetLimits())
}

func TestValidateIncrementalFileTarget(t *testing.T) {
	newCfg := func(url, updateKey string) *Config {
		cfg := &Config{}
		cfg.TgtConn = connection.Connection{Type: dbio.TypeFileLocal, Data: g.M("url", url)}
		cfg.Source.UpdateKey = updateKey
		return cfg
	}

	assert.ErrorContains(t, newCfg("file://out/{run_timestamp}.parquet", "updated_at").validateIncrementalFileTarget(), "needs partition fields")
	assert.ErrorContains(t, newCfg("file://out/{part_year}/{part_month}", "").validateIncrementalFileTarget(), "needs an update_key")
	assert.NoError(t, newCfg("file://out/{part_year}/{part_month}", "updated_at").validateIncrementalFileTarget())
}

func TestCheckIncrementalFileUpdateKey(t *testing.T) {
	cols := iop.NewColumnsFromFields("id", "ts", "name")
	cols[0].Type = iop.IntegerType
	cols[1].Type = iop.TimestampType
	cols[2].Type = iop.StringType
	df := iop.NewDataflow()
	df.Columns = cols

	newTask := func(updateKey string) *TaskExecution {
		cfg := &Config{}
		cfg.TgtConn = connection.Connection{Type: dbio.TypeFileLocal}
		cfg.Source.UpdateKey = updateKey
		return &TaskExecution{Config: cfg}
	}

	assert.NoError(t, newTask("ts").checkIncrementalFileUpdateKey(df))
	assert.ErrorContains(t, newTask("id").checkIncrementalFileUpdateKey(df), "must be timestamp or date")
	assert.ErrorContains(t, newTask("name").checkIncrementalFileUpdateKey(df), "must be timestamp or date")
	assert.ErrorContains(t, newTask("missing").checkIncrementalFileUpdateKey(df), "must be timestamp or date")
}

func TestLakeMaintenanceOption(t *testing.T) {
	replication, err := UnmarshalReplication(`
source: pg
target: lake
defaults:
  mode: full-refresh
  target_options:
    maintenance: {compact: true, min_files: 8}
streams:
  public.a:
  public.b:
    target_options:
      maintenance: {expire_snapshots: 7d}
`)
	assert.NoError(t, err)

	defaults := replication.Defaults.TargetOptions.Maintenance
	assert.True(t, *defaults.Compact)
	assert.Equal(t, 8, *defaults.MinFiles)

	a := g.Ptr(g.PtrVal(replication.Streams["public.a"]))
	SetStreamDefaults("public.a", a, replication)
	assert.Equal(t, defaults, a.TargetOptions.Maintenance)

	b := g.Ptr(g.PtrVal(replication.Streams["public.b"]))
	SetStreamDefaults("public.b", b, replication)
	assert.Equal(t, "7d", *b.TargetOptions.Maintenance.ExpireSnapshots)
	assert.Nil(t, b.TargetOptions.Maintenance.Compact)

	newCfg := func(opts *TargetOptions) *Config {
		cfg := &Config{Mode: FullRefreshMode}
		cfg.TgtConn = connection.Connection{Type: dbio.TypeDbDuckLake}
		cfg.SrcConn = connection.Connection{Type: dbio.TypeDbPostgres}
		cfg.Target = Target{Object: "main.t", Options: opts}
		return cfg
	}

	_, err = newCfg(&TargetOptions{Maintenance: &database.LakeMaintenance{MinFiles: g.Ptr(0)}}).DetermineType()
	assert.ErrorContains(t, err, "min_files must be >= 1")

	_, err = newCfg(&TargetOptions{Maintenance: &database.LakeMaintenance{Compact: g.Ptr(true)}}).DetermineType()
	assert.NoError(t, err)
	_, err = newCfg(nil).DetermineType()
	assert.NoError(t, err)
}

func TestLakeMaintenanceInliningDefault(t *testing.T) {
	compact := &database.LakeMaintenance{Compact: g.Ptr(true)}
	cdc := g.Ptr(database.MergeStrategyChangeCapture)

	newCfg := func(typ dbio.Type, mode Mode, opts *TargetOptions, data map[string]any) *Config {
		cfg := &Config{Mode: mode}
		cfg.TgtConn = connection.Connection{Type: typ, Data: data}
		cfg.Target = Target{Object: "main.t", Options: opts}
		return cfg
	}

	cases := []struct {
		name string
		cfg  *Config
		want bool
	}{
		{"ducklake merge strategy + compact", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: cdc, Maintenance: compact}, nil), true},
		{"ducklake soft strategy + compact", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: g.Ptr(database.MergeStrategyChangeCaptureSoft), Maintenance: compact}, nil), true},
		{"ducklake change-capture mode + compact", newCfg(dbio.TypeDbDuckLake, ChangeCaptureMode, &TargetOptions{Maintenance: compact}, nil), true},
		{"user limit set", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: cdc, Maintenance: compact}, map[string]any{"data_inlining_limit": 0}), false},
		{"compact off", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: cdc, Maintenance: &database.LakeMaintenance{Compact: g.Ptr(false)}}, nil), false},
		{"expire only", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: cdc, Maintenance: &database.LakeMaintenance{ExpireSnapshots: g.Ptr("7d")}}, nil), false},
		{"no maintenance", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: cdc}, nil), false},
		{"no target options", newCfg(dbio.TypeDbDuckLake, ChangeCaptureMode, nil, nil), false},
		{"incremental without change capture", newCfg(dbio.TypeDbDuckLake, IncrementalMode, &TargetOptions{MergeStrategy: g.Ptr(database.MergeStrategyUpdateInsert), Maintenance: compact}, nil), false},
		{"full-refresh", newCfg(dbio.TypeDbDuckLake, FullRefreshMode, &TargetOptions{Maintenance: compact}, nil), false},
		{"duckdb target", newCfg(dbio.TypeDbDuckDb, ChangeCaptureMode, &TargetOptions{MergeStrategy: cdc, Maintenance: compact}, nil), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limit, ok := tc.cfg.duckLakeInliningDefault()
			assert.Equal(t, tc.want, ok)
			if tc.want {
				assert.Equal(t, 10000, limit)
			}
		})
	}
}

func TestLakeMaintenanceInliningPoolKey(t *testing.T) {
	conn, err := connection.NewConnection("LAKE", dbio.TypeDbDuckLake, g.M("catalog_conn_string", "meta.ducklake"))
	assert.NoError(t, err)

	// the pool key is the connection hash: copies with the limit share one key,
	// which differs from the key without it
	newCopy := func(limit int) *connection.Connection {
		c := conn.Copy()
		c.Data["data_inlining_limit"] = limit
		return c
	}
	assert.Equal(t, newCopy(duckLakeCDCInliningRows).Hash(), newCopy(duckLakeCDCInliningRows).Hash())
	assert.NotEqual(t, newCopy(duckLakeCDCInliningRows).Hash(), conn.Copy().Hash())
	assert.NotContains(t, conn.Data, "data_inlining_limit")
}

type fakeLakeConn struct {
	database.Connection
	calls int
}

func (c *fakeLakeConn) Self() database.Connection { return c }
func (c *fakeLakeConn) GetType() dbio.Type        { return dbio.TypeDbDuckLake }
func (c *fakeLakeConn) MaintainLake(ctx context.Context, table database.Table, opts database.LakeMaintenance) (database.LakeMaintenanceResult, error) {
	c.calls++
	return database.LakeMaintenanceResult{Skipped: "test"}, nil
}

type fakePlainConn struct{ database.Connection }

func (c *fakePlainConn) Self() database.Connection { return c }
func (c *fakePlainConn) GetType() dbio.Type        { return dbio.TypeDbDuckDb }

func TestLakeMaintainerSkips(t *testing.T) {
	newTask := func(opts *TargetOptions) *TaskExecution {
		cfg := &Config{Target: Target{Object: "main.t", Options: opts}}
		return &TaskExecution{Config: cfg, Context: g.NewContext(context.Background())}
	}
	on := &TargetOptions{Maintenance: &database.LakeMaintenance{Compact: g.Ptr(true)}}

	conn := &fakeLakeConn{}
	task := newTask(on)
	task.maintainLake(task.Config, conn)
	assert.Equal(t, 1, conn.calls, "enabled option calls the maintainer")

	conn = &fakeLakeConn{}
	task = newTask(&TargetOptions{})
	task.maintainLake(task.Config, conn)
	assert.Equal(t, 0, conn.calls, "no option, no call")

	conn = &fakeLakeConn{}
	task = newTask(on)
	task.Context.Cancel()
	task.maintainLake(task.Config, conn)
	assert.Equal(t, 0, conn.calls, "cancelled context, no call")

	task = newTask(on)
	assert.NotPanics(t, func() { task.maintainLake(task.Config, &fakePlainConn{}) }, "connection without the interface")
}

// TestDuckDirectLoad checks when a DuckDB-family stream loads into the final
// table in one transaction, without a temp table (SLING-779).
func TestDuckDirectLoad(t *testing.T) {
	dir := t.TempDir()
	newConn := func(url string, props ...string) database.Connection {
		conn, err := database.NewConn(url, props...)
		assert.NoError(t, err)
		return conn
	}
	duckConn := newConn("duckdb://" + filepath.Join(dir, "x.duckdb"))
	conns := map[string]database.Connection{
		"duckdb":     duckConn,
		"ducklake":   newConn("ducklake://", "catalog_conn_string="+filepath.Join(dir, "m.ducklake")),
		"motherduck": newConn("motherduck://my_db", "motherduck_token=x"),
		"lancedb":    newConn("lancedb://", "path="+dir),
		"postgres":   newConn("postgres://u:p@localhost:5432/db"),
		"adbc":       newConn("duckdb://"+filepath.Join(dir, "y.duckdb"), "use_adbc=true"),
	}
	assert.Equal(t, dbio.TypeDbDuckLake, conns["ducklake"].GetType())
	assert.Equal(t, dbio.TypeDbMotherDuck, conns["motherduck"].GetType())
	assert.Equal(t, dbio.TypeDbLanceDB, conns["lancedb"].GetType())

	type tcase struct {
		name   string
		conn   string
		mode   Mode
		pk     bool
		setup  func(cfg *Config)
		env    string // SLING_DIRECT_INSERT
		direct bool
	}
	cases := []tcase{
		{name: "duckdb full-refresh", conn: "duckdb", mode: FullRefreshMode, direct: true},
		{name: "duckdb truncate", conn: "duckdb", mode: TruncateMode, direct: true},
		{name: "duckdb snapshot", conn: "duckdb", mode: SnapshotMode, direct: true},
		{name: "duckdb incremental", conn: "duckdb", mode: IncrementalMode, direct: true},
		{name: "duckdb incremental pk", conn: "duckdb", mode: IncrementalMode, pk: true},
		{name: "duckdb backfill", conn: "duckdb", mode: BackfillMode},
		{name: "duckdb change-capture", conn: "duckdb", mode: ChangeCaptureMode},
		{name: "duckdb definition-only", conn: "duckdb", mode: DefinitionOnlyMode},
		{name: "ducklake full-refresh", conn: "ducklake", mode: FullRefreshMode, direct: true},
		{name: "ducklake incremental", conn: "ducklake", mode: IncrementalMode, direct: true},
		{name: "ducklake incremental pk", conn: "ducklake", mode: IncrementalMode, pk: true},
		{name: "motherduck truncate", conn: "motherduck", mode: TruncateMode, direct: true},
		{name: "lancedb full-refresh", conn: "lancedb", mode: FullRefreshMode},
		{name: "postgres full-refresh", conn: "postgres", mode: FullRefreshMode},
		{name: "adbc full-refresh", conn: "adbc", mode: FullRefreshMode},
		{name: "quack full-refresh", conn: "duckdb", mode: FullRefreshMode, setup: func(cfg *Config) {
			cfg.TgtConn.Data["instance"] = "quack:localhost:9494"
		}},
		{name: "chunk size", conn: "duckdb", mode: FullRefreshMode, setup: func(cfg *Config) {
			cfg.Source.Options.ChunkSize = g.String("1d")
		}},
		{name: "chunk count", conn: "duckdb", mode: IncrementalMode, setup: func(cfg *Config) {
			cfg.Source.Options.ChunkCount = g.Int(4)
		}},
		{name: "direct_insert true", conn: "duckdb", mode: FullRefreshMode, setup: func(cfg *Config) {
			cfg.Target.Options.DirectInsert = g.Bool(true) // goes direct through IsDirectInsert
		}},
		{name: "direct_insert false", conn: "duckdb", mode: FullRefreshMode, setup: func(cfg *Config) {
			cfg.Target.Options.DirectInsert = g.Bool(false)
		}},
		{name: "SLING_DIRECT_INSERT false", conn: "duckdb", mode: FullRefreshMode, env: "false"},
		{name: "SLING_DIRECT_INSERT true", conn: "duckdb", mode: FullRefreshMode, env: "true", direct: true},
		{name: "pre_merge hook", conn: "duckdb", mode: FullRefreshMode, setup: func(cfg *Config) {
			cfg.ReplicationStream = &ReplicationStreamConfig{Hooks: HookMap{PreMerge: []any{g.M("type", "log")}}}
		}},
		{name: "post_merge hook", conn: "duckdb", mode: FullRefreshMode, direct: true, setup: func(cfg *Config) {
			cfg.ReplicationStream = &ReplicationStreamConfig{Hooks: HookMap{PostMerge: []any{g.M("type", "log")}}}
		}},
		{name: "user table_tmp", conn: "duckdb", mode: FullRefreshMode, setup: func(cfg *Config) {
			cfg.Target.Options.TableTmp = "main.my_tmp"
		}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("SLING_DIRECT_INSERT", c.env)
			cfg := &Config{
				Mode:   c.mode,
				Source: Source{Conn: "SRC", Stream: "main.src", Options: &SourceOptions{}},
				Target: Target{Conn: "TGT", Object: "main.t", Options: &TargetOptions{}},
			}
			cfg.SrcConn.Type = dbio.TypeDbDuckDb
			cfg.TgtConn.Type = conns[c.conn].GetType()
			cfg.TgtConn.Data = g.M()
			if c.pk {
				cfg.Source.PrimaryKeyI = []string{"id"}
			}
			if c.setup != nil {
				c.setup(cfg)
			}
			cfg.initEvaluator()
			assert.NoError(t, cfg.FormatTargetObjectName())
			assert.Equal(t, c.direct, cfg.duckDirectLoad(conns[c.conn]))
		})
	}

	// the default temp table name does not count as a user table_tmp
	cfg := &Config{
		Mode:   FullRefreshMode,
		Source: Source{Conn: "SRC", Stream: "main.src", Options: &SourceOptions{}},
		Target: Target{Conn: "TGT", Object: "main.t", Options: &TargetOptions{}},
	}
	cfg.TgtConn.Type = dbio.TypeDbDuckDb
	cfg.TgtConn.Data = g.M()
	cfg.initEvaluator()
	assert.NoError(t, cfg.FormatTargetObjectName())
	assert.Contains(t, cfg.Target.Options.TableTmp, "_sling_duckdb_tmp")
	assert.False(t, cfg.Target.TmpTableSet)
	assert.True(t, cfg.duckDirectLoad(duckConn))
}

// TestMergeInTx checks that a merge by primary key into DuckDB 1.x runs
// without the sidecar transaction (SLING-816).
func TestMergeInTx(t *testing.T) {
	t.Setenv("DUCKDB_VERSION", "")
	dir := t.TempDir()
	newConn := func(url string, props ...string) database.Connection {
		conn, err := database.NewConn(url, props...)
		assert.NoError(t, err)
		return conn
	}
	conns := map[string]database.Connection{
		"duckdb 1.x":   newConn("duckdb://"+filepath.Join(dir, "a.duckdb"), "duckdb_version=1.5.5"),
		"duckdb 2.x":   newConn("duckdb://"+filepath.Join(dir, "b.duckdb"), "duckdb_version=2.0.1"),
		"ducklake 1.x": newConn("ducklake://", "catalog_conn_string="+filepath.Join(dir, "m.ducklake"), "duckdb_version=1.5.5"),
		"postgres":     newConn("postgres://u:p@localhost:5432/db"),
	}

	cases := []struct {
		conn string
		mode Mode
		pk   bool
		inTx bool
	}{
		{"duckdb 1.x", IncrementalMode, true, false},
		{"duckdb 1.x", BackfillMode, true, false},
		{"duckdb 1.x", ChangeCaptureMode, true, false},
		{"duckdb 1.x", IncrementalMode, false, true},
		{"duckdb 1.x", FullRefreshMode, false, true},
		{"duckdb 2.x", IncrementalMode, true, true},
		{"ducklake 1.x", IncrementalMode, true, true},
		{"postgres", IncrementalMode, true, true},
	}
	for _, c := range cases {
		t.Run(g.F("%s/%s/pk=%t", c.conn, c.mode, c.pk), func(t *testing.T) {
			cfg := &Config{Mode: c.mode}
			if c.pk {
				cfg.Source.PrimaryKeyI = []string{"id"}
			}
			assert.Equal(t, c.inTx, mergeInTx(cfg, conns[c.conn]))
		})
	}
}

func TestNeedsRowLevelDML(t *testing.T) {
	strategy := func(s database.MergeStrategy) *database.MergeStrategy { return &s }

	cases := []struct {
		name     string
		mode     Mode
		pk       []string
		strategy *database.MergeStrategy
		dml      bool
		merge    bool
	}{
		{"full-refresh", FullRefreshMode, nil, nil, false, false},
		{"snapshot", SnapshotMode, nil, nil, false, false},
		{"incremental no pk", IncrementalMode, nil, nil, false, false},
		{"incremental pk default", IncrementalMode, []string{"id"}, nil, true, true},
		{"incremental pk insert", IncrementalMode, []string{"id"}, strategy(database.MergeStrategyInsert), false, true},
		{"incremental pk update", IncrementalMode, []string{"id"}, strategy(database.MergeStrategyUpdate), true, true},
		{"backfill pk", BackfillMode, []string{"id"}, nil, true, false},
		{"backfill no pk", BackfillMode, nil, nil, false, false},
		{"truncate", TruncateMode, nil, nil, true, false},
		{"change-capture", ChangeCaptureMode, []string{"id"}, nil, true, true},
	}

	iceberg := &database.IcebergConn{}
	iceberg.BaseConn.Type = dbio.TypeDbIceberg
	postgres := &database.PostgresConn{}
	postgres.BaseConn.Type = dbio.TypeDbPostgres

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{Mode: tc.mode}
			cfg.Source.PrimaryKeyI = tc.pk
			cfg.Target.Options = &TargetOptions{MergeStrategy: tc.strategy}

			assert.Equal(t, tc.dml, cfg.needsRowLevelDML())
			assert.Equal(t, tc.merge, cfg.needsMergeByPK())
			assert.Equal(t, tc.merge, cfg.icebergNeedsMerge(iceberg))
			assert.False(t, cfg.icebergNeedsMerge(postgres))
		})
	}

	cfg := &Config{Mode: IncrementalMode}
	cfg.Target.Options = &TargetOptions{}
	assert.Equal(t, "mode 'incremental' with primary_key (merge strategy update_insert)", cfg.rowLevelDMLOperation("update_insert"))
	cfg.Target.Options = &TargetOptions{MergeStrategy: strategy(database.MergeStrategyUpdate)}
	assert.Equal(t, "mode 'incremental' with primary_key (merge strategy update)", cfg.rowLevelDMLOperation("update_insert"))
	cfg.Mode = ChangeCaptureMode
	assert.Equal(t, "mode 'change-capture'", cfg.rowLevelDMLOperation("update_insert"))
}
