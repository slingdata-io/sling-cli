package sling

import (
	"context"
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
	"github.com/stretchr/testify/require"
)

func TestInfinityHint(t *testing.T) {
	counts := map[string]int64{"tgl": 2, "d": 1}
	chErr := `clickhouse [AppendRow]: d parsing time "infinity" as "2006-01-02": cannot parse "infinity" as "2006"`

	t.Run("failure on clickhouse names target, columns and transform", func(t *testing.T) {
		hint := infinityHint(counts, dbio.TypeDbClickhouse, chErr)
		assert.Contains(t, hint, "Sling cannot load them into clickhouse")
		assert.Contains(t, hint, "This may be the cause of the error")
		assert.Contains(t, hint, `column "d": 1 value`)
		assert.Contains(t, hint, `column "tgl": 2 values`)
		assert.Less(t, strings.Index(hint, `column "d"`), strings.Index(hint, `column "tgl"`))
		assert.Contains(t, hint, `- d: 'nullif(value, "infinity", "-infinity")'`)
		assert.Contains(t, hint, `- tgl: 'nullif(value, "infinity", "-infinity")'`)
		assert.Equal(t, 2, strings.Count(hint, "nullif(value, \"infinity\", \"-infinity\")'"))
		assert.Contains(t, hint, "2099-12-31")
		assert.Contains(t, hint, "https://docs.slingdata.io/concepts/replication/transforms")
	})

	t.Run("known date errors give a hint", func(t *testing.T) {
		for tgt, errText := range map[dbio.Type]string{
			dbio.TypeDbMySQL:     "Error 1292 (22007): Incorrect date value: '0000-00-00' for column 'd' at row 1",
			dbio.TypeDbSQLServer: "Invalid character value for cast specification",
			dbio.TypeDbPostgres:  `COPY from stdin failed: unable to encode "infinity" into binary format for date (OID 1082)`,
		} {
			hint := infinityHint(counts, tgt, errText)
			assert.Contains(t, hint, "Sling cannot load them into "+tgt.String(), errText)
			assert.Contains(t, hint, "nullif(value", errText)
		}
	})

	t.Run("unrelated error gives no hint", func(t *testing.T) {
		assert.Empty(t, infinityHint(counts, dbio.TypeDbClickhouse, "dial tcp 127.0.0.1:9000: connect: connection refused"))
		assert.Empty(t, infinityHint(nil, dbio.TypeDbClickhouse, "dial tcp 127.0.0.1:9000: connect: connection refused"))
	})

	t.Run("sqlite, d1 and non-database targets give no hint", func(t *testing.T) {
		assert.Empty(t, infinityHint(counts, dbio.TypeDbSQLite, chErr))
		assert.Empty(t, infinityHint(counts, dbio.TypeDbD1, ""))
		assert.Empty(t, infinityHint(counts, dbio.TypeFileS3, ""))
	})

	t.Run("success gives the warning wording", func(t *testing.T) {
		for _, tgt := range []dbio.Type{dbio.TypeDbDuckDb, dbio.TypeDbClickhouse} {
			hint := infinityHint(counts, tgt, "")
			assert.Contains(t, hint, "The target may keep wrong dates")
			assert.NotContains(t, hint, "cause of the error")
			assert.Contains(t, hint, `column "tgl": 2 values`)
		}
		assert.Empty(t, infinityHint(nil, dbio.TypeDbDuckDb, ""))
	})

	t.Run("arrow sentinel gives a general hint", func(t *testing.T) {
		for _, errText := range []string{
			`Input value -2147472692 of a column "d" is out of allowed Date32 range`,
			`Input value 2147483647 of a column "d" is out of allowed Date32 range`,
		} {
			hint := infinityHint(nil, dbio.TypeDbClickhouse, errText)
			assert.Contains(t, hint, "Sling cannot load them into clickhouse")
			assert.NotContains(t, hint, "column ")
			assert.NotContains(t, hint, "nullif")
		}
		assert.Empty(t, infinityHint(nil, dbio.TypeDbClickhouse, "Input value 5 of a column is out of allowed Date32 range"))
		assert.Empty(t, infinityHint(nil, dbio.TypeDbClickhouse, "connection error 2147483647"))
	})

	t.Run("task without a dataflow uses the error text", func(t *testing.T) {
		task := &TaskExecution{Config: &Config{}, Err: g.Error("Input value -2147472692 is out of allowed Date32 range")}
		task.Config.TgtConn.Type = dbio.TypeDbClickhouse
		assert.Contains(t, task.infinityHint(), "Sling cannot load them into clickhouse")

		task.Err = nil
		assert.Empty(t, task.infinityHint())
	})

	t.Run("hint shows in every error text", func(t *testing.T) {
		hint := infinityHint(counts, dbio.TypeDbClickhouse, chErr)

		err := appendErrHint(g.Error(g.Error(chErr), "could not load"), hint)
		assert.Contains(t, err.Error(), hint)
		assert.Contains(t, g.ErrMsgSimple(err), hint)
		assert.Contains(t, err.(*g.ErrType).Debug(), hint)
		assert.Contains(t, err.Error(), "could not load")

		err = appendErrHint(assert.AnError, hint)
		assert.Contains(t, err.Error(), assert.AnError.Error())
		assert.Contains(t, g.ErrMsgSimple(err), hint)
	})
}

func TestErrorHelper(t *testing.T) {
	maxLineSizeErr := g.Error("Invalid Input Error: CSV Error on Line: 2\nMaximum line size of 2000000 bytes exceeded. Actual Size:5022477 bytes.")
	csvErr := g.Error("Invalid Input Error: CSV Error on Line: 2\nsome other serialization error")

	t.Run("max_line_size exceeded gets specific help, not copy_format: arrow", func(t *testing.T) {
		helpString := ErrorHelper(maxLineSizeErr, dbio.TypeDbSQLServer, dbio.TypeFileS3)
		assert.Contains(t, helpString, "max_line_size")
		assert.Contains(t, helpString, "max_line_size` property")
		assert.NotContains(t, helpString, "copy_format: arrow")
	})

	t.Run("csv error suggests copy_format: arrow for duckdb-class connections", func(t *testing.T) {
		for _, connType := range []dbio.Type{dbio.TypeDbDuckDb, dbio.TypeDbMotherDuck, dbio.TypeDbDuckLake} {
			helpString := ErrorHelper(csvErr, dbio.TypeDbPostgres, connType)
			assert.Contains(t, helpString, "copy_format: arrow", "connType=%s", connType)
		}
	})

	t.Run("csv error does not suggest copy_format: arrow for non-duckdb connections", func(t *testing.T) {
		helpString := ErrorHelper(csvErr, dbio.TypeDbSQLServer, dbio.TypeFileS3)
		assert.NotContains(t, helpString, "copy_format: arrow")
	})

	t.Run("sql browser timeout explains named instance port", func(t *testing.T) {
		err := g.Error("unable to get instances from Sql Server Browser on host THEHOST: read udp 127.0.0.1:50533->192.168.0.1:1434: i/o timeout")
		helpString := ErrorHelper(err, dbio.TypeDbSQLServer)
		assert.Contains(t, helpString, "UDP 1434")
		assert.Contains(t, helpString, "instance TCP port")
	})

	t.Run("duckdb 2.0 hints", func(t *testing.T) {
		cases := map[string]string{
			"IO Error: Trying to read a database file with version number 999, but we can only read versions between 64 and 68.\nThe database file was created with an newer version of DuckDB.":                "Sling picks the DuckDB version from the file",
			"Binder Error: Deprecated lambda arrow (->) detected. Please transition to the new lambda syntax":                                                                                                   "lambda x: x + 1",
			"Invalid Input Error: MERGE INTO command cannot affect the same target row more than once.":                                                                                                         "duplicate primary key",
			"Not implemented Error: Only DuckLake versions 0.1 to 1.0 are supported":                                                                                                                            "migrate the DuckLake catalog",
			`Error opening "c.ducklake": file was written with a storage version greater than the latest version supported by this DuckDB instance.`:                                                            "DuckDB 1.x cannot open a DuckLake catalog that is a DuckDB file",
			"Invalid Input Error: DuckLake catalog version mismatch: catalog version is 1.1, but the extension requires version 1.0. To automatically migrate, set AUTOMATIC_MIGRATION to TRUE when attaching.": "made or migrated this DuckLake catalog",
			"cannot initialize database with storage version 7 - which is lower than what the database itself uses (69)":                                                                                        "Remove `storage_version`",
		}
		for msg, want := range cases {
			assert.Contains(t, ErrorHelper(g.Error(msg), dbio.TypeDbDuckDb), want, msg)
		}
		assert.Contains(t, ErrorHelper(g.Error("IO Error: Trying to read a database file with version number 999, but we can only read versions between 64 and 68.\nThe database file was created with an newer version of DuckDB."), dbio.TypeDbDuckDb), "storage_version: v1.5.0")
	})
}

func TestTaskDfConcurrentAccess(t *testing.T) {
	task := &TaskExecution{df: iop.NewDataflow(), StartTime: g.Ptr(time.Now())}
	last := iop.NewDataflow()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 499; i++ {
			task.setDf(iop.NewDataflow())
		}
		task.setDf(last)
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = task.Df()
			_ = task.GetCount()
			_, _ = task.GetBytes()
		}
	}()
	wg.Wait()

	assert.Same(t, last, task.Df())
}

// GetRate runs on the ticker and the task goroutines while the task ends.
// Run with -race.
func TestTaskStatusSnapshotGetRate(t *testing.T) {
	task := &TaskExecution{df: iop.NewDataflow(), StartTime: g.Ptr(time.Now().Add(-time.Minute))}

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				_, _ = task.GetRate(1)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 500 {
			task.setEndTime(time.Now())
		}
	}()
	wg.Wait()

	st := task.StatusSnapshot()
	assert.NotNil(t, st.EndTime)
	assert.Same(t, task.StartTime, st.StartTime)
}

func TestIsFullRefreshCDC(t *testing.T) {
	newTask := func(mode Mode, srcType dbio.Type, opts *CDCOptions) *TaskExecution {
		cfg := &Config{Mode: mode, ReplicationStream: &ReplicationStreamConfig{CDCOptions: opts}}
		cfg.SrcConn.Type = srcType
		return &TaskExecution{Config: cfg}
	}
	set := &CDCOptions{RunMaxEvents: g.Ptr(10)}

	t.Setenv("SLING_STATE", "LOCAL/state")
	assert.False(t, newTask(FullRefreshMode, dbio.TypeDbSQLite, &CDCOptions{}).isFullRefreshCDC())
	assert.False(t, newTask(FullRefreshMode, dbio.TypeDbPostgres, &CDCOptions{}).isFullRefreshCDC())
	assert.False(t, newTask(FullRefreshMode, dbio.TypeDbPostgres, nil).isFullRefreshCDC())
	assert.True(t, newTask(FullRefreshMode, dbio.TypeDbPostgres, set).isFullRefreshCDC())
	assert.False(t, newTask(FullRefreshMode, dbio.TypeDbSQLite, set).isFullRefreshCDC())
	assert.False(t, newTask(IncrementalMode, dbio.TypeDbPostgres, set).isFullRefreshCDC())

	t.Setenv("SLING_STATE", "")
	assert.False(t, newTask(FullRefreshMode, dbio.TypeDbPostgres, set).isFullRefreshCDC())
}

// setDf with nil keeps the dataflow. The run functions set the read result
// before they check the error.
func TestTaskSetDfKeepsDataflow(t *testing.T) {
	first := iop.NewDataflow()
	task := &TaskExecution{df: first}

	task.setDf(nil)
	assert.Same(t, first, task.Df())

	other := iop.NewDataflow()
	task.setDf(other)
	assert.Same(t, other, task.Df())
}

// ReadFromDB must return the task dataflow with the error, so the final
// status of the stream is not lost.
func TestReadFromDBMissingUpdateKey(t *testing.T) {
	t.Setenv("SLING_TEMP_DIR", t.TempDir())
	t.Setenv("SLING_STATE", "")
	t.Cleanup(connection.CloseAll)

	newConn := func(name string) connection.Connection {
		url := "sqlite://" + filepath.Join(t.TempDir(), name+".db")
		conn, err := connection.NewConnection(name, dbio.TypeDbSQLite, g.M("url", url))
		require.NoError(t, err)
		return conn
	}

	srcConn, tgtConn := newConn("RD_MISSING_KEY_SRC"), newConn("RD_MISSING_KEY_TGT")
	srcDb, err := srcConn.AsDatabase()
	require.NoError(t, err)
	_, err = srcDb.Exec("create table main.t (id integer)")
	require.NoError(t, err)

	newTask := func() *TaskExecution {
		cfg := &Config{
			Source:  Source{Conn: srcConn.Name, Stream: "main.t", UpdateKey: "updated_at", PrimaryKeyI: "id"},
			Target:  Target{Conn: tgtConn.Name, Object: "main.t"},
			Mode:    IncrementalMode,
			SrcConn: srcConn,
			TgtConn: tgtConn,
		}
		return NewTask("", cfg)
	}

	t.Run("read", func(t *testing.T) {
		task := newTask()
		require.NoError(t, task.Err)

		df, err := task.ReadFromDB(task.Config, srcDb)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "did not find update_key: updated_at")
		require.NotNil(t, df)
		assert.Same(t, task.Df(), df)
	})

	t.Run("execute", func(t *testing.T) {
		task := newTask()
		require.NoError(t, task.Err)

		err := task.Execute()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "did not find update_key: updated_at")
		assert.NotNil(t, task.Df())
		assert.Equal(t, ExecStatusError, task.StatusSnapshot().Status)
	})
}

func TestCDCTruncateSQL(t *testing.T) {
	tmplOf := func(ty dbio.Type, key string) string {
		v := strings.TrimSpace(ty.GetTemplateValue(key))
		if v == "null" {
			return ""
		}
		return v
	}

	t.Run("hard_truncate", func(t *testing.T) {
		for _, ty := range []dbio.Type{
			dbio.TypeDbPostgres, dbio.TypeDbMySQL, dbio.TypeDbMariaDB, dbio.TypeDbSnowflake,
			dbio.TypeDbSQLServer, dbio.TypeDbOracle, dbio.TypeDbRedshift, dbio.TypeDbBigQuery,
			dbio.TypeDbClickhouse, dbio.TypeDbDatabricks,
		} {
			sql := g.R(tmplOf(ty, "core.cdc_truncate"), "table", "s.t")
			assert.Equal(t, "truncate table s.t", sql, ty)
		}
		for _, ty := range []dbio.Type{
			dbio.TypeDbSQLite, dbio.TypeDbDuckDb, dbio.TypeDbMotherDuck,
			dbio.TypeDbDuckLake, dbio.TypeDbD1,
		} {
			sql := g.R(tmplOf(ty, "core.cdc_truncate"), "table", "s.t")
			assert.Equal(t, "delete from s.t", sql, ty)
		}
	})

	t.Run("soft_truncate_marks_rows_null_safe", func(t *testing.T) {
		for _, ty := range []dbio.Type{dbio.TypeDbPostgres, dbio.TypeDbMySQL, dbio.TypeDbSnowflake, dbio.TypeDbSQLite} {
			sql := g.R(tmplOf(ty, "core.cdc_truncate_soft"), "table", "s.t")
			assert.True(t, strings.HasPrefix(sql, "update s.t set "), ty)
			assert.Contains(t, sql, "_sling_synced_op = 'D'", ty)
			assert.Contains(t, sql, "coalesce(_sling_synced_op, '') != 'D'", ty)
			assert.NotContains(t, sql, "{", ty)
		}

		sql := g.R(tmplOf(dbio.TypeDbClickhouse, "core.cdc_truncate_soft"), "table", "s.t")
		assert.True(t, strings.HasPrefix(sql, "alter table s.t update "))
		assert.Contains(t, sql, "now64(6)")
		assert.Contains(t, sql, "mutations_sync = 1")
	})

	t.Run("unsupported_targets_have_no_template", func(t *testing.T) {
		for _, ty := range []dbio.Type{dbio.TypeDbProton} {
			assert.Empty(t, tmplOf(ty, "core.cdc_truncate"), ty)
			assert.Empty(t, tmplOf(ty, "core.cdc_truncate_soft"), ty)
		}
	})

	t.Run("athena_deletes_with_dml", func(t *testing.T) {
		assert.Equal(t, "delete from s.t", g.R(tmplOf(dbio.TypeDbAthena, "core.cdc_truncate"), "table", "s.t"))
		soft := g.R(tmplOf(dbio.TypeDbAthena, "core.cdc_truncate_soft"), "table", "s.t")
		assert.True(t, strings.HasPrefix(soft, "update s.t set "))
		assert.Contains(t, soft, "cast(current_timestamp as timestamp(6))")
		assert.NotContains(t, soft, "{")
	})

	t.Run("sqlite_empties_the_table", func(t *testing.T) {
		t.Setenv("SLING_TEMP_DIR", t.TempDir())
		t.Cleanup(connection.CloseAll)
		url := "sqlite://" + filepath.Join(t.TempDir(), "cdc_truncate.db")
		conn, err := connection.NewConnection("CDC_TRUNCATE_TGT", dbio.TypeDbSQLite, g.M("url", url))
		require.NoError(t, err)
		db, err := conn.AsDatabase()
		require.NoError(t, err)
		require.NoError(t, db.Connect())
		_, err = db.Exec("create table main.t (id integer, _sling_synced_at text, _sling_synced_op text)")
		require.NoError(t, err)
		_, err = db.Exec("insert into main.t values (1, null, null), (2, null, 'I')")
		require.NoError(t, err)
		table, err := database.ParseTableName("main.t", dbio.TypeDbSQLite)
		require.NoError(t, err)

		count := func(where string) (n int64) {
			data, err := db.Query("select count(*) from main.t " + where)
			require.NoError(t, err)
			return cast.ToInt64(data.Rows[0][0])
		}

		// soft delete marks the rows
		cfg := &Config{Target: Target{Options: &TargetOptions{}}}
		soft := database.MergeStrategyChangeCaptureSoft
		cfg.Target.Options.MergeStrategy = &soft
		task := &TaskExecution{}
		require.NoError(t, task.cdcEmptyTarget(context.Background(), cfg, db, table))
		assert.Equal(t, int64(2), count(""))
		assert.Equal(t, int64(2), count("where _sling_synced_op = 'D'"))

		// hard delete removes them
		hard := database.MergeStrategyChangeCapture
		cfg.Target.Options.MergeStrategy = &hard
		require.NoError(t, task.cdcEmptyTarget(context.Background(), cfg, db, table))
		assert.Equal(t, int64(0), count(""))
	})
}
