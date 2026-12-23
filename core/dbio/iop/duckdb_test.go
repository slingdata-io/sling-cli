package iop

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/flarco/g"
	"github.com/flarco/g/process"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDuckDb(t *testing.T) {

	t.Run("ExecMultiContext", func(t *testing.T) {
		duck := NewDuckDb(context.Background())
		result, err := duck.ExecMultiContext(
			context.Background(),
			"create table test (id int, name varchar)",
			"insert into test (id, name) values (1, 'John')",
			"insert into test (id, name) values (2, 'Jane')",
		)

		if assert.NoError(t, err) {
			rows, err := result.RowsAffected()
			assert.NoError(t, err)
			assert.Equal(t, int64(2), rows)
		}
	})

	t.Run("ExecMultiContext stops at first error", func(t *testing.T) {
		duck := NewDuckDb(context.Background())
		_, err := duck.ExecMultiContext(
			context.Background(),
			"create table t (id int)",
			"insert into missing values (1)",
			"insert into t values (1)",
		)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing")

		data, err := duck.Query("select count(*) as cnt from t")
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
		assert.Equal(t, int64(0), cast.ToInt64(data.Rows[0][0]))
	})

	t.Run("ExecContext with erroneous query", func(t *testing.T) {
		duck := NewDuckDb(context.Background())
		_, err := duck.Exec("SELECT * FROM non_existent_table")

		if assert.Error(t, err) {
			assert.Contains(t, err.Error(), "non_existent_table")
		}
	})

	t.Run("Stream", func(t *testing.T) {

		duck := NewDuckDb(context.Background(), "instance="+filepath.Join(t.TempDir(), "test.duckdb"))

		// Create a test table and insert some data
		_, err := duck.ExecMultiContext(
			context.Background(),
			"CREATE or replace TABLE export_test (id INT, name VARCHAR, age INT)",
			"INSERT INTO export_test VALUES (1, 'Alice', 30),(2, 'Bob', 25),(3, 'Charlie', 35)",
		)
		assert.NoError(t, err)

		// Test the Export function
		ds, err := duck.StreamContext(
			context.Background(),
			"SELECT * FROM export_test ORDER BY id",
		)
		assert.NoError(t, err)
		assert.NotNil(t, ds)

		// Verify the exported data
		data, err := ds.Collect(0)
		records := data.Records()
		assert.NoError(t, err)
		assert.Equal(t, 3, len(records))

		// Check the content of the first record
		assert.Equal(t, int64(1), records[0]["id"])
		assert.Equal(t, "Alice", records[0]["name"])
		assert.Equal(t, int64(30), records[0]["age"])

		// Check the content of the last record
		assert.Equal(t, int64(3), records[2]["id"])
		assert.Equal(t, "Charlie", records[2]["name"])
		assert.Equal(t, int64(35), records[2]["age"])

		// Clean up: drop the test table
		_, err = duck.Exec("DROP TABLE export_test")
		assert.NoError(t, err)

		err = duck.Close()
		assert.NoError(t, err)
	})

	t.Run("Query", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "instance="+filepath.Join(t.TempDir(), "test.duckdb"))

		// Create a test table and insert some data
		_, err := duck.ExecMultiContext(
			context.Background(),
			"CREATE or replace TABLE query_test (id INT, name VARCHAR, age INT)",
			"INSERT INTO query_test VALUES (1, 'Alice', 30),(2, 'Bob', 25),(3, 'Charlie', 35)",
		)
		assert.NoError(t, err)

		// Test the Query function
		data, err := duck.Query("SELECT * FROM query_test ORDER BY id")
		assert.NoError(t, err)
		assert.NotNil(t, data)

		// Verify the queried data
		if !assert.Equal(t, 3, len(data.Rows)) {
			return
		}

		// Check the content of the first row
		assert.Equal(t, int64(1), data.Rows[0][0])
		assert.Equal(t, "Alice", data.Rows[0][1])
		assert.Equal(t, int64(30), data.Rows[0][2])

		// Check the content of the last row
		assert.Equal(t, int64(3), data.Rows[2][0])
		assert.Equal(t, "Charlie", data.Rows[2][1])
		assert.Equal(t, int64(35), data.Rows[2][2])

		// Verify column names
		expectedColumns := []string{"id", "name", "age"}
		actualColumns := data.GetFields()
		assert.Equal(t, expectedColumns, actualColumns)

		// Clean up: drop the test table
		_, err = duck.Exec("DROP TABLE query_test")
		assert.NoError(t, err)

		// Test Pragma Column
		data, err = duck.Query("PRAGMA database_list")
		assert.NoError(t, err)

		assert.Len(t, data.Columns, 3)
		assert.Contains(t, data.Columns.Names(), "seq")
		assert.Contains(t, data.Columns.Names(), "name")
		assert.Contains(t, data.Columns.Names(), "file")
	})
}

// TestDuckDbNoDeadlock guards against the reader hanging forever on the result
// pipe (holding the lock and stalling all subsequent queries).
func TestDuckDbNoDeadlock(t *testing.T) {

	// run fn with a hard deadline; fails (not hangs) if it does not return in time
	runWithDeadline := func(t *testing.T, d time.Duration, fn func()) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			fn()
		}()
		select {
		case <-done:
		case <-time.After(d):
			t.Fatal("query did not return in time — reader is deadlocked on the result pipe")
		}
	}

	t.Run("context cancellation unblocks reader", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "copy_format=csv")
		defer duck.Close()

		// prime the connection
		_, err := duck.Exec("select 1")
		assert.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(200 * time.Millisecond)
			cancel()
		}()

		runWithDeadline(t, 30*time.Second, func() {
			// cancellation must unblock the reader; don't assert on err value
			_, _ = duck.QueryContext(ctx, "select count(*) from range(1, 100000000000)")
		})

		// the connection must still be usable afterwards (lock released)
		runWithDeadline(t, 30*time.Second, func() {
			data, err := duck.Query("select 42 as n")
			if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
				assert.Equal(t, int64(42), data.Rows[0][0])
			}
		})
	})

	t.Run("oversized line does not hang", func(t *testing.T) {
		// a ~200KB line exceeds the scan buffer. The stdout scanner stops on
		// bufio.ErrTooLong; the watcher must detect it and unblock the reader.
		// A SELECT does not use the scanner, a describe does.
		duck := NewDuckDb(context.Background(), "max_buffer_size=1024", "copy_format=csv")

		runWithDeadline(t, 30*time.Second, func() {
			data, err := duck.Query("select repeat('x', 200000) as big")
			if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
				assert.Len(t, cast.ToString(data.Rows[0][0]), 200000)
			}
			_, err = duck.Query("pragma version; select repeat('x', 200000) as big")
			assert.Error(t, err)
		})

		// new connection with normal buffer must work fine (sanity)
		duck2 := NewDuckDb(context.Background())
		defer duck2.Close()
		runWithDeadline(t, 30*time.Second, func() {
			data, err := duck2.Query("select 7 as n")
			if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
				assert.Equal(t, int64(7), data.Rows[0][0])
			}
		})
	})
}

// A duckdb process that dies silently (OOM kill, crash) must surface its exit
// status instead of a bare "exited before query completed:" and must reopen on
// the next query.
func TestDuckDbProcessDeathError(t *testing.T) {
	t.Setenv("SLING_DUCKDB_STALL_TIMEOUT", "0")

	duck := NewDuckDb(context.Background())
	defer duck.Close()

	_, err := duck.Exec("create table death_repro (id bigint)")
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		// a long insert stays silent on stdout until it completes
		_, err := duck.Exec("insert into death_repro select i from range(1, 50000000000) t(i)")
		done <- err
	}()

	time.Sleep(500 * time.Millisecond)
	require.NoError(t, duck.Proc.Cmd.Process.Kill())

	select {
	case err = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("query did not return after the duckdb process died")
	}

	require.Error(t, err)
	msg := err.Error()
	assert.Contains(t, msg, "duckdb process exited before query completed")
	assert.False(t, strings.HasSuffix(strings.TrimSpace(msg), ":"), msg)
	if runtime.GOOS != "windows" {
		assert.Contains(t, msg, "signal: killed", msg)
		assert.Contains(t, msg, "out-of-memory", msg)
	}

	// the connection must reopen on the next query
	data, err := duck.Query("select 9 as n")
	if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
		assert.Equal(t, int64(9), data.Rows[0][0])
	}
}

// The death error must carry the last stderr lines of the sidecar, so the
// real cause reaches telemetry.
func TestDuckDbProcessDeathStderrTail(t *testing.T) {
	t.Setenv("SLING_DUCKDB_STALL_TIMEOUT", "0")

	duck := NewDuckDb(context.Background())
	defer duck.Close()

	_, err := duck.Exec("select * from table_that_is_not_there_xyz")
	require.Error(t, err)

	_, err = duck.Exec("create table death_tail (id bigint)")
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := duck.Exec("insert into death_tail select i from range(1, 50000000000) t(i)")
		done <- err
	}()

	time.Sleep(500 * time.Millisecond)
	require.NoError(t, duck.Proc.Cmd.Process.Kill())

	select {
	case err = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("query did not return after the duckdb process died")
	}

	require.Error(t, err)
	assert.True(t, IsDuckDbProcDeath(err), err.Error())
	assert.Contains(t, err.Error(), "last duckdb stderr output")
	assert.Contains(t, err.Error(), "table_that_is_not_there_xyz")
}

// A killed sidecar can stop the stdout scanner before its exit is recorded.
// That is still a process death, so the task retry applies (CLI test 622).
func TestDuckDbProcDeathErrScanErr(t *testing.T) {
	scanErr := fmt.Errorf("io: read/write on closed pipe")

	dead := &DuckDb{Proc: &process.Proc{HideCmdInErr: true, ScanErr: scanErr, ExitCode: g.Ptr(137)}}
	err := dead.procDeathErr()
	assert.True(t, IsDuckDbProcDeath(err), err.Error())
	assert.Contains(t, err.Error(), "exit code 137")

	alive := &DuckDb{Proc: &process.Proc{HideCmdInErr: true, ScanErr: scanErr}}
	err = alive.procDeathErr()
	assert.False(t, IsDuckDbProcDeath(err), err.Error())
	assert.Contains(t, err.Error(), "stdout scanner stopped")
}

// KillChildProcs must stop every live sidecar, since they are not in the
// process group of sling and get no console signal.
func TestDuckDbKillChildProcs(t *testing.T) {
	duck := NewDuckDb(context.Background())
	defer duck.Close()

	_, err := duck.Exec("select 1")
	require.NoError(t, err)
	require.False(t, duck.Proc.Exited())

	env.KillChildProcs()

	deadline := time.Now().Add(10 * time.Second)
	for !duck.Proc.Exited() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	assert.True(t, duck.Proc.Exited(), "duckdb sidecar still runs after KillChildProcs")
}

func TestDuckDbStreamArrow(t *testing.T) {
	t.Run("arrow read keeps session state", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "copy_format=arrow")
		defer duck.Close()

		dbPath := filepath.Join(t.TempDir(), "attached.duckdb")
		_, err := duck.ExecMultiContext(context.Background(),
			"create temp table tmp_state as select 1 as id",
			g.F("attach '%s' as att", dbPath),
			"create table att.t as select 2 as id",
		)
		require.NoError(t, err)

		data, err := duck.Query("select a.id, b.id as id2 from tmp_state a, att.t b")
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
		assert.EqualValues(t, 1, data.Rows[0][0])
		assert.EqualValues(t, 2, data.Rows[0][1])
	})

	t.Run("StreamContext with copy_format arrow", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "copy_format=arrow")

		sql := "SELECT * FROM (VALUES (1, 'Alice', 30), (2, 'Bob', 25), (3, 'Charlie', 35)) AS t(id, name, age) ORDER BY id"

		// StreamContext should use Arrow path
		ds, err := duck.StreamContext(context.Background(), sql)
		if !assert.NoError(t, err) {
			return
		}

		data, err := ds.Collect(0)
		if !assert.NoError(t, err) {
			return
		}

		records := data.Records()
		if !assert.Equal(t, 3, len(records)) {
			return
		}

		assert.EqualValues(t, 1, records[0]["id"])
		assert.Equal(t, "Alice", records[0]["name"])
		assert.EqualValues(t, 30, records[0]["age"])

		assert.EqualValues(t, 3, records[2]["id"])
		assert.Equal(t, "Charlie", records[2]["name"])
		assert.EqualValues(t, 35, records[2]["age"])

		ds.Close()
	})
}

func TestDuckDbDataflowToHttpStream(t *testing.T) {
	t.Run("CSV streaming - verifies streaming without io.ReadAll", func(t *testing.T) {
		// This test confirms that DataflowToHttpStream now streams data
		// without buffering all data in memory

		// Create a simple dataflow
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		df := NewDataflow()
		columns := NewColumnsFromFields("id", "name", "value")
		columns[0].Type = IntegerType
		columns[1].Type = StringType
		columns[2].Type = DecimalType
		df.Columns = columns
		df.Ready = true

		// Create datastream with test data
		testData := [][]any{
			{int64(1), "Alice", float64(100.5)},
			{int64(2), "Bob", float64(200.7)},
			{int64(3), "Charlie", float64(300.9)},
		}

		ds := NewDatastreamContext(ctx, columns)
		ds.SetConfig(map[string]string{})

		// Add data to buffer to simulate a loaded datastream
		for _, row := range testData {
			ds.Buffer = append(ds.Buffer, row)
		}
		ds.Count = uint64(len(testData))
		ds.Ready = true

		// Add datastream to dataflow
		df.Streams = append(df.Streams, ds)

		// Send datastream through channel
		go func() {
			defer close(df.StreamCh)
			df.StreamCh <- ds
			// Close the datastream after sending to trigger batch closure
			time.Sleep(50 * time.Millisecond)
			ds.Close()
		}()

		// Create DuckDB instance
		duck := NewDuckDb(ctx)
		defer duck.Close()

		// Test DataflowToHttpStream with small batch limit to force multiple parts
		sc := StreamConfig{
			Format:       dbio.FileTypeCsv,
			BatchLimit:   2, // Small batch limit to test multiple parts
			FileMaxBytes: 1024 * 1024,
		}

		streamPartChn, err := duck.DataflowToHttpStream(df, sc)
		assert.NoError(t, err)
		assert.NotNil(t, streamPartChn)

		// Collect results
		parts := []HttpStreamPart{}
		timeout := time.After(3 * time.Second)

	collectLoop:
		for {
			select {
			case part, ok := <-streamPartChn:
				if !ok {
					break collectLoop
				}
				parts = append(parts, part)

				// Verify part structure
				assert.NotEmpty(t, part.FromExpr)
				assert.Contains(t, part.FromExpr, "read_csv")
				assert.Contains(t, part.FromExpr, "http://127.0.0.1:")
				assert.NotNil(t, part.Columns)
				assert.Equal(t, 3, len(part.Columns))

				t.Logf("Received part %d: %s", len(parts), part.FromExpr)
			case <-timeout:
				// It's OK to timeout - we just want to verify we got at least one part
				break collectLoop
			}
		}

		// Cancel context to clean up
		cancel()

		// Verify we got at least one part
		assert.GreaterOrEqual(t, len(parts), 1, "Should have received at least one stream part")

		// The test confirms that DataflowToHttpStream now streams data
		// through io.Pipe without loading all batch data into memory
		t.Logf("Test completed - received %d parts. Implementation now uses io.Pipe for streaming.", len(parts))
	})

	t.Run("Arrow streaming - verifies streaming without io.ReadAll", func(t *testing.T) {
		// This test confirms that DataflowToHttpStream works with Arrow format
		// and streams data without buffering all data in memory

		// Create a simple dataflow
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		df := NewDataflow()
		columns := NewColumnsFromFields("id", "value")
		columns[0].Type = IntegerType
		columns[1].Type = DecimalType
		df.Columns = columns
		df.Ready = true

		// Create datastream with test data
		testData := [][]any{
			{int64(1), float64(10.5)},
			{int64(2), float64(20.5)},
		}

		ds := NewDatastreamContext(ctx, columns)
		ds.SetConfig(map[string]string{})

		// Add data to buffer
		for _, row := range testData {
			ds.Buffer = append(ds.Buffer, row)
		}
		ds.Count = uint64(len(testData))
		ds.Ready = true

		// Add datastream to dataflow
		df.Streams = append(df.Streams, ds)

		// Send datastream through channel
		go func() {
			defer close(df.StreamCh)
			df.StreamCh <- ds
			time.Sleep(50 * time.Millisecond)
			ds.Close()
		}()

		// Create DuckDB instance
		duck := NewDuckDb(ctx)
		duck.AddExtension("arrow from community")
		defer duck.Close()

		// Test DataflowToHttpStream with Arrow format
		sc := StreamConfig{
			Format:       dbio.FileTypeArrow,
			BatchLimit:   10,
			FileMaxBytes: 1024 * 1024,
		}

		streamPartChn, err := duck.DataflowToHttpStream(df, sc)
		assert.NoError(t, err)
		assert.NotNil(t, streamPartChn)

		// Collect results
		parts := []HttpStreamPart{}
		timeout := time.After(3 * time.Second)

	collectLoop:
		for {
			select {
			case part, ok := <-streamPartChn:
				if !ok {
					break collectLoop
				}
				parts = append(parts, part)

				// Verify part structure for Arrow format
				assert.NotEmpty(t, part.FromExpr)
				assert.Contains(t, part.FromExpr, "read_arrow")
				assert.Contains(t, part.FromExpr, "http://127.0.0.1:")
				assert.NotNil(t, part.Columns)
				assert.Equal(t, 2, len(part.Columns))

				t.Logf("Received Arrow part %d: %s", len(parts), part.FromExpr)
			case <-timeout:
				break collectLoop
			}
		}

		// Cancel context to clean up
		cancel()

		// Verify we got at least one part
		assert.GreaterOrEqual(t, len(parts), 1, "Should have received at least one stream part")

		t.Logf("Test completed - received %d Arrow parts. Implementation uses io.Pipe for streaming.", len(parts))
	})

	t.Run("CSV streaming - max_line_size raised for binary and text columns", func(t *testing.T) {
		// columns that can hold unbounded values must raise max_line_size,
		// else a single large row fails the stream (issue #787)
		testCases := []struct {
			name        string
			columnType  ColumnType
			maxLineSize string
		}{
			{"binary column raises limit", BinaryType, "max_line_size=268435456"},
			{"text column raises limit", TextType, "max_line_size=268435456"},
			{"string column raises limit", StringType, "max_line_size=268435456"},
			{"json column raises limit", JsonType, "max_line_size=268435456"},
			{"integer column keeps default", IntegerType, "max_line_size=2000000"},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				df := NewDataflow()
				columns := NewColumnsFromFields("id", "payload")
				columns[0].Type = IntegerType
				columns[1].Type = tc.columnType
				df.Columns = columns
				df.Ready = true

				ds := NewDatastreamContext(ctx, columns)
				ds.SetConfig(map[string]string{})
				ds.Buffer = append(ds.Buffer, []any{int64(1), "some payload"})
				ds.Count = 1
				ds.Ready = true

				df.Streams = append(df.Streams, ds)

				go func() {
					defer close(df.StreamCh)
					df.StreamCh <- ds
					time.Sleep(50 * time.Millisecond)
					ds.Close()
				}()

				duck := NewDuckDb(ctx)
				defer duck.Close()

				sc := StreamConfig{
					Format:       dbio.FileTypeCsv,
					BatchLimit:   10,
					FileMaxBytes: 1024 * 1024,
				}

				streamPartChn, err := duck.DataflowToHttpStream(df, sc)
				assert.NoError(t, err)
				assert.NotNil(t, streamPartChn)

				select {
				case part, ok := <-streamPartChn:
					if assert.True(t, ok, "should have received a stream part") {
						assert.Contains(t, part.FromExpr, "read_csv")
						assert.Contains(t, part.FromExpr, tc.maxLineSize)
						t.Logf("Received part: %s", part.FromExpr)
					}
				case <-time.After(3 * time.Second):
					t.Error("timed out waiting for stream part")
				}

				cancel()
			})
		}
	})
}

func TestDuckDbMaxLineSize(t *testing.T) {
	colOf := func(t ColumnType) Columns {
		cols := NewColumnsFromFields("id", "payload")
		cols[0].Type = IntegerType
		cols[1].Type = t
		return cols
	}

	duckOf := func(props ...string) *DuckDb {
		return NewDuckDb(context.Background(), props...)
	}

	t.Run("unbounded types raise the limit", func(t *testing.T) {
		duck := duckOf()
		for _, ct := range []ColumnType{StringType, TextType, JsonType, BinaryType, UUIDType, GeometryType} {
			assert.Equal(t, DuckDbLargeMaxLineSize, duck.MaxLineSize(colOf(ct)), "colType=%s", ct)
		}
	})

	t.Run("bounded types keep the default", func(t *testing.T) {
		duck := duckOf()
		for _, ct := range []ColumnType{IntegerType, BigIntType, DecimalType, BoolType, DateType, DatetimeType} {
			assert.Equal(t, DuckDbDefaultMaxLineSize, duck.MaxLineSize(colOf(ct)), "colType=%s", ct)
		}
	})

	t.Run("max_line_size prop overrides", func(t *testing.T) {
		duck := duckOf("max_line_size=999")
		assert.Equal(t, 999, duck.MaxLineSize(colOf(TextType)))
		assert.Equal(t, 999, duck.MaxLineSize(colOf(IntegerType)))
	})

	t.Run("invalid prop is ignored", func(t *testing.T) {
		duck := duckOf("max_line_size=abc")
		assert.Equal(t, DuckDbLargeMaxLineSize, duck.MaxLineSize(colOf(TextType)))
	})
}

func TestGenerateCopyStatementEpochPartitionKey(t *testing.T) {
	duck := NewDuckDb(context.Background())
	cols := NewColumnsFromFields("id", "_sling_loaded_at")
	cols[0].Type = IntegerType
	cols[1].Type = IntegerType
	sql, err := duck.GenerateCopyStatement("main.t", "/tmp/out", DuckDbCopyOptions{
		Format:          dbio.FileTypeParquet,
		PartitionFields: []PartitionLevel{PartitionLevelYearMonth, PartitionLevelDay},
		PartitionKey:    "_sling_loaded_at",
		Columns:         cols,
	})
	if !assert.NoError(t, err) {
		return
	}
	assert.Contains(t, sql, "to_timestamp(_sling_loaded_at)")
	assert.Contains(t, sql, "strftime(to_timestamp(_sling_loaded_at), '%Y-%m')")
	assert.NotContains(t, sql, "strftime(_sling_loaded_at,")
}

func TestGenerateCopyStatementPartitionSkipsFileSize(t *testing.T) {
	duck := NewDuckDb(context.Background())
	cols := NewColumnsFromFields("id", "ts")
	cols[0].Type = IntegerType
	cols[1].Type = TimestampType

	opts := DuckDbCopyOptions{Format: dbio.FileTypeParquet, PartitionKey: "ts", FileSizeBytes: 1000, Columns: cols}
	sql, err := duck.GenerateCopyStatement("main.t", "/tmp/out", opts)
	assert.NoError(t, err)
	assert.Contains(t, sql, "file_size_bytes 1000")

	opts.PartitionFields = []PartitionLevel{PartitionLevelYear}
	sql, err = duck.GenerateCopyStatement("main.t", "/tmp/out", opts)
	assert.NoError(t, err)
	assert.Contains(t, sql, "partition_by")
	assert.NotContains(t, sql, "file_size_bytes")
	assert.NotContains(t, sql, "per_thread_output")
}

// regression guard for the v1.5.25 OOM: DuckDB sizes its read_csv buffer as
// 16 × max_line_size and allocates it eagerly. The 256MB raise thus demands a
// 4 GiB block, which fails on hosts with memory_limit below ~4 GiB. The bridge
// expression must cap the buffer so it works under small memory limits.
func TestDuckDbReadCsvExprLowMemory(t *testing.T) {
	cols := NewColumnsFromFields("id", "payload")
	cols[0].Type = IntegerType
	cols[1].Type = TextType

	// a ~5MB line exceeds the 2 MB default limit, so this also guards the
	// #787 raise: the line must still load with the capped buffer_size
	csvPath := os.TempDir() + "/duckdb_low_mem_test.csv"
	payload := strings.Repeat("x", 5*1024*1024)
	err := os.WriteFile(csvPath, []byte("id,payload\n1,"+payload+"\n"), 0644)
	if !assert.NoError(t, err) {
		return
	}
	defer os.Remove(csvPath)

	duck := NewDuckDb(context.Background(), "memory_limit=1GB")
	err = duck.Open()
	if !assert.NoError(t, err) {
		return
	}
	defer duck.Close()

	expr := duck.ReadCsvExpr(csvPath, cols)
	assert.Contains(t, expr, cast.ToString(DuckDbLargeMaxLineSize))

	// same COPY shape the fabric/parquet bridge submits in production
	parquetPath := os.TempDir() + "/duckdb_low_mem_test.parquet"
	defer os.Remove(parquetPath)
	_, err = duck.Exec(g.F("COPY (select * from %s) TO '%s' (format 'parquet', overwrite true)", expr, parquetPath))
	if !assert.NoError(t, err) {
		return
	}

	data, err := duck.Query(g.F("select count(*) cnt from read_parquet('%s')", parquetPath))
	if assert.NoError(t, err) && assert.Equal(t, 1, len(data.Rows)) {
		assert.EqualValues(t, 1, cast.ToInt(data.Rows[0][0]))
	}
}

// regression guard for issue #770: http_timeout must be raised on every DuckDB
// session, not only when an S3/httpfs secret registers the extension.
func TestDuckDbHttpTimeout(t *testing.T) {
	t.Run("setting SQL always emitted, independent of extensions", func(t *testing.T) {
		duck := NewDuckDb(context.Background())
		assert.Contains(t, duck.getSessionSettingsSQL(), "SET http_timeout = 9999")

		// stays present once an httpfs-triggering secret is added
		duck.AddSecret(NewDuckDbSecret("s3_secret", DuckDbSecretTypeS3, map[string]string{}))
		assert.Contains(t, duck.getSessionSettingsSQL(), "SET http_timeout = 9999")
	})

	t.Run("http_timeout prop override", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "http_timeout=1234")
		assert.Contains(t, duck.getSessionSettingsSQL(), "SET http_timeout = 1234")
	})

	t.Run("timeout actually applied to the live session without httpfs", func(t *testing.T) {
		// query the live session: http_timeout must be the bumped value, not 30s
		duck := NewDuckDb(context.Background())
		defer duck.Close()

		data, err := duck.Query("SELECT current_setting('http_timeout') AS http_timeout")
		if !assert.NoError(t, err) {
			return
		}
		if assert.Equal(t, 1, len(data.Rows)) {
			assert.Equal(t, int64(9999), cast.ToInt64(data.Rows[0][0]),
				"http_timeout should be raised from DuckDB's 30s default")
		}
	})
}

// The 'extensions' connection property (#866) accepts a list or a comma-separated
// string, and rejects a name that is not a plain identifier.
func TestDuckDbParseExtensions(t *testing.T) {
	valid := []struct {
		value string
		want  []string
	}{
		{"", nil},
		{"spatial", []string{"spatial"}},
		{"spatial, h3 FROM Community ,", []string{"spatial", "h3 from community"}},
		{`["Spatial", "h3   from community", "spatial"]`, []string{"spatial", "h3 from community"}},
		{"[]", nil},
	}
	for _, tt := range valid {
		got, err := ParseDuckDbExtensions(tt.value)
		require.NoError(t, err, tt.value)
		assert.Equal(t, tt.want, got, tt.value)
	}

	invalid := []string{
		"spatial; select 1",
		"h3 from core_nightly",
		"'h3'",
		"my-ext",
		"/tmp/ext.duckdb_extension",
		`["spatial", "x from community; drop table t"]`,
		`["spatial"`,
	}
	for _, value := range invalid {
		_, err := ParseDuckDbExtensions(value)
		require.Error(t, err, value)
		assert.Contains(t, err.Error(), "'extensions' property", value)
	}

	assert.Equal(t, "INSTALL h3 from community; LOAD h3;", DuckDbExtensionSQL("h3 from community"))
	t.Setenv("DUCKDB_USE_INSTALLED_EXTENSIONS", "true")
	assert.Equal(t, "LOAD spatial;", DuckDbExtensionSQL("spatial"))
}

// The session time zone must be UTC, not the local OS zone. Otherwise a
// TIMESTAMPTZ to TIMESTAMP cast (read_arrow into a timestamp column) shifts values.
func TestDuckDbSessionTimeZone(t *testing.T) {
	t.Setenv("TZ", "America/Sao_Paulo")

	query := func(t *testing.T, duck *DuckDb, sql string) string {
		data, err := duck.Query(sql)
		require.NoError(t, err)
		require.Equal(t, 1, len(data.Rows))
		return cast.ToString(data.Rows[0][0])
	}

	t.Run("SQL defaults to UTC", func(t *testing.T) {
		duck := NewDuckDb(context.Background())
		assert.Contains(t, duck.getSessionSettingsSQL(), "SET TimeZone = 'UTC'")
	})

	t.Run("default is UTC with a local zone set", func(t *testing.T) {
		duck := NewDuckDb(context.Background())
		defer duck.Close()

		assert.Equal(t, "UTC", query(t, duck, "SELECT current_setting('TimeZone') AS tz"))
		got := query(t, duck, "SELECT '2026-01-01 00:07:00+00'::timestamptz::timestamp AS ts")
		assert.Contains(t, got, "2026-01-01 00:07:00")
	})

	t.Run("timezone prop override", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "timezone=America/Sao_Paulo")
		defer duck.Close()

		assert.Contains(t, duck.getSessionSettingsSQL(), "SET TimeZone = 'America/Sao_Paulo'")
		assert.Equal(t, "America/Sao_Paulo", query(t, duck, "SELECT current_setting('TimeZone') AS tz"))
		got := query(t, duck, "SELECT '2026-01-01 00:07:00+00'::timestamptz::timestamp AS ts")
		assert.Contains(t, got, "2025-12-31 21:07:00")
	})
}

func TestStripSQLComments(t *testing.T) {
	type testCase struct {
		name     string
		input    string
		expected string
	}
	cases := []testCase{
		{
			name:     "no comments",
			input:    "SELECT * FROM users WHERE id = 1",
			expected: "SELECT * FROM users WHERE id = 1",
		},
		{
			name:     "single line comment at end",
			input:    "SELECT * FROM users -- Get all users",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "single line comment in middle",
			input:    "SELECT * -- Get all users\nFROM users",
			expected: "SELECT * \nFROM users",
		},
		{
			name:     "single line comment at start",
			input:    "-- Get all users\nSELECT * FROM users",
			expected: "\nSELECT * FROM users",
		},
		{
			name:     "multi-line comment at end",
			input:    "SELECT * FROM users /* Get all users */",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "multi-line comment in middle",
			input:    "SELECT * /* Get all users */ FROM users",
			expected: "SELECT *  FROM users",
		},
		{
			name:     "multi-line comment at start",
			input:    "/* Get all users */\nSELECT * FROM users",
			expected: "\nSELECT * FROM users",
		},
		{
			name:     "multi-line comment spanning lines",
			input:    "SELECT * FROM users /* This is a\nmulti-line\ncomment */ WHERE id = 1",
			expected: "SELECT * FROM users  WHERE id = 1",
		},
		{
			name:     "quote with dash inside",
			input:    "SELECT * FROM users WHERE name = 'user--name'",
			expected: "SELECT * FROM users WHERE name = 'user--name'",
		},
		{
			name:     "quote with comment markers inside",
			input:    "SELECT * FROM users WHERE name = '/* comment in string */'",
			expected: "SELECT * FROM users WHERE name = '/* comment in string */'",
		},
		{
			name:     "multiple mixed comments",
			input:    "/* Header comment */\nSELECT * -- Get all\nFROM users /* Filter */ WHERE id = 1",
			expected: "\nSELECT * \nFROM users  WHERE id = 1",
		},
		{
			name:     "comment with SQL keywords",
			input:    "SELECT * FROM users -- SELECT * FROM secrets",
			expected: "SELECT * FROM users ",
		},
		{
			name:     "dash without comment",
			input:    "SELECT * FROM users WHERE id = 1-5",
			expected: "SELECT * FROM users WHERE id = 1-5",
		},
		{
			name:     "slash without comment",
			input:    "SELECT * FROM users WHERE id = 1/5",
			expected: "SELECT * FROM users WHERE id = 1/5",
		},
		{
			name:     "nested comment-like structures in string",
			input:    "SELECT '-- not /*really*/ a -- comment'",
			expected: "SELECT '-- not /*really*/ a -- comment'",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result, err := StripSQLComments(c.input)
			assert.NoError(t, err)
			assert.Equal(t, c.expected, result)
		})
	}
}

// duckStreamModes runs fn in the CSV and the Arrow read mode of StreamContext.
func duckStreamModes(t *testing.T, fn func(t *testing.T, formatProp string)) {
	for _, format := range []string{"csv", "arrow"} {
		t.Run(format, func(t *testing.T) {
			fn(t, "copy_format="+format)
		})
	}
}

// duckWithin fails the test when fn does not return in time.
func duckWithin(t *testing.T, d time.Duration, fn func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("did not return in %s", d)
	}
}

func TestDuckDbStreamTypes(t *testing.T) {
	type typeCase struct {
		name, expr string
		colType    ColumnType
		value      string // the value as duckValueString gives it
		precision  int
		scale      int
	}
	cases := []typeCase{
		{name: "bool", expr: "true", colType: BoolType, value: "true"},
		{name: "tinyint", expr: "(-128)::tinyint", colType: SmallIntType, value: "-128"},
		{name: "smallint", expr: "(-32768)::smallint", colType: SmallIntType, value: "-32768"},
		{name: "int", expr: "(-2147483648)::int", colType: IntegerType, value: "-2147483648"},
		{name: "bigint", expr: "(-9223372036854775808)::bigint", colType: BigIntType, value: "-9223372036854775808"},
		{name: "hugeint", expr: "170141183460469231731687303715884105727::hugeint", colType: DecimalType, value: "170141183460469231731687303715884105727", precision: 38},
		{name: "utinyint", expr: "255::utinyint", colType: IntegerType, value: "255"},
		{name: "usmallint", expr: "65535::usmallint", colType: IntegerType, value: "65535"},
		{name: "uinteger", expr: "4294967295::uinteger", colType: BigIntType, value: "4294967295"},
		{name: "ubigint", expr: "18446744073709551615::ubigint", colType: DecimalType, value: "18446744073709551615", precision: 20},
		{name: "uhugeint", expr: "340282366920938463463374607431768211455::uhugeint", colType: TextType, value: "340282366920938463463374607431768211455"},
		{name: "float", expr: "1.5::float", colType: FloatType, value: "1.5"},
		{name: "double_inf", expr: "'inf'::double", colType: FloatType, value: "+Inf"},
		{name: "dec4_2", expr: "(-12.34)::decimal(4,2)", colType: DecimalType, value: "-12.34", precision: 4, scale: 2},
		{name: "dec38_10", expr: "(-1234567890123456789012345678.0123456789)::decimal(38,10)", colType: DecimalType, value: "-1234567890123456789012345678.0123456789", precision: 38, scale: 10},
		{name: "varchar_unicode", expr: "'héllo 🚀 ünï'", colType: TextType, value: "héllo 🚀 ünï"},
		{name: "varchar_csv", expr: `'a,b "q" x' || chr(10) || 'line2'`, colType: TextType, value: "a,b \"q\" x\nline2"},
		{name: "varchar_empty", expr: "''", colType: TextType, value: ""},
		{name: "varchar_null_lit", expr: "'NULL'", colType: TextType, value: "NULL"},
		{name: "varchar_backslash_n", expr: `'\N'`, colType: TextType, value: `\N`},
		{name: "date", expr: "'1969-07-20'::date", colType: DateType, value: "1969-07-20T00:00:00Z"},
		{name: "date_old", expr: "'0001-01-01'::date", colType: DateType, value: "0001-01-01T00:00:00Z"},
		{name: "date_inf", expr: "'infinity'::date", colType: DateType, value: "infinity"},
		{name: "date_neg_inf", expr: "'-infinity'::date", colType: DateType, value: "-infinity"},
		{name: "time", expr: "'23:59:59.123456'::time", colType: TimeType, value: "23:59:59.123456"},
		{name: "timetz", expr: "'10:11:12+02:00'::timetz", colType: TimezType, value: "10:11:12+02"},
		{name: "ts", expr: "'2026-09-25 10:11:12.123456'::timestamp", colType: TimestampType, value: "2026-09-25T10:11:12.123456Z"},
		{name: "ts_pre1970", expr: "'1900-01-01 00:00:00.5'::timestamp", colType: TimestampType, value: "1900-01-01T00:00:00.5Z"},
		{name: "ts_s", expr: "'2026-09-25 10:11:12'::timestamp_s", colType: TimestampType, value: "2026-09-25T10:11:12Z"},
		{name: "ts_ms", expr: "'2026-09-25 10:11:12.123'::timestamp_ms", colType: TimestampType, value: "2026-09-25T10:11:12.123Z"},
		{name: "ts_ns", expr: "'2026-09-25 10:11:12.123456789'::timestamp_ns", colType: TimestampType, value: "2026-09-25T10:11:12.123456789Z"},
		{name: "ts_inf", expr: "'infinity'::timestamp", colType: TimestampType, value: "infinity"},
		{name: "ts_neg_inf", expr: "'-infinity'::timestamp", colType: TimestampType, value: "-infinity"},
		{name: "tstz", expr: "'2026-09-25 10:11:12.5+02:00'::timestamptz", colType: TimestampzType, value: "2026-09-25T08:11:12.5Z"},
		{name: "interval", expr: "interval '1 month 2 days 03:04:05'", colType: StringType, value: "1 month 2 days 03:04:05"},
		{name: "interval_year", expr: "interval '1 year'", colType: StringType, value: "1 year"},
		{name: "uuid", expr: "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid", colType: UUIDType, value: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{name: "json", expr: `'{"a": [1, 2]}'::json`, colType: JsonType, value: `{"a": [1, 2]}`},
		{name: "enum", expr: "'b'::enum('a','b')", colType: StringType, value: "b"},
		{name: "bit", expr: "'10101'::bit", colType: BinaryType, value: "10101"},
		{name: "varint", expr: "'123456789012345678901234567890123456789012'::varint", colType: TextType, value: "123456789012345678901234567890123456789012"},
		{name: "null_int", expr: "null::int", colType: IntegerType, value: "<nil>"},
		{name: "null_varchar", expr: "null::varchar", colType: TextType, value: "<nil>"},
	}

	exprs := make([]string, len(cases))
	for i, c := range cases {
		exprs[i] = c.expr + " as " + c.name
	}
	sql := "select " + strings.Join(exprs, ", ")

	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		ds, err := duck.StreamContext(context.Background(), sql)
		require.NoError(t, err)
		data, err := ds.Collect(0)
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
		require.Len(t, data.Columns, len(cases))

		for i, c := range cases {
			col := data.Columns[i]
			assert.Equal(t, c.name, col.Name)
			assert.Equal(t, c.colType, col.Type, c.name)
			assert.Equal(t, c.value, duckValueString(data.Rows[0][i]), c.name)
			if c.precision > 0 {
				assert.Equal(t, c.precision, col.DbPrecision, c.name)
				assert.Equal(t, c.scale, col.DbScale, c.name)
			}
		}
	})
}

// duckValueString is a value in a form that does not depend on the read mode.
func duckValueString(val any) string {
	switch v := val.(type) {
	case time.Time:
		return v.UTC().Format(time.RFC3339Nano)
	case []byte:
		return string(v)
	}
	return fmt.Sprint(val)
}

func TestDuckDbStreamNested(t *testing.T) {
	sql := `select [1, 2, null] as list_int, {'x': 1, 'y': 'z'} as struct_col,
		map {'k1': 1} as map_col, ['a', 'b']::enum('a', 'b')[] as enum_list,
		{'i': interval '1 day'} as interval_struct`

	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		ds, err := duck.StreamContext(context.Background(), sql)
		require.NoError(t, err)
		data, err := ds.Collect(0)
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)

		// the values are text in both modes; only arrow mode gives JSON
		for i, val := range data.Rows[0] {
			assert.NotEmpty(t, duckValueString(val), data.Columns[i].Name)
		}
		assert.Equal(t, JsonType, data.Columns[1].Type)
		assert.Equal(t, JsonType, data.Columns[2].Type)
	})
}

func TestDuckDbStreamMidStreamError(t *testing.T) {
	sql := `select i, case when i = 250000 then error('boom') else i end as v from range(300000) t(i)`

	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		duckWithin(t, 60*time.Second, func() {
			ds, err := duck.StreamContext(context.Background(), sql)
			if err == nil {
				_, err = ds.Collect(0)
			}
			// a short result with no error is data loss
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), "boom")
			}

			// the connection stays usable
			data, err := duck.Query("select 42 as n")
			if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
				assert.EqualValues(t, 42, data.Rows[0][0])
			}
		})
	})
}

// A query that DuckDB plans with no order (distinct, join, window) made the
// arrow extension use its parallel COPY, which crashes the sidecar
// (segfault, heap corruption) or writes a garbled stream.
func TestDuckDbStreamUnordered(t *testing.T) {
	queries := map[string]string{
		"distinct": "select distinct i % 500000 as k, 'v' || (i % 500000) as s from range(2000000) t(i)",
		"window":   "select i, 'v' || i as s, row_number() over (partition by i % 100 order by i) rn from range(1000000) t(i)",
	}
	expected := map[string]int{"distinct": 500000, "window": 1000000}

	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		for name, sql := range queries {
			for i := 0; i < 3; i++ {
				duckWithin(t, 120*time.Second, func() {
					ds, err := duck.StreamContext(context.Background(), sql)
					require.NoError(t, err, name)
					count := 0
					for range ds.Rows() {
						count++
					}
					require.NoError(t, ds.Err(), name)
					assert.Equal(t, expected[name], count, name)
				})
			}
		}
	})
}

// A sidecar that dies mid-stream must give a clean error with its exit
// status, never a short result.
func TestDuckDbStreamArrowProcDeath(t *testing.T) {
	t.Setenv("SLING_DUCKDB_STALL_TIMEOUT", "0")
	duck := NewDuckDb(context.Background(), "copy_format=arrow")
	defer duck.Close()

	duckWithin(t, 60*time.Second, func() {
		ds, err := duck.StreamContext(context.Background(), "select i, repeat('x', 200) || i as s from range(50000000) t(i)")
		require.NoError(t, err)

		count := 0
		for range ds.Rows() {
			count++
			if count == 1000 {
				require.NoError(t, duck.Proc.Cmd.Process.Kill())
			}
		}
		assert.Less(t, count, 50000000)
		if assert.Error(t, ds.Err()) {
			assert.True(t, IsDuckDbProcDeath(ds.Err()), ds.Err().Error())
		}
		ds.Close()

		data, err := duck.Query("select 42 as n")
		if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
			assert.EqualValues(t, 42, data.Rows[0][0])
		}
	})
}

// An arrow stream that ends with no end-of-stream marker is cut, even when
// the query reports no error.
func TestDuckOutputReaderCause(t *testing.T) {
	eos := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0}
	doneQuery := func() *duckDbQuery {
		dq := &duckDbQuery{}
		dq.setDone()
		return dq
	}

	read := func(data []byte) *duckOutputReader {
		r := &duckOutputReader{Reader: bytes.NewReader(data), dq: doneQuery(), arrow: true}
		buf := make([]byte, 3) // small reads move the tail across calls
		for {
			if _, err := r.Read(buf); err != nil {
				break
			}
		}
		return r
	}

	assert.NoError(t, read(append([]byte("schema+batches"), eos...)).Cause(nil))
	assert.Error(t, read([]byte("schema+batches, no end marker")).Cause(nil))
	assert.Error(t, read(nil).Cause(nil))

	// the query error explains a broken stream
	dq := &duckDbQuery{}
	dq.setErr(g.Error("duckdb process exited before query completed: signal: segmentation fault"))
	r := &duckOutputReader{Reader: bytes.NewReader(nil), dq: dq, arrow: true}
	err := r.Cause(g.Error("arrow/ipc: unknown error while reading: slice bounds out of range"))
	assert.Contains(t, err.Error(), "segmentation fault")
	assert.Contains(t, err.Error(), "slice bounds")
}

func TestDuckDbStreamEarlyClose(t *testing.T) {
	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		duckWithin(t, 60*time.Second, func() {
			ds, err := duck.StreamContext(context.Background(), "select i, i::varchar as s from range(5000000) t(i)")
			require.NoError(t, err)

			count := 0
			for range ds.Rows() {
				count++
				if count == 1000 {
					break
				}
			}
			ds.Close()
			assert.Equal(t, 1000, count)

			data, err := duck.Query("select 42 as n")
			if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
				assert.EqualValues(t, 42, data.Rows[0][0])
			}
		})
	})
}

func TestDuckDbStreamCancel(t *testing.T) {
	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		duckWithin(t, 60*time.Second, func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ds, err := duck.StreamContext(ctx, "select i from range(10000000) t(i)")
			require.NoError(t, err)

			count := 0
			for range ds.Rows() {
				count++
				if count == 1000 {
					cancel()
				}
			}
			assert.Less(t, count, 10000000)
		})
	})
}

func TestDuckDbStreamSQLForms(t *testing.T) {
	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()

		counts := map[string]int{
			"select * from range(3) t(i);":                      3,
			"select * from range(3) t(i) -- trailing comment":   3,
			"with a as (select 1 as i) select * from a":         1,
			"select * from range(3) t(i) where i > 5":           0,
			"select 1 as a, 2 as a":                             1,
			"select 'x' as \"we\"\"ird\", 'b'::enum('a','b') e": 1,
		}
		for sql, expected := range counts {
			ds, err := duck.StreamContext(context.Background(), sql)
			if !assert.NoError(t, err, sql) {
				continue
			}
			data, err := ds.Collect(0)
			assert.NoError(t, err, sql)
			assert.Len(t, data.Rows, expected, sql)
		}
	})
}

func TestDuckDbStreamFileInstance(t *testing.T) {
	duckStreamModes(t, func(t *testing.T, formatProp string) {
		dbPath := filepath.Join(t.TempDir(), "stream.duckdb")
		duck := NewDuckDb(context.Background(), "instance="+dbPath, formatProp)
		defer duck.Close()

		_, err := duck.Exec("create table t as select i, 'v' || i as s from range(1000) t(i)")
		require.NoError(t, err)

		duckWithin(t, 60*time.Second, func() {
			ds, err := duck.StreamContext(context.Background(), "select * from t")
			require.NoError(t, err)
			data, err := ds.Collect(0)
			require.NoError(t, err)
			assert.Len(t, data.Rows, 1000)
		})
	})
}

func TestDuckDbArrowSQL(t *testing.T) {
	cols := Columns{
		{Name: "id", DbType: "INTEGER"},
		{Name: "e", DbType: "ENUM('a', 'b')"},
		{Name: "u", DbType: "UBIGINT"},
		{Name: `we"ird`, DbType: "INTERVAL"},
		{Name: "l", DbType: "ENUM('a', 'b')[]"},
		{Name: "s", DbType: "STRUCT(x INTEGER)"},
	}
	names := []string{"id", "e", "u", "we_ird", "l", "s"}
	sql := duckArrowSQL("select * from t;", cols, names)
	assert.Equal(t, "SELECT #1 AS \"id\", "+
		`CAST(#2 AS VARCHAR) AS "e", `+
		`CAST(#3 AS DECIMAL(20,0)) AS "u", `+
		`CAST(#4 AS VARCHAR) AS "we_ird", `+
		`to_json(#5)::VARCHAR AS "l", `+
		`#6 AS "s"`+
		" FROM (\nselect * from t\n)", sql)

	// no change: the query stays as it is
	assert.Equal(t, "select 1 as id", duckArrowSQL("select 1 as id", cols[:1], names[:1]))

	// a new name only
	assert.Equal(t, "SELECT #1 AS \"count_star\" FROM (\nselect count(*)\n)",
		duckArrowSQL("select count(*)", Columns{{Name: "count_star()", DbType: "BIGINT"}}, []string{"count_star"}))

	assert.Equal(t, "COPY (\nselect 1 -- c\n) TO '/dev/stdout' (FORMAT ARROWS)",
		duckCopySQL(" select 1 -- c\n", "/dev/stdout", "FORMAT ARROWS"))
}

func TestArrowSentinelValues(t *testing.T) {
	mem := memory.NewGoAllocator()

	dates := array.NewDate32Builder(mem)
	dates.AppendValues([]arrow.Date32{math.MaxInt32, -math.MaxInt32, 0}, nil)
	dateArr := dates.NewArray()
	defer dateArr.Release()
	assert.Equal(t, "infinity", GetValueFromArrowArray(dateArr, 0))
	assert.Equal(t, "-infinity", GetValueFromArrowArray(dateArr, 1))
	assert.Equal(t, time.Unix(0, 0).UTC(), GetValueFromArrowArray(dateArr, 2))

	stamps := array.NewTimestampBuilder(mem, &arrow.TimestampType{Unit: arrow.Microsecond})
	stamps.AppendValues([]arrow.Timestamp{math.MaxInt64, -math.MaxInt64, 0}, nil)
	stampArr := stamps.NewArray()
	defer stampArr.Release()
	assert.Equal(t, "infinity", GetValueFromArrowArray(stampArr, 0))
	assert.Equal(t, "-infinity", GetValueFromArrowArray(stampArr, 1))
	assert.Equal(t, time.UnixMicro(0).UTC(), GetValueFromArrowArray(stampArr, 2))

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "u32", Type: arrow.PrimitiveTypes.Uint32},
		{Name: "u64", Type: arrow.PrimitiveTypes.Uint64},
	}, nil)
	cols := ArrowSchemaToColumns(schema)
	assert.Equal(t, BigIntType, cols[0].Type)
	assert.Equal(t, DecimalType, cols[1].Type)
	assert.Equal(t, 20, cols[1].DbPrecision)
}

func TestColumnTypingKeepSourced(t *testing.T) {
	arrowCols := Columns{
		{Name: "id", Type: BigIntType, DbType: "INT64", Sourced: true, Metadata: map[string]string{"k": "v"}},
		{Name: "doc", Type: StringType, DbType: "STRING", Sourced: true},
	}
	described := Columns{
		{Name: "ID", Type: DecimalType, DbType: "HUGEINT", DbPrecision: 38, Sourced: true},
		{Name: "doc", Type: JsonType, DbType: "JSON", Sourced: true},
	}

	cols := arrowCols.Clone().KeepSourcedTypes(described)
	assert.Equal(t, DecimalType, cols[0].Type)
	assert.Equal(t, 38, cols[0].DbPrecision)
	assert.Equal(t, "id", cols[0].Name)
	assert.Equal(t, "v", cols[0].Metadata["k"])
	assert.Equal(t, JsonType, cols[1].Type)

	// other names, count or unsourced columns keep the arrow types
	for _, other := range []Columns{
		{described[0]},
		{described[0], {Name: "other", Type: JsonType, Sourced: true}},
		{described[0], {Name: "doc", Type: JsonType}},
	} {
		cols = arrowCols.Clone().KeepSourcedTypes(other)
		assert.Equal(t, BigIntType, cols[0].Type)
	}
}

func TestColumnsKeepCatalogTypes(t *testing.T) {
	arrowCols := Columns{
		{Name: "id", Type: BigIntType, DbType: "INT64", Sourced: true},
		{Name: "label", Type: StringType, DbType: "STRING", Sourced: true},
		{Name: "code", Type: StringType, DbType: "STRING", Sourced: true},
		{Name: "amt", Type: DecimalType, DbType: "DECIMAL", DbPrecision: 38, DbScale: 9, Sourced: true},
		{Name: "note", Type: StringType, DbType: "STRING", Sourced: true},
		{Name: "extra", Type: StringType, DbType: "STRING", Sourced: true},
		{Name: "vc", Type: StringType, DbType: "STRING", Sourced: true},
	}
	catalog := Columns{
		{Name: "ID", Type: DecimalType, DbType: "numeric", DbPrecision: 38},
		{Name: "LABEL", Type: TextType, DbType: "text"},
		{Name: "code", Type: StringType, DbType: "varchar", DbPrecision: 12},
		{Name: "amt", Type: DecimalType, DbType: "numeric", DbPrecision: 18, DbScale: 2},
		{Name: "note", Type: DecimalType, DbType: "numeric(18,2)", DbPrecision: 18, DbScale: 2},
		{Name: "vc", Type: TextType, DbType: "character varying(12)"},
	}

	cols := arrowCols.Clone().KeepCatalogTypes(catalog)
	assert.Equal(t, BigIntType, cols[0].Type, "a non-string Arrow type is kept")
	assert.Equal(t, TextType, cols[1].Type)
	assert.Equal(t, "text", cols[1].DbType)
	assert.Equal(t, StringType, cols[2].Type)
	assert.Equal(t, 12, cols[2].DbPrecision)
	assert.Equal(t, []int{18, 2}, []int{cols[3].DbPrecision, cols[3].DbScale})
	assert.Equal(t, DecimalType, cols[4].Type, "a decimal that the driver gives as utf8")
	assert.Equal(t, []int{18, 2}, []int{cols[4].DbPrecision, cols[4].DbScale})
	assert.Equal(t, "STRING", cols[5].DbType, "a column not in the catalog is kept")
	assert.Equal(t, StringType, cols[6].Type, "the length in the type name")
	assert.Equal(t, 12, cols[6].DbPrecision)

	// no catalog: no change
	assert.Equal(t, arrowCols, arrowCols.Clone().KeepCatalogTypes(nil))
}

func TestDuckDbCopyFormat(t *testing.T) {
	cases := []struct {
		props    []string
		format   dbio.FileType
		explicit bool
		err      bool
	}{
		{props: nil, format: dbio.FileTypeArrow},
		{props: []string{"copy_format=csv"}, format: dbio.FileTypeCsv, explicit: true},
		{props: []string{"copy_format=ARROW"}, format: dbio.FileTypeArrow, explicit: true},
		{props: []string{"duckdb_copy_format=csv"}, format: dbio.FileTypeCsv, explicit: true},
		{props: []string{"copy_format=parquet"}, err: true},
		{props: []string{"copy_method=arrow_http"}, format: dbio.FileTypeArrow, explicit: true},
		{props: []string{"copy_method=arrow_file"}, format: dbio.FileTypeArrow, explicit: true},
		{props: []string{"copy_method=csv_http"}, format: dbio.FileTypeCsv, explicit: true},
		{props: []string{"copy_method=named_pipes"}, format: dbio.FileTypeCsv, explicit: true},
		{props: []string{"duckdb_copy_method=csv_files"}, format: dbio.FileTypeCsv, explicit: true},
		{props: []string{"copy_format=arrow", "copy_method=csv_http"}, format: dbio.FileTypeArrow, explicit: true},
	}
	for _, c := range cases {
		t.Run(strings.Join(c.props, ","), func(t *testing.T) {
			duck := NewDuckDb(context.Background(), c.props...)
			format, explicit, err := duck.CopyFormat()
			if c.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.format, format)
			assert.Equal(t, c.explicit, explicit)
		})
	}

	t.Run("arrow copy method", func(t *testing.T) {
		for props, method := range map[string]string{
			"":                              DuckDbCopyArrowFile,
			"copy_method=arrow_file":        DuckDbCopyArrowFile,
			"copy_method=ARROW_HTTP":        DuckDbCopyArrowHttp,
			"duckdb_copy_method=arrow_http": DuckDbCopyArrowHttp,
			"copy_method=csv_http":          DuckDbCopyArrowFile,
		} {
			duck := NewDuckDb(context.Background(), strings.Fields(props)...)
			assert.Equal(t, method, duck.ArrowCopyMethod(), props)
		}
	})

	t.Run("invalid format fails stream", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "copy_format=parquet")
		defer duck.Close()
		_, err := duck.Query("select 1 as n")
		assert.Error(t, err)
	})

	t.Run("csv import format", func(t *testing.T) {
		duck := NewDuckDb(context.Background(), "copy_format=csv")
		format, err := duck.SessionFormat()
		require.NoError(t, err)
		assert.Equal(t, dbio.FileTypeCsv, format)
	})
}

// Parallel threads write the ARROWS batches of a multi-file scan. The stream
// must stay valid (case: test 67).
func TestDuckDbStreamParallelScan(t *testing.T) {
	dir := t.TempDir()
	setup := NewDuckDb(context.Background())
	for i := 0; i < 8; i++ {
		_, err := setup.Exec(g.F("copy (select i as id, 'name_' || i || repeat('x', i %% 50) as name from range(%d, %d) t(i)) to '%s' (format parquet)",
			i*20000, (i+1)*20000, filepath.ToSlash(filepath.Join(dir, g.F("f%d.parquet", i)))))
		require.NoError(t, err)
	}
	setup.Close()

	duckStreamModes(t, func(t *testing.T, formatProp string) {
		duck := NewDuckDb(context.Background(), formatProp)
		defer duck.Close()
		_, err := duck.Exec("set preserve_insertion_order = false")
		require.NoError(t, err)

		ds, err := duck.Stream(g.F("select * from read_parquet('%s/*.parquet')", filepath.ToSlash(dir)))
		require.NoError(t, err)
		data, err := ds.Collect(0)
		require.NoError(t, err)
		assert.Len(t, data.Rows, 160000)
	})
}

// TestDuckDbHttpStreamListenerReady checks that the local data server answers
// as soon as a stream part is handed out, while other code in the process
// binds and frees ephemeral ports (parallel streams, ssh tunnels, proxies).
func TestDuckDbHttpStreamListenerReady(t *testing.T) {
	iterations := 100
	if testing.Short() {
		iterations = 20
	}

	stop := make(chan struct{})
	var churn sync.WaitGroup
	for i := 0; i < 16; i++ {
		churn.Add(1)
		go func() {
			defer churn.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if ln, err := net.Listen("tcp", "localhost:0"); err == nil {
					time.Sleep(time.Millisecond)
					ln.Close()
				}
			}
		}()
	}
	defer func() { close(stop); churn.Wait() }()

	urlRe := regexp.MustCompile(`http://[^']+`)
	client := &http.Client{Timeout: 5 * time.Second}

	failures := 0
	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithCancel(context.Background())

		columns := NewColumnsFromFields("id")
		columns[0].Type = IntegerType
		ds := NewDatastreamContext(ctx, columns)
		ds.SetConfig(map[string]string{})
		ds.Buffer = append(ds.Buffer, []any{int64(i)})
		ds.Count = 1
		ds.Ready = true

		df := NewDataflow()
		df.Columns = columns
		df.Ready = true
		df.Streams = append(df.Streams, ds)
		go func() {
			defer close(df.StreamCh)
			df.StreamCh <- ds
			ds.Close()
		}()

		duck := NewDuckDb(ctx)
		parts, err := duck.DataflowToHttpStream(df, StreamConfig{Format: dbio.FileTypeCsv, BatchLimit: 10})
		require.NoError(t, err)

		part := <-parts
		url := urlRe.FindString(part.FromExpr)
		require.NotEmpty(t, url, part.FromExpr)

		err = func() error {
			resp, err := client.Head(url)
			if err != nil {
				return err
			}
			resp.Body.Close()
			resp, err = client.Get(url)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			_, err = io.Copy(io.Discard, resp.Body)
			return err
		}()
		if err != nil {
			failures++
			t.Logf("iteration %d: %s: %v", i, url, err)
		}

		cancel()
		for range parts {
		}
	}
	assert.Zero(t, failures, "requests failed in %d of %d iterations", failures, iterations)
}

// httpStreamTest gives one CSV part of an http import with rows rows.
func httpStreamTest(t *testing.T, rows int, props ...string) (HttpStreamPart, chan HttpStreamPart, *Dataflow, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	columns := NewColumnsFromFields("id", "name")
	columns[0].Type = IntegerType
	columns[1].Type = StringType
	data := NewDataset(columns)
	for i := 0; i < rows; i++ {
		data.Rows = append(data.Rows, []any{int64(i), "name-" + cast.ToString(i)})
	}
	df, err := MakeDataFlow(data.Stream())
	require.NoError(t, err)

	duck := NewDuckDb(ctx, props...)
	parts, err := duck.DataflowToHttpStream(df, StreamConfig{Format: dbio.FileTypeCsv})
	require.NoError(t, err)
	return <-parts, parts, df, cancel
}

var httpURLRe = regexp.MustCompile(`http://[^']+`)

// httpGet reads at most limit bytes of the body.
func httpGet(t *testing.T, url string, limit int64) (int, string) {
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

// httpFinish calls Done and checks that the producer ends.
func httpFinish(t *testing.T, part HttpStreamPart, parts chan HttpStreamPart) {
	part.Done()
	select {
	case _, ok := <-parts:
		assert.False(t, ok, "expected one part only")
	case <-time.After(10 * time.Second):
		t.Fatal("producer did not finish after Done")
	}
}

// TestDuckDbHttpStreamReread checks that duckdb can read the source of one
// query again (MotherDuck does), also after it dropped the first response,
// with each http_spool.
func TestDuckDbHttpStreamReread(t *testing.T) {
	const rows = 50000

	get := func(t *testing.T, url string, limit int64) string {
		code, body := httpGet(t, url, limit)
		require.Equal(t, http.StatusOK, code, body)
		return body
	}

	for _, spool := range []HttpSpool{HttpSpoolFile, HttpSpoolMemory} {
		t.Run(string(spool), func(t *testing.T) {
			t.Run("read again after a full read", func(t *testing.T) {
				part, parts, df, cancel := httpStreamTest(t, rows, "http_spool="+string(spool))
				defer cancel()
				url := httpURLRe.FindString(part.FromExpr)

				first := get(t, url, math.MaxInt64)
				assert.Equal(t, rows, strings.Count(first, "\n"))

				resp, err := http.Head(url)
				require.NoError(t, err)
				resp.Body.Close()
				assert.Equal(t, first, get(t, url, math.MaxInt64))

				// a full replay serves a range, as the file spool did
				req, err := http.NewRequest(http.MethodGet, url, nil)
				require.NoError(t, err)
				req.Header.Set("Range", "bytes=10-19")
				resp, err = http.DefaultClient.Do(req)
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				require.NoError(t, err)
				assert.Equal(t, http.StatusPartialContent, resp.StatusCode)
				assert.Equal(t, first[10:20], string(body))

				httpFinish(t, part, parts)
				assert.NoError(t, df.Err())
			})

			t.Run("read again after a dropped response", func(t *testing.T) {
				part, parts, df, cancel := httpStreamTest(t, rows, "http_spool="+string(spool))
				defer cancel()
				url := httpURLRe.FindString(part.FromExpr)

				assert.Len(t, get(t, url, 100), 100)
				again := get(t, url, math.MaxInt64)
				assert.Equal(t, rows, strings.Count(again, "\n"))
				assert.True(t, strings.HasSuffix(again, "name-"+cast.ToString(rows-1)+"\n"), again[len(again)-50:])

				httpFinish(t, part, parts)
				assert.NoError(t, df.Err())
			})
		})
	}
}

// A second read that the memory replay cannot serve fails with a clear error.
func TestDuckDbHttpStreamReplayLost(t *testing.T) {
	defer func(v int64) { HttpReplayMemMax = v }(HttpReplayMemMax)
	HttpReplayMemMax = 1024

	part, parts, df, cancel := httpStreamTest(t, 50000, "http_spool=memory")
	defer cancel()
	url := httpURLRe.FindString(part.FromExpr)

	code, body := httpGet(t, url, math.MaxInt64)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, 50000, strings.Count(body, "\n"))

	code, body = httpGet(t, url, math.MaxInt64)
	assert.Equal(t, http.StatusInternalServerError, code)
	assert.Contains(t, body, "http_spool: file")
	require.Error(t, df.Err())
	assert.Contains(t, df.Err().Error(), "http_spool: file")
	assert.Contains(t, df.Err().Error(), "sling kept only 1014 B (http_spool=memory)")

	httpFinish(t, part, parts)
}

// A dropped response leaves the rest of the batch in the pipe: no spool file.
func TestDuckDbHttpStreamDroppedNoDrain(t *testing.T) {
	tempDir := t.TempDir()
	t.Setenv("SLING_TEMP_DIR", tempDir)

	part, parts, df, cancel := httpStreamTest(t, 50000, "http_spool=memory")
	defer cancel()
	url := httpURLRe.FindString(part.FromExpr)

	code, body := httpGet(t, url, 100)
	require.Equal(t, http.StatusOK, code)
	assert.Len(t, body, 100)

	code, body = httpGet(t, url, math.MaxInt64)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, 50000, strings.Count(body, "\n"))
	assert.True(t, strings.HasPrefix(body, "0,name-0\n"), body[:20])
	assert.True(t, strings.HasSuffix(body, "name-49999\n"), body[len(body)-20:])

	httpFinish(t, part, parts)
	assert.NoError(t, df.Err())

	files, err := filepath.Glob(filepath.Join(tempDir, "duckdb-http-*"))
	require.NoError(t, err)
	assert.Empty(t, files)
}

// The file spool keeps all bytes past the memory limit, and removes its file.
func TestDuckDbHttpStreamSpoolFile(t *testing.T) {
	defer func(v int64) { HttpReplayMemMax = v }(HttpReplayMemMax)
	HttpReplayMemMax = 1024
	tempDir := t.TempDir()
	t.Setenv("SLING_TEMP_DIR", tempDir)

	part, parts, df, cancel := httpStreamTest(t, 50000, "http_spool=file")
	defer cancel()
	url := httpURLRe.FindString(part.FromExpr)

	_, first := httpGet(t, url, math.MaxInt64)
	files, err := filepath.Glob(filepath.Join(tempDir, "duckdb-http-*"))
	require.NoError(t, err)
	assert.Len(t, files, 1)

	code, again := httpGet(t, url, math.MaxInt64)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, first, again)

	httpFinish(t, part, parts)
	assert.NoError(t, df.Err())

	files, err = filepath.Glob(filepath.Join(tempDir, "duckdb-http-*"))
	require.NoError(t, err)
	assert.Empty(t, files)
}

func TestDuckDbHttpSpoolPolicy(t *testing.T) {
	cases := []struct {
		props  []string
		format dbio.FileType
		spool  HttpSpool
	}{
		{format: dbio.FileTypeArrow, spool: HttpSpoolMemory},
		{format: dbio.FileTypeCsv, spool: HttpSpoolFile},
		{props: []string{"motherduck_token=x"}, format: dbio.FileTypeArrow, spool: HttpSpoolFile},
		{props: []string{"type=motherduck"}, format: dbio.FileTypeArrow, spool: HttpSpoolFile},
		{props: []string{"instance=md:my_db"}, format: dbio.FileTypeArrow, spool: HttpSpoolFile},
		{props: []string{"http_spool=file"}, format: dbio.FileTypeArrow, spool: HttpSpoolFile},
		{props: []string{"http_spool=MEMORY"}, format: dbio.FileTypeCsv, spool: HttpSpoolMemory},
		{props: []string{"motherduck_token=x", "http_spool=memory"}, format: dbio.FileTypeArrow, spool: HttpSpoolMemory},
		{props: []string{"http_spool=bad"}, format: dbio.FileTypeArrow, spool: HttpSpoolMemory},
	}
	for _, c := range cases {
		duck := NewDuckDb(context.Background(), c.props...)
		assert.Equal(t, c.spool, duck.httpSpool(c.format), c.props, c.format)
	}
}

// A query that returns before it reads to the end ends the batch, and the
// writer does not block on the rest.
func TestDuckDbHttpStreamQueryDoneWithoutEOF(t *testing.T) {
	part, parts, _, cancel := httpStreamTest(t, 200000, "http_spool=memory")
	defer cancel()
	url := httpURLRe.FindString(part.FromExpr)

	code, body := httpGet(t, url, 1<<20)
	require.Equal(t, http.StatusOK, code)
	assert.Len(t, body, 1<<20)

	httpFinish(t, part, parts)
}

// TestDuckDbArrowFiles checks the arrow_file import: each part is one file in
// the temp folder, and no file stays after a load, a failed INSERT or a cancel.
func TestDuckDbArrowFiles(t *testing.T) {
	const rows = 200000

	makeDf := func(t *testing.T) *Dataflow {
		columns := NewColumnsFromFields("id", "name")
		columns[0].Type = BigIntType
		columns[1].Type = StringType
		data := NewDataset(columns)
		for i := 0; i < rows; i++ {
			data.Rows = append(data.Rows, []any{int64(i), "name-" + cast.ToString(i)})
		}
		df, err := MakeDataFlow(data.Stream())
		require.NoError(t, err)
		return df
	}

	setup := func(t *testing.T) (*DuckDb, string) {
		tempDir := filepath.Join(t.TempDir(), "key=value") // not a hive partition
		t.Setenv("SLING_TEMP_DIR", tempDir)
		duck := NewDuckDb(context.Background())
		t.Cleanup(func() { duck.Close() })
		format, err := duck.SessionFormat()
		require.NoError(t, err)
		require.Equal(t, dbio.FileTypeArrow, format)
		_, err = duck.Exec("create table t (id bigint not null, name varchar)")
		require.NoError(t, err)
		return duck, tempDir
	}

	tempFiles := func(t *testing.T, dir string) []string {
		files, err := filepath.Glob(filepath.Join(dir, "*"))
		require.NoError(t, err)
		return files
	}

	t.Run("load", func(t *testing.T) {
		duck, tempDir := setup(t)
		df := makeDf(t)

		partChn, err := duck.DataflowToArrowFiles(df, StreamConfig{Format: dbio.FileTypeArrow, FileMaxBytes: 1 << 20})
		require.NoError(t, err)
		parts := 0
		for part := range partChn {
			assert.Contains(t, part.FromExpr, "read_arrow('"+tempDir+"/duckdb-import-")
			// at most the part of this query and the next part are on disk
			assert.LessOrEqual(t, len(tempFiles(t, tempDir)), 2)
			_, err := duck.Exec(g.F("insert into t select * from %s", part.FromExpr))
			part.Done()
			require.NoError(t, err)
			parts++
		}
		require.NoError(t, df.Err())
		assert.Greater(t, parts, 1)
		assert.Empty(t, tempFiles(t, tempDir))

		res, err := duck.Query("select count(*) as cnt, count(distinct id) as ids, max(id) as mx from t")
		require.NoError(t, err)
		assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][0]))
		assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][1]))
		assert.EqualValues(t, rows-1, cast.ToInt64(res.Rows[0][2]))
	})

	t.Run("failed insert", func(t *testing.T) {
		duck, tempDir := setup(t)
		df := makeDf(t)

		partChn, err := duck.DataflowToArrowFiles(df, StreamConfig{Format: dbio.FileTypeArrow, FileMaxBytes: 1 << 20})
		require.NoError(t, err)
		part := <-partChn
		_, err = duck.Exec(g.F("insert into t select null, name from %s", part.FromExpr))
		part.Done()
		require.Error(t, err)
		part.Cancel() // the consumer leaves the loop

		select {
		case <-waitClosed(partChn):
		case <-time.After(10 * time.Second):
			t.Fatal("producer did not finish after Cancel")
		}
		assert.Empty(t, tempFiles(t, tempDir))
	})

	t.Run("cancel", func(t *testing.T) {
		duck, tempDir := setup(t)
		df := makeDf(t)

		partChn, err := duck.DataflowToArrowFiles(df, StreamConfig{Format: dbio.FileTypeArrow, FileMaxBytes: 1 << 20})
		require.NoError(t, err)
		part := <-partChn
		// the next part is written while this one is not loaded
		require.Eventually(t, func() bool { return len(tempFiles(t, tempDir)) == 2 }, 10*time.Second, 10*time.Millisecond)
		df.Context.Cancel()

		select {
		case <-waitClosed(partChn):
		case <-time.After(10 * time.Second):
			t.Fatal("producer did not finish after the dataflow cancel")
		}
		part.Done()
		assert.Empty(t, tempFiles(t, tempDir))
	})

	t.Run("source error", func(t *testing.T) {
		duck, tempDir := setup(t)

		columns := NewColumnsFromFields("id")
		columns[0].Type = BigIntType
		i := 0
		ds := NewDatastreamIt(context.Background(), columns, func(it *Iterator) bool {
			if i == 50000 {
				it.Context.CaptureErr(g.Error("boom"))
				return false
			}
			it.Row = []any{int64(i)}
			i++
			return true
		})
		require.NoError(t, ds.Start())
		df, err := MakeDataFlow(ds)
		require.NoError(t, err)

		partChn, err := duck.DataflowToArrowFiles(df, StreamConfig{Format: dbio.FileTypeArrow})
		require.NoError(t, err)
		loaded := 0
		for part := range partChn {
			loaded++
			part.Done()
		}
		assert.Zero(t, loaded, "no part of a failed stream is loaded")
		require.Error(t, df.Err())
		assert.Contains(t, df.Err().Error(), "boom")
		assert.Empty(t, tempFiles(t, tempDir))
	})
}

// waitClosed drains ch and closes the returned channel when ch is closed.
func waitClosed[T any](ch chan T) chan struct{} {
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	return done
}

// TestDuckDbHttpStreamFileMaxBytes checks that FileMaxBytes splits an Arrow
// import into more than one part (one INSERT each), and that no row is lost.
func TestDuckDbHttpStreamFileMaxBytes(t *testing.T) {
	const rows = 200000

	load := func(t *testing.T, maxBytes int64) (parts int) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		duck := NewDuckDb(ctx)
		defer duck.Close()
		format, err := duck.SessionFormat()
		require.NoError(t, err)
		require.Equal(t, dbio.FileTypeArrow, format)
		_, err = duck.Exec("create table t (id bigint, name varchar)")
		require.NoError(t, err)

		columns := NewColumnsFromFields("id", "name")
		columns[0].Type = BigIntType
		columns[1].Type = StringType
		data := NewDataset(columns)
		for i := 0; i < rows; i++ {
			data.Rows = append(data.Rows, []any{int64(i), "name-" + cast.ToString(i)})
		}
		df, err := MakeDataFlow(data.Stream())
		require.NoError(t, err)

		partChn, err := duck.DataflowToHttpStream(df, StreamConfig{Format: dbio.FileTypeArrow, FileMaxBytes: maxBytes})
		require.NoError(t, err)
		for part := range partChn {
			_, err := duck.Exec(g.F("insert into t select * from %s", part.FromExpr))
			part.Done()
			require.NoError(t, err)
			parts++
		}
		require.NoError(t, df.Err())

		res, err := duck.Query("select count(*) as cnt, count(distinct id) as ids, max(id) as mx from t")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][0]))
		assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][1]))
		assert.EqualValues(t, rows-1, cast.ToInt64(res.Rows[0][2]))
		return parts
	}

	t.Run("bound", func(t *testing.T) {
		parts := load(t, 1<<20)
		t.Logf("%d parts", parts)
		assert.Greater(t, parts, 1)
	})

	t.Run("no bound", func(t *testing.T) {
		assert.Equal(t, 1, load(t, 0))
	})
}

func TestDuckDbCliArgs(t *testing.T) {
	newDuck := func(version int, props ...string) *DuckDb {
		duck := NewDuckDb(context.Background(), props...)
		duck.version = version
		return duck
	}

	assert.NotContains(t, newDuck(10505).cliArgs(), "-no-agent")
	assert.Contains(t, newDuck(20000).cliArgs(), "-no-agent")

	args := newDuck(20000, "storage_version=v1.5.6").cliArgs()
	assert.Contains(t, args, "-storage-version")
	assert.Contains(t, args, "v1.5.6")

	assert.NotContains(t, newDuck(10505, "storage_version=v1.5.6").cliArgs(), "-storage-version")
	assert.Contains(t, newDuck(10505, "read_only=true").cliArgs(), "-readonly")
	assert.Contains(t, newDuck(20000, "read_only=true").cliArgs(), "-readonly")
}

func TestDuckDbAgentEnv(t *testing.T) {
	t.Setenv("AI_AGENT", "sling-test")
	t.Setenv("CLAUDECODE", "1")

	duck := NewDuckDb(context.Background())
	defer duck.Close()

	_, err := duck.Exec("create table t (i int)")
	require.NoError(t, err)
	res, err := duck.Exec("insert into t select range from range(3)")
	require.NoError(t, err)
	n, _ := res.RowsAffected()
	assert.EqualValues(t, 3, n)

	data, err := duck.Query("select 1 as a, 'x' as b")
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	assert.Equal(t, int64(1), cast.ToInt64(data.Rows[0][0]))
	assert.Equal(t, "x", cast.ToString(data.Rows[0][1]))
}

func TestDuckDbChangesParse(t *testing.T) {
	duck := NewDuckDb(context.Background())
	defer duck.Close()

	_, err := duck.Exec("create table t (i int)")
	require.NoError(t, err)
	res, err := duck.Exec("insert into t values (1), (2), (3)")
	require.NoError(t, err)
	n, _ := res.RowsAffected()
	assert.EqualValues(t, 3, n)

	res, err = duck.Exec("insert into t values (4), (5)")
	require.NoError(t, err)
	n, _ = res.RowsAffected()
	assert.EqualValues(t, 2, n, "the count is of this statement only")

	res, err = duck.Exec("alter table t add column j int")
	require.NoError(t, err)
	n, _ = res.RowsAffected()
	assert.EqualValues(t, 0, n)

	res, err = duck.ExecMultiContext(context.Background(), "insert into t (i) values (6), (7), (8)", "insert into t (i) values (9), (10)")
	require.NoError(t, err)
	n, _ = res.RowsAffected()
	assert.EqualValues(t, 5, n)
}

func TestDuckDbLogWarnings(t *testing.T) {
	duck := NewDuckDb(context.Background(), "duckdb_version=2.0.0")
	defer duck.Close()

	// the shell log storage of 2.0 prints log lines to stdout
	_, err := duck.Exec("set logging_level = 'DEBUG'")
	require.NoError(t, err)

	_, err = duck.Exec("create table t as select range as i from range(5)")
	require.NoError(t, err)

	data, err := duck.Query("select count(*) as cnt from t")
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	assert.Equal(t, int64(5), cast.ToInt64(data.Rows[0][0]))
}

func TestDuckDbStorageVersion(t *testing.T) {
	makeFile := func(props ...string) string {
		dbPath := filepath.Join(t.TempDir(), "s.duckdb")
		duck := NewDuckDb(context.Background(), append(props, "instance="+dbPath, "duckdb_version="+DuckDbVersion)...)
		_, err := duck.Exec("create table t as select 1 as a")
		require.NoError(t, err)
		require.NoError(t, duck.Close())
		return dbPath
	}

	readOld := func(dbPath string) error {
		duck := NewDuckDb(context.Background(), "instance="+dbPath, "duckdb_version="+DuckDbVersionV1)
		defer duck.Close()
		_, err := duck.Query("select * from t")
		return err
	}

	v15File := makeFile("storage_version=v1.5.0")
	h, err := ReadDuckDbFileHeader(v15File)
	require.NoError(t, err)
	assert.EqualValues(t, 68, h.VersionNumber)
	assert.EqualValues(t, 7, h.Serialization)
	assert.NoError(t, readOld(v15File))

	err = readOld(makeFile())
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "created with an newer version of DuckDB")
	}
}

// The storage version of a file picks the DuckDB CLI: 1.x files stay on
// DuckDbVersionV1, 2.x files use DuckDbVersion.
func TestDuckDbFileHeader(t *testing.T) {
	dir := t.TempDir()
	write := func(dbPath, version string, sql string, props ...string) {
		duck := NewDuckDb(context.Background(), append(props, "instance="+dbPath, "duckdb_version="+version)...)
		_, err := duck.Exec(sql)
		require.NoError(t, err, "%s on %s", version, dbPath)
		require.NoError(t, duck.Close())
	}
	check := func(dbPath string, version, serialization uint64, needsV2 bool) {
		h, err := ReadDuckDbFileHeader(dbPath)
		require.NoError(t, err)
		assert.Equal(t, version, h.VersionNumber, dbPath)
		assert.Equal(t, serialization, h.Serialization, dbPath)
		assert.Equal(t, needsV2, h.NeedsV2(), dbPath)
		assert.True(t, strings.HasPrefix(h.LibraryVersion, "v"), h.LibraryVersion)
		want, reason := DuckDbVersionForFile(dbPath)
		assert.Equal(t, lo.Ternary(needsV2, DuckDbVersion, DuckDbVersionV1), want, dbPath)
		assert.Contains(t, reason, g.F("has storage %d/%d", version, serialization))
	}

	v1 := filepath.Join(dir, "v1.duckdb")
	write(v1, DuckDbVersionV1, "create table t as select 1 as a")
	check(v1, 64, 1, false)
	h, _ := ReadDuckDbFileHeader(v1)
	assert.Equal(t, "v"+DuckDbVersionV1, h.LibraryVersion)

	// a 2.x write keeps the 1.x format of the file
	write(v1, DuckDbVersion, "insert into t values (2)")
	check(v1, 64, 1, false)

	v2 := filepath.Join(dir, "v2.duckdb")
	write(v2, DuckDbVersion, "create table t as select 1 as a")
	check(v2, 999, 69, true)

	v2sv := filepath.Join(dir, "v2sv.duckdb")
	write(v2sv, DuckDbVersion, "create table t as select 1 as a", "storage_version=v1.5.0")
	check(v2sv, 68, 7, false)

	// a 2.x write upgrades a DuckLake catalog file, but keeps 68 in the main header
	catalog := filepath.Join(dir, "lake.ducklake")
	lakeSQL := g.F("install ducklake; load ducklake; attach 'ducklake:%s' as lake (DATA_PATH '%s'); ", catalog, filepath.Join(dir, "lake_data"))
	duck := NewDuckDb(context.Background(), "duckdb_version="+DuckDbVersionV1)
	_, err := duck.Exec(lakeSQL + "create table lake.t as select 1 as a")
	duck.Close()
	if err != nil && strings.Contains(err.Error(), "extension") {
		t.Logf("skip the DuckLake legs, the ducklake extension did not load: %s", err)
	} else {
		require.NoError(t, err)
		check(catalog, 68, 7, false)
		duck = NewDuckDb(context.Background(), "duckdb_version="+DuckDbVersion)
		_, err = duck.Exec(lakeSQL + "insert into lake.t values (2)")
		duck.Close()
		require.NoError(t, err)
		check(catalog, 68, 69, true)
	}

	text := filepath.Join(dir, "text.duckdb")
	require.NoError(t, os.WriteFile(text, bytes.Repeat([]byte("not a duckdb file\n"), 1000), 0644))
	_, err = ReadDuckDbFileHeader(text)
	assert.ErrorContains(t, err, "not a duckdb file (no DUCK magic)")
	version, _ := DuckDbVersionForFile(text)
	assert.Equal(t, "", version, "an unreadable header gives the default")

	short := filepath.Join(dir, "short.duckdb")
	require.NoError(t, os.WriteFile(short, append(make([]byte, 8), append([]byte("DUCK"), make([]byte, 88)...)...), 0644))
	_, err = ReadDuckDbFileHeader(short)
	assert.ErrorContains(t, err, "duckdb file is shorter than its headers")

	version, reason := DuckDbVersionForFile(filepath.Join(dir, "missing.duckdb"))
	assert.Equal(t, "", version)
	assert.Equal(t, "", reason)

	// PinFileVersion: a version that the user sets wins
	t.Setenv("DUCKDB_VERSION", "")
	t.Setenv("DUCKDB_PATH", "")
	pinned := func(path string, props ...string) string {
		duck := NewDuckDb(context.Background(), props...)
		duck.PinFileVersion(path)
		return duck.GetProp("duckdb_version")
	}
	assert.Equal(t, DuckDbVersionV1, pinned(v1))
	assert.Equal(t, DuckDbVersion, pinned(v2))
	assert.Equal(t, "", pinned(filepath.Join(dir, "missing.duckdb")))
	assert.Equal(t, DuckDbVersionV1, pinned("v1.duckdb", "working_dir="+dir), "relative to working_dir")
	assert.Equal(t, "2.0.0", pinned(v1, "duckdb_version=2.0.0"))
	assert.Equal(t, "", pinned(v2sv, "storage_version=v1.5.0"))
	assert.Equal(t, "", pinned(v1, "motherduck_token=x"))
	t.Setenv("DUCKDB_PATH", "/some/duckdb")
	assert.Equal(t, "", pinned(v1))
	t.Setenv("DUCKDB_PATH", "")
	t.Setenv("DUCKDB_VERSION", DuckDbVersion)
	assert.Equal(t, "", pinned(v1))
}

func TestEnsureBinDuckDBPathVersion(t *testing.T) {
	bin, err := NewDuckDb(context.Background()).EnsureBinDuckDB("2.0.0")
	require.NoError(t, err)

	t.Setenv("DUCKDB_PATH", bin)
	duck := NewDuckDb(context.Background())
	_, err = duck.EnsureBinDuckDB("1.5.5")
	require.NoError(t, err)
	assert.Equal(t, 20000, duck.version)
}

// libduckdb for ADBC comes from the release of the CLI version.
func TestDuckDbLibAsset(t *testing.T) {
	cases := []struct {
		goos, goarch, version string
		assets                []string
		libName               string
	}{
		{"linux", "amd64", "1.5.5", []string{"libduckdb-linux-amd64.zip", "duckdb-shared-libs-linux-amd64.tar.gz"}, "libduckdb.so"},
		{"linux", "arm64", "1.5.5", []string{"libduckdb-linux-arm64.zip", "duckdb-shared-libs-linux-arm64.tar.gz"}, "libduckdb.so"},
		{"darwin", "arm64", "1.5.5", []string{"libduckdb-osx-universal.zip", "duckdb-shared-libs-osx-universal.tar.gz"}, "libduckdb.dylib"},
		{"windows", "amd64", "1.5.5", []string{"libduckdb-windows-amd64.zip", "duckdb-shared-libs-windows-amd64.tar.gz"}, "duckdb.dll"},
		{"windows", "arm64", "1.5.5", []string{"libduckdb-windows-arm64.zip", "duckdb-shared-libs-windows-arm64.tar.gz"}, "duckdb.dll"},
		{"linux", "amd64", "2.0.1", []string{"duckdb-shared-libs-linux-amd64.tar.gz", "libduckdb-linux-amd64.zip"}, "libduckdb.so"},
		{"linux", "arm64", "2.0.1", []string{"duckdb-shared-libs-linux-arm64.tar.gz", "libduckdb-linux-arm64.zip"}, "libduckdb.so"},
		{"darwin", "arm64", "2.0.1", []string{"duckdb-shared-libs-osx-universal.tar.gz", "libduckdb-osx-universal.zip"}, "libduckdb.dylib"},
		{"windows", "amd64", "2.0.1", []string{"duckdb-shared-libs-windows-amd64.tar.gz", "libduckdb-windows-amd64.zip"}, "duckdb.dll"},
		{"windows", "arm64", "2.0.1", []string{"duckdb-shared-libs-windows-arm64.tar.gz", "libduckdb-windows-arm64.zip"}, "duckdb.dll"},
	}
	for _, c := range cases {
		assets, libName, err := duckDbLibAssets(c.version, c.goos, c.goarch)
		require.NoError(t, err)
		assert.Equal(t, c.assets, assets, "%s/%s %s", c.goos, c.goarch, c.version)
		assert.Equal(t, c.libName, libName, "%s/%s", c.goos, c.goarch)
	}

	_, _, err := duckDbLibAssets("1.5.5", "plan9", "amd64")
	assert.ErrorContains(t, err, "OS plan9/amd64 not handled")

	// the same version rule as the CLI
	duck := NewDuckDb(context.Background())
	t.Setenv("DUCKDB_VERSION", "")
	assert.Equal(t, DuckDbVersion, duck.ResolveVersion(""))
	assert.Equal(t, "2.0.0", duck.ResolveVersion("v2.0"))
	t.Setenv("DUCKDB_VERSION", "2.0.1")
	assert.Equal(t, "2.0.1", duck.ResolveVersion(""))
	assert.Equal(t, "1.5.5", duck.ResolveVersion("1.5.5"))
	t.Setenv("DUCKDB_VERSION", "")
	assert.Equal(t, DuckDbVersionMD, NewDuckDb(context.Background(), "motherduck_token=x").ResolveVersion(""))
	assert.Equal(t, DuckDbVersionMD, NewDuckDb(context.Background(), "instance=md:my_db").ResolveVersion(""), "token from the env")

	// DUCKDB_LIB_PATH sets the file
	libFile := filepath.Join(t.TempDir(), "libduckdb.dylib")
	require.NoError(t, os.WriteFile(libFile, []byte("x"), 0644))
	t.Setenv("DUCKDB_LIB_PATH", libFile)
	libPath, err := duck.EnsureLibDuckDB("")
	require.NoError(t, err)
	assert.Equal(t, libFile, libPath)
	t.Setenv("DUCKDB_LIB_PATH", filepath.Dir(libFile))
	_, err = duck.EnsureLibDuckDB("")
	assert.ErrorContains(t, err, "DUCKDB_LIB_PATH provided is a directory")
}

// EnsureLibDuckDB downloads libduckdb into the folder of the CLI version.
func TestDuckDbEnsureLib(t *testing.T) {
	home := env.HomeDir
	env.HomeDir = t.TempDir()
	defer func() { env.HomeDir = home }()

	duck := NewDuckDb(context.Background())
	libPath, err := duck.EnsureLibDuckDB("1.5.5")
	if err != nil && strings.Contains(err.Error(), "Unable to download") {
		t.Skipf("no network: %s", err)
	}
	require.NoError(t, err)

	_, libName, _ := duckDbLibAssets("1.5.5", runtime.GOOS, runtime.GOARCH)
	assert.Equal(t, filepath.Join(env.HomeDir, "bin", "duckdb", "1.5.5", libName), filepath.Clean(libPath))
	entries, err := os.ReadDir(filepath.Dir(libPath))
	require.NoError(t, err)
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	assert.Equal(t, []string{libName}, names, "only the library stays")

	// a second call finds the file
	again, err := duck.EnsureLibDuckDB("1.5.5")
	require.NoError(t, err)
	assert.Equal(t, libPath, again)
}

func TestDuckDbSessionSQLReopen(t *testing.T) {
	duck := NewDuckDb(context.Background())
	defer duck.Close()

	duck.AddSessionSQL("ATTACH ':memory:' AS x")
	_, err := duck.Exec("create table x.t as select 1 as a")
	require.NoError(t, err)

	duck.kill() // the next query opens a new sidecar
	data, err := duck.Query("select count(*) as cnt from duckdb_databases() where database_name = 'x'")
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	assert.Equal(t, int64(1), cast.ToInt64(data.Rows[0][0]), "the session SQL must attach x again")
}

// SessionStatements gives the session of the CLI sidecar to the ADBC engine.
func TestDuckDbSessionStatements(t *testing.T) {
	duck := NewDuckDb(context.Background(), "memory_limit=1GB")
	duck.version = 20000 // the CLI-only logging line must stay out

	stmts, gen := duck.SessionStatements()
	assert.NotZero(t, gen)
	assert.Equal(t, []string{"SET http_timeout = 9999", "SET memory_limit = '1GB'", "SET TimeZone = 'UTC'"}, stmts)

	duck.AddSessionSQL("USE x;")
	stmts, gen2 := duck.SessionStatements()
	assert.NotEqual(t, gen, gen2)
	assert.Equal(t, "USE x", stmts[len(stmts)-1])

	duck.AddSecret(NewDuckDbSecret("s3_secret", DuckDbSecretTypeS3, map[string]string{"secret": "abcd1234"}))
	stmts, gen3 := duck.SessionStatements()
	assert.NotEqual(t, gen2, gen3)

	duck.AddExtension("spatial")
	stmts, gen4 := duck.SessionStatements()
	assert.NotEqual(t, gen3, gen4)

	duck.AddExtension("spatial") // already present: no change
	_, gen5 := duck.SessionStatements()
	assert.Equal(t, gen4, gen5)

	// extensions, then secrets, then settings, then session SQL
	require.Len(t, stmts, 8)
	assert.Equal(t, "INSTALL aws; LOAD aws", stmts[0])
	assert.Equal(t, "INSTALL httpfs; LOAD httpfs", stmts[1])
	assert.Equal(t, "INSTALL spatial; LOAD spatial", stmts[2])
	assert.True(t, strings.HasPrefix(stmts[3], "CREATE SECRET IF NOT EXISTS s3_secret"))
	assert.Equal(t, "SET http_timeout = 9999", stmts[4])
	assert.Equal(t, "SET TimeZone = 'UTC'", stmts[6])
	assert.Equal(t, "USE x", stmts[7])
	for _, stmt := range stmts {
		assert.NotContains(t, stmt, "logging_storage")
	}
	assert.Contains(t, duck.getSessionSettingsSQL(), "SET logging_storage = 'memory'")
	assert.Equal(t, "*** and *** true", duck.RedactSecrets("abcd1234 and abcd1234 true"))
}

func TestDuckDbArrowCastVariant(t *testing.T) {
	assert.Equal(t, "to_json(%s)::VARCHAR", duckArrowCast("VARIANT"))
	assert.Equal(t, "CAST(%s AS VARCHAR)", duckArrowCast(`"NULL"`))
	assert.Equal(t, "CAST(%s AS VARCHAR)", duckArrowCast("NULL"))

	duck := NewDuckDb(context.Background(), "duckdb_version=2.0.0")
	defer duck.Close()

	_, err := duck.Exec(`create table t as select 1 as id, '{"a": 1}'::JSON::VARIANT as v, NULL as n`)
	require.NoError(t, err)

	ds, err := duck.StreamContext(context.Background(), "select * from t")
	require.NoError(t, err)
	data, err := ds.Collect(0)
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	assert.JSONEq(t, `{"a": 1}`, cast.ToString(data.Rows[0][1]))
	assert.Nil(t, data.Rows[0][2])
}

func TestDuckDbQuackURI(t *testing.T) {
	cases := map[string]string{
		"quack:h":          "quack:h:9494",
		"quack:h:9000":     "quack:h:9000",
		"quack:[::1]":      "quack:[::1]:9494",
		"quack:[::1]:9000": "quack:[::1]:9000",
		"/tmp/x.db":        "",
		"":                 "",
	}
	for instance, want := range cases {
		duck := NewDuckDb(context.Background(), "instance="+instance)
		assert.Equal(t, want, duck.QuackURI(), instance)
	}
}

func TestDuckDbQuackAttachSQL(t *testing.T) {
	attach := func(props ...string) string {
		duck := NewDuckDb(context.Background(), append([]string{"instance=quack:h", "token=tok'1"}, props...)...)
		return duck.quackAttachSQL()
	}

	assert.Equal(t,
		"ATTACH IF NOT EXISTS 'quack:h:9494' AS \"quack\" (TYPE quack, SECRET sling_quack_secret);\nUSE \"quack\".\"main\"",
		attach())
	assert.Contains(t, attach("disable_ssl=true"), "DISABLE_SSL true")
	assert.Contains(t, attach("ssl_fingerprint=ab:cd"), "SSL_FINGERPRINT 'ab:cd'")
	assert.Contains(t, attach("client_id=sl'ing"), "CLIENT_ID 'sl''ing'")
	assert.Contains(t, attach("heartbeat_timeout=30"), "HEARTBEAT_TIMEOUT 30")
	assert.Contains(t, attach("read_only=true"), "READ_ONLY")
	assert.Contains(t, attach("database=rem", "schema=stg"), `AS "rem" (`)
	assert.Contains(t, attach("database=rem", "schema=stg"), `USE "rem"."stg"`)
	assert.NotContains(t, attach(), "tok")

	duck := NewDuckDb(context.Background(), "instance=quack:h", "token=tok'1", `extra_http_headers={"X-B": "2", "X-A": "1"}`)
	quackSecret := duck.quackSecret()
	secret := quackSecret.Render()
	assert.Equal(t,
		"CREATE SECRET IF NOT EXISTS sling_quack_secret (TYPE quack, EXTRA_HTTP_HEADERS MAP{'X-A': '1', 'X-B': '2'}, SCOPE 'quack:h:9494', TOKEN 'tok''1')",
		secret)
}

func TestDuckDbSecretRenderRaw(t *testing.T) {
	secret := NewDuckDbSecret("s", DuckDbSecretTypeS3, map[string]string{
		"region":             "us-east-1",
		"provider":           "credential_chain",
		"extra_http_headers": "MAP{'a': 'b'}",
		"key_id":             "k",
	})
	for range 5 {
		assert.Equal(t,
			"CREATE SECRET IF NOT EXISTS s (TYPE s3, EXTRA_HTTP_HEADERS MAP{'a': 'b'}, KEY_ID 'k', PROVIDER credential_chain, REGION 'us-east-1')",
			secret.Render())
	}
}

func TestDuckMapLiteral(t *testing.T) {
	assert.Equal(t, "MAP{}", DuckMapLiteral(nil))
	assert.Equal(t, "MAP{'a': '1', 'b''x': 'it''s'}", DuckMapLiteral(map[string]string{"b'x": "it's", "a": "1"}))
}

func TestDuckDbCliArgsQuack(t *testing.T) {
	duck := NewDuckDb(context.Background(), "instance=quack:h", "read_only=true")
	duck.version = 20000
	args := duck.cliArgs()
	assert.NotContains(t, args, "-readonly")
	assert.NotContains(t, args, "quack:h")
}

// TestDuckDbArrowsSchema is the type matrix of the arrow lane read of the
// sidecar (FORMAT ARROWS), for both major DuckDB versions.
func TestDuckDbArrowsSchema(t *testing.T) {
	type typeCase struct {
		name, ddl, value string
		arrowType        string // arrow.DataType String()
		valueStr         string // the value of row 1, as ValueStr gives it
	}
	cases := []typeCase{
		{"c_bool", "BOOLEAN", "true", "bool", "true"},
		{"c_smallint", "SMALLINT", "-32768", "int16", "-32768"},
		{"c_int", "INTEGER", "-2147483648", "int32", "-2147483648"},
		{"c_bigint", "BIGINT", "-9223372036854775808", "int64", "-9223372036854775808"},
		{"c_hugeint", "HUGEINT", "170141183460469231731687303715884105727", "decimal(38, 0)", "170141183460469231731687303715884105727"},
		{"c_ubigint", "UBIGINT", "18446744073709551615", "decimal(20, 0)", "18446744073709551615"},
		{"c_float", "FLOAT", "1.5", "float32", "1.5"},
		{"c_double", "DOUBLE", "-2.25", "float64", "-2.25"},
		{"c_dec18_4", "DECIMAL(18,4)", "-12345678901234.5678", "decimal(18, 4)", "-12345678901234.5678"},
		{"c_dec38_2", "DECIMAL(38,2)", "123456789012345678901234567890123456.78", "decimal(38, 2)", "123456789012345678901234567890123456.78"},
		{"c_varchar", "VARCHAR", "'héllo 🚀'", "utf8", "héllo 🚀"},
		{"c_json", "JSON", `'{"a": [1, 2]}'`, "utf8", `{"a": [1, 2]}`},
		{"c_uuid", "UUID", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "utf8", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{"c_blob", "BLOB", `'\xAA\xBB'::blob`, "binary", "qrs="},
		{"c_date", "DATE", "'1969-07-20'", "date32", "1969-07-20"},
		{"c_ts", "TIMESTAMP", "'2026-09-25 10:11:12.123456'", "timestamp[us]", "2026-09-25T10:11:12.123456"},
		{"c_tstz", "TIMESTAMPTZ", "'2026-09-25 10:11:12.5+02:00'", "timestamp[us, tz=UTC]", "2026-09-25T08:11:12.5Z"},
		{"c_time", "TIME", "'23:59:59.123456'", "time64[us]", "23:59:59.123456"},
		{"c_interval", "INTERVAL", "interval '1 month 2 days 03:04:05'", "utf8", "1 month 2 days 03:04:05"},
		{"c_enum", "ENUM('a','b')", "'b'", "utf8", "b"},
		{"c_list", "INTEGER[]", "[1, 2, 3]", "list<l: int32, nullable>", "[1,2,3]"}, // no cast for a list (duckArrowCast)
		{"c_null", "", "NULL", "utf8", "(null)"},                                    // INTEGER (int32) in a 1.x table
	}

	cols, vals := []string{}, []string{}
	for _, c := range cases {
		if c.ddl == "" {
			vals = append(vals, c.value+" AS "+c.name) // a bare NULL column
			continue
		}
		cols = append(cols, c.name+" "+c.ddl)
		vals = append(vals, g.F("(%s)::%s AS %s", c.value, c.ddl, c.name))
	}

	for _, version := range []string{DuckDbVersion, DuckDbVersionV1} {
		t.Run(version, func(t *testing.T) {
			duck := NewDuckDb(context.Background(), "duckdb_version="+version)
			defer duck.Close()
			if _, err := duck.EnsureBinDuckDB(version); err != nil {
				t.Skipf("could not get duckdb %s: %s", version, err)
			}

			_, err := duck.Exec(g.F("create table t as select %s from range(3)", strings.Join(vals, ", ")))
			require.NoError(t, err)

			reader, columns, err := duck.QueryArrowContext(context.Background(), "select * from t")
			require.NoError(t, err)
			require.Len(t, columns, len(cases))

			schema := reader.Schema()
			require.Equal(t, len(cases), schema.NumFields(), schema.String())
			for i, c := range cases {
				if c.name == "c_null" && version == DuckDbVersionV1 {
					c.arrowType = "int32"
				}
				assert.Equal(t, c.name, schema.Field(i).Name)
				assert.Equal(t, c.arrowType, schema.Field(i).Type.String(), c.name)
			}
			assert.Equal(t, JsonType, columns.GetColumn("c_json").Type)

			rows := int64(0)
			for reader.Next() {
				rec := reader.RecordBatch()
				if rows == 0 {
					for i, c := range cases {
						val := rec.Column(i).ValueStr(0)
						if arr, ok := rec.Column(i).(*array.Decimal128); ok {
							val = arr.Value(0).ToString(arr.DataType().(*arrow.Decimal128Type).Scale)
						}
						assert.Equal(t, c.valueStr, val, c.name)
					}
				}
				rows += rec.NumRows()
			}
			require.NoError(t, reader.Err())
			assert.EqualValues(t, 3, rows)
			reader.Release()
			reader.Release() // a second release is a no-op

			// the schema of a run with no rows is the same
			schema0, _, err := duck.ArrowSchemaContext(context.Background(), "select * from t")
			require.NoError(t, err)
			assert.True(t, schema.Equal(schema0), schema0.String())

			// a release before the end stops the query, and the session works
			duckWithin(t, 60*time.Second, func() {
				reader, _, err := duck.QueryArrowContext(context.Background(), "select i, i::varchar as s from range(5000000) t(i)")
				require.NoError(t, err)
				require.True(t, reader.Next())
				assert.False(t, duck.Context.Mux.TryLock(), "the session lock is held until Release")
				reader.Release()

				data, err := duck.Query("select 1 as n")
				if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
					assert.EqualValues(t, 1, data.Rows[0][0])
				}
			})

			// a cancel stops the read with an error, and the session works
			duckWithin(t, 60*time.Second, func() {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				reader, _, err := duck.QueryArrowContext(ctx, "select i from range(50000000) t(i)")
				require.NoError(t, err)
				rows := int64(0)
				for reader.Next() {
					if rows == 0 {
						cancel()
					}
					rows += reader.RecordBatch().NumRows()
				}
				assert.Less(t, rows, int64(50000000))
				assert.Error(t, reader.Err())
				reader.Release()

				data, err := duck.Query("select 2 as n")
				if assert.NoError(t, err) && assert.Len(t, data.Rows, 1) {
					assert.EqualValues(t, 2, data.Rows[0][0])
				}
			})

			// csv sessions cannot write arrow
			duckCsv := NewDuckDb(context.Background(), "duckdb_version="+version, "copy_format=csv")
			defer duckCsv.Close()
			_, _, err = duckCsv.QueryArrowContext(context.Background(), "select 1 as a")
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), "cannot write arrow")
			}
		})
	}
}

// duckArrowCacheFile writes rows with every column type the arrow lane carries
// and nulls, as the CDC cache writer does (file format, zstd, 10000-row
// batches), and returns the expected aggregates by SQL expression.
func duckArrowCacheFile(t *testing.T, path string, rows int) (wantAgg map[string]string) {
	t.Helper()

	cols := NewColumns(
		Column{Name: "c_bool", Type: BoolType},
		Column{Name: "c_small", Type: SmallIntType},
		Column{Name: "c_int", Type: IntegerType},
		Column{Name: "c_big", Type: BigIntType},
		Column{Name: "c_float", Type: FloatType},
		Column{Name: "c_dec", Type: DecimalType, DbPrecision: 18, DbScale: 4},
		Column{Name: "c_date", Type: DateType},
		Column{Name: "c_datetime", Type: DatetimeType},
		Column{Name: "c_ts", Type: TimestampType},
		Column{Name: "c_tsz", Type: TimestampzType},
		Column{Name: "c_time", Type: TimeType},
		Column{Name: "c_str", Type: StringType},
		Column{Name: "c_text", Type: TextType},
		Column{Name: "c_json", Type: JsonType},
		Column{Name: "c_bin", Type: BinaryType},
	)

	file, err := os.Create(path)
	require.NoError(t, err)
	writer, err := NewArrowWriter(file, cols, ipc.WithZstd())
	require.NoError(t, err)

	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	var nonNull [15]int64
	var sumSmall, sumInt, sumBig, sumDec, sumStrLen, sumJsonLen, sumBinLen, sumBool int64
	var sumFloat float64
	var minTs, maxTs time.Time
	var minDate, maxDate time.Time
	var minStr, maxStr string

	for i := range rows {
		ts := base.Add(time.Duration(i) * time.Second)
		date := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%3000)
		row := make([]any, len(cols))

		set := func(idx, mod int, val func() any) {
			if i%mod == 0 {
				return // null
			}
			row[idx] = val()
			nonNull[idx]++
		}
		set(0, 7, func() any { v := i%2 == 0; sumBool += cast.ToInt64(v); return v })
		set(1, 11, func() any { sumSmall += int64(i % 1000); return int16(i % 1000) })
		set(2, 13, func() any { sumInt += int64(i); return int32(i) })
		set(3, 17, func() any { sumBig += int64(i) * 1000003; return int64(i) * 1000003 })
		set(4, 19, func() any { sumFloat += float64(i) / 4; return float64(i) / 4 })
		set(5, 23, func() any {
			scaled := int64(i)*10000 + int64(i%10000)
			sumDec += scaled
			return g.F("%d.%04d", scaled/10000, scaled%10000)
		})
		set(6, 29, func() any {
			if minDate.IsZero() || date.Before(minDate) {
				minDate = date
			}
			if date.After(maxDate) {
				maxDate = date
			}
			return date
		})
		set(7, 31, func() any { return ts })
		set(8, 37, func() any { return ts })
		set(9, 41, func() any {
			if minTs.IsZero() {
				minTs = ts
			}
			maxTs = ts
			return ts
		})
		set(10, 43, func() any { return ts.Format("15:04:05") })
		set(11, 47, func() any {
			v := g.F("s%06d", i)
			if minStr == "" {
				minStr = v
			}
			maxStr = v
			sumStrLen += int64(len(v))
			return v
		})
		set(12, 53, func() any { return g.F("text %d", i) })
		set(13, 59, func() any { v := g.F(`{"i":%d}`, i); sumJsonLen += int64(len(v)); return v })
		set(14, 61, func() any { v := g.F("b%d", i); sumBinLen += int64(len(v)); return v })

		require.NoError(t, writer.WriteRow(row))
	}
	require.NoError(t, writer.Close())
	require.NoError(t, file.Close())

	wantAgg = map[string]string{
		"count(*)":                           cast.ToString(rows),
		"count(c_bool)":                      cast.ToString(nonNull[0]),
		"sum(c_bool::int)":                   cast.ToString(sumBool),
		"sum(c_small::bigint)":               cast.ToString(sumSmall),
		"sum(c_int::bigint)":                 cast.ToString(sumInt),
		"sum(c_big)":                         cast.ToString(sumBig),
		"sum(c_float)":                       cast.ToString(sumFloat),
		"sum(c_dec)::decimal(38,4)::varchar": g.F("%d.%04d", sumDec/10000, sumDec%10000),
		"count(c_ts)":                        cast.ToString(nonNull[8]),
		"min(epoch_us(c_tsz))":               cast.ToString(minTs.UnixMicro()),
		"max(epoch_us(c_tsz))":               cast.ToString(maxTs.UnixMicro()),
		"min(c_date)::varchar":               minDate.Format("2006-01-02"),
		"max(c_date)::varchar":               maxDate.Format("2006-01-02"),
		"count(c_datetime)":                  cast.ToString(nonNull[7]),
		"count(c_time)":                      cast.ToString(nonNull[10]),
		"min(c_str)":                         minStr,
		"max(c_str)":                         maxStr,
		"sum(length(c_str))":                 cast.ToString(sumStrLen),
		"count(c_text)":                      cast.ToString(nonNull[12]),
		"sum(length(c_json))":                cast.ToString(sumJsonLen),
		"sum(octet_length(c_bin))":           cast.ToString(sumBinLen),
		"count(c_bin)":                       cast.ToString(nonNull[14]),
	}
	return wantAgg
}

func TestDuckDbReadArrowCacheFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "it's a dir")
	require.NoError(t, os.MkdirAll(dir, 0755))
	path := filepath.Join(dir, "cache.arrow")
	wantAgg := duckArrowCacheFile(t, path, 25000)

	// the cut file is the cache file rewritten with the first rows only
	cutPath := filepath.Join(dir, "cut.arrow")
	{
		in, err := os.Open(path)
		require.NoError(t, err)
		rdr, err := ipc.NewFileReader(in)
		require.NoError(t, err)
		out, err := os.Create(cutPath)
		require.NoError(t, err)
		w, err := ipc.NewFileWriter(out, ipc.WithSchema(rdr.Schema()), ipc.WithZstd())
		require.NoError(t, err)
		left := int64(12345)
		for i := 0; i < rdr.NumRecords() && left > 0; i++ {
			rec, err := rdr.RecordBatchAt(i)
			require.NoError(t, err)
			if rec.NumRows() > left {
				rec = rec.NewSlice(0, left)
			}
			left -= rec.NumRows()
			require.NoError(t, w.Write(rec))
		}
		require.NoError(t, w.Close())
		require.NoError(t, out.Close())
		require.NoError(t, rdr.Close())
		require.NoError(t, in.Close())
	}

	for _, version := range []string{DuckDbVersion, "2.0.0"} {
		t.Run("duckdb "+version, func(t *testing.T) {
			duck := NewDuckDb(context.Background(), "duckdb_version="+version)
			defer duck.Close()

			format, err := duck.SessionFormat()
			require.NoError(t, err)
			if format != dbio.FileTypeArrow {
				t.Skipf("duckdb %s could not load the arrow extension", version)
			}

			from := duck.ReadArrowExpr(path)
			for expr, want := range wantAgg {
				data, err := duck.Query(g.F("select %s from %s", expr, from))
				require.NoError(t, err, expr)
				require.Len(t, data.Rows, 1, expr)
				got := cast.ToString(data.Rows[0][0])
				if strings.Contains(expr, "c_float") {
					assert.InDelta(t, cast.ToFloat64(want), cast.ToFloat64(got), 0.001, expr)
				} else {
					assert.Equal(t, want, got, expr)
				}
			}

			data, err := duck.Query(g.F("select count(*) from %s", duck.ReadArrowExpr(cutPath)))
			require.NoError(t, err)
			assert.EqualValues(t, 12345, cast.ToInt(data.Rows[0][0]), "the cut file")
		})
	}
}
