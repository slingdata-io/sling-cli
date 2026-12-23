package database

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/spf13/cast"
)

func TestOracleInsertBatchStreamLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int64
		want  []int
	}{
		{"one row per statement", 1, []int{1, 1, 1, 1}},
		{"bind cap takes precedence", 500, []int{333, 1}},
		{"no configured limit", 0, []int{333, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oracle, err := NewConn("oracle://localhost:1521/test")
			if err != nil {
				t.Fatal(err)
			}
			columns := iop.NewColumnsFromFields("a", "b", "c", "d", "e", "f")
			ds := iop.NewDatastream(columns)
			batch := ds.NewBatch(columns)
			rowCount := 334
			if tc.limit == 1 {
				rowCount = 4
			}
			for i := 0; i < rowCount; i++ {
				batch.Push([]any{i, i, i, i, i, i})
			}
			ds.Close()

			// A queued batch can already contain rows when target options are applied.
			ds.Sp.Config.BatchLimit = tc.limit
			batch.Limit = tc.limit
			recorder := &oracleInsertRecorder{}
			db := sql.OpenDB(recorder)
			defer db.Close()
			conn := &oracleBatchTestConn{Connection: oracle, columns: columns, db: db}

			count, err := InsertBatchStream(conn, nil, "target", ds)
			if err != nil || count != uint64(rowCount) {
				t.Fatalf("inserted %d of %d rows: %v", count, rowCount, err)
			}
			if !slices.Equal(recorder.rows, tc.want) {
				t.Errorf("rows per INSERT ALL = %v, want %v", recorder.rows, tc.want)
			}
		})
	}
}

type oracleBatchTestConn struct {
	Connection
	columns iop.Columns
	db      *sql.DB
}

func (c *oracleBatchTestConn) GetColumns(string, ...string) (iop.Columns, error) {
	return c.columns, nil
}

func (c *oracleBatchTestConn) Prepare(query string) (*sql.Stmt, error) {
	return c.db.Prepare(query)
}

type oracleInsertRecorder struct {
	driver.Connector
	driver.Conn
	rows []int
}

func (r *oracleInsertRecorder) Connect(_ context.Context) (driver.Conn, error) { return r, nil }
func (r *oracleInsertRecorder) Close() error                                   { return nil }

func (r *oracleInsertRecorder) Prepare(query string) (driver.Stmt, error) {
	r.rows = append(r.rows, strings.Count(query, "INTO target "))
	return oracleInsertTestStmt{}, nil
}

type oracleInsertTestStmt struct{ driver.Stmt }

func (oracleInsertTestStmt) Close() error  { return nil }
func (oracleInsertTestStmt) NumInput() int { return -1 }
func (oracleInsertTestStmt) Exec(args []driver.Value) (driver.Result, error) {
	return driver.RowsAffected(len(args) / 6), nil
}

func TestSQLiteBulkImportStreamKeepsAllBatches(t *testing.T) {
	if _, err := EnsureBinSQLite(); err != nil {
		t.Fatal(err) // the cursor fallback hides the defect
	}

	two := []string{"id", "name"}
	three := []string{"id", "name", "extra"}
	type batch struct {
		cols []string
		rows int
	}

	for _, tc := range []struct {
		name    string
		batches []batch
	}{
		{"queued batches", []batch{{two, 100}, {two, 100}, {two, 100}}},
		{"empty first batch", []batch{{two, 0}, {two, 100}}},
		{"column added after an empty batch", []batch{{two, 100}, {three, 0}, {three, 100}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := NewConn("sqlite://" + filepath.Join(t.TempDir(), "test.db"))
			if err != nil {
				t.Fatal(err)
			}
			if err = conn.Connect(); err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err = conn.Exec("create table t (id integer, name text, extra text)"); err != nil {
				t.Fatal(err)
			}

			ds := iop.NewDatastream(iop.NewColumnsFromFields(tc.batches[len(tc.batches)-1].cols...))
			total := 0
			for _, b := range tc.batches {
				queued := ds.NewBatch(iop.NewColumnsFromFields(b.cols...))
				for range b.rows {
					row := []any{total, "name", "extra"}
					queued.Push(row[:len(b.cols)])
					total++
				}
			}
			ds.Close()

			count, err := conn.BulkImportStream("main.t", ds)
			if err != nil || count != uint64(total) {
				t.Fatalf("loaded %d of %d rows: %v", count, total, err)
			}

			data, err := conn.Query("select count(distinct id), sum(name = 'name'), sum(extra = 'extra') from t")
			if err != nil {
				t.Fatal(err)
			}
			extra := 0
			if last := tc.batches[len(tc.batches)-1]; len(last.cols) == 3 {
				extra = last.rows
			}
			got := data.Rows[0]
			if cast.ToInt(got[0]) != total || cast.ToInt(got[1]) != total || cast.ToInt(got[2]) != extra {
				t.Errorf("ids, names, extras = %v, want %d, %d, %d", got, total, total, extra)
			}
		})
	}
}

func TestBulkImportFlowUnreadRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		skip    int
		wantErr string
	}{
		{"all batches read", 0, ""},
		{"first batch not read", 1, "read 200 of the 300 rows"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			columns := iop.NewColumnsFromFields("id")
			ds := iop.NewDatastream(columns)
			for range 3 {
				batch := ds.NewBatch(columns)
				for i := range 100 {
					batch.Push([]any{i})
				}
			}
			ds.SetReady()
			ds.Close()
			df, err := iop.MakeDataFlow(ds)
			if err != nil {
				t.Fatal(err)
			}

			conn := &skipBatchTestConn{skip: tc.skip}
			self := Connection(conn)
			conn.instance = &self
			conn.setContext(t.Context(), 1)

			_, err = conn.BulkImportFlow("main.t", df)
			if tc.wantErr == "" && err != nil {
				t.Fatal(err)
			} else if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

// skipBatchTestConn takes the first batches from the stream and does not read them.
type skipBatchTestConn struct {
	BaseConn
	skip int
}

func (c *skipBatchTestConn) BulkImportStream(_ string, ds *iop.Datastream) (uint64, error) {
	for batch := range ds.BatchChan {
		if c.skip > 0 {
			c.skip--
			continue
		}
		for range batch.Rows() {
		}
	}
	return ds.Count, nil
}
