package sling

import (
	"database/sql"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createTableConn is a target with a gap between the existence check and the
// create, as on ClickHouse Cloud. With hidden, the catalog never shows a
// table.
type createTableConn struct {
	database.Connection
	mu      sync.Mutex
	tables  map[string]bool
	creates int
	gap     time.Duration
	hidden  bool

	typ        dbio.Type // defaults to ClickHouse
	props      map[string]string
	getSchemas atomic.Int32
	execs      atomic.Int32
	drops      atomic.Int32
}

func (c *createTableConn) DropTable(names ...string) error {
	c.drops.Add(int32(len(names)))
	return nil
}

func (c *createTableConn) GetType() dbio.Type {
	if c.typ != "" {
		return c.typ
	}
	return dbio.TypeDbClickhouse
}

func (c *createTableConn) GetProp(key ...string) string { return c.props[strings.Join(key, "")] }

func (c *createTableConn) Exec(sql string, args ...any) (sql.Result, error) {
	c.execs.Add(1)
	return nil, nil
}

func (c *createTableConn) GetSchemas() (iop.Dataset, error) {
	c.getSchemas.Add(1)
	data := iop.NewDataset(iop.NewColumnsFromFields("schema_name"))
	data.Append([]any{"main"})
	return data, nil
}

func (c *createTableConn) GenerateDDL(table database.Table, data iop.Dataset, temporary bool) (string, error) {
	return "create table " + table.FullName(), nil
}

func (c *createTableConn) GetTemplateValue(path string) string { return "already exists" }

func (c *createTableConn) TableExists(table database.Table) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tables[table.FullName()] && !c.hidden, nil
}

func (c *createTableConn) ExecMulti(sqls ...string) (sql.Result, error) {
	time.Sleep(c.gap)
	name := strings.TrimPrefix(sqls[0], "create table ")

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tables[name] {
		err := g.Error("Code: 57. DB::Exception: Table %s already exists. (TABLE_ALREADY_EXISTS)", name)
		return nil, g.Error(err, "Could not execute SQL") // as BaseConn.ExecMulti
	}
	c.tables[name] = true
	c.creates++
	return nil, nil
}

// createInChunks runs createTableIfNotExists from n chunks at the same time.
func createInChunks(t *testing.T, conn *createTableConn, n int) (created int, errs []error) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			table := database.Table{Name: "big_table", Schema: "main", Dialect: dbio.TypeDbClickhouse}
			<-start
			ok, err := createTableIfNotExists(conn, iop.Dataset{}, &table, false)

			mu.Lock()
			defer mu.Unlock()
			if ok {
				created++
			}
			if err != nil {
				errs = append(errs, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	return
}

func TestCreateTableIfNotExists_Chunks(t *testing.T) {
	t.Run("the chunks of a run create the table once", func(t *testing.T) {
		conn := &createTableConn{tables: map[string]bool{}, gap: 20 * time.Millisecond}
		created, errs := createInChunks(t, conn, 4)
		require.Empty(t, errs)
		assert.Equal(t, 1, created)
		assert.Equal(t, 1, conn.creates)
	})

	t.Run("a catalog that does not show the new table yet", func(t *testing.T) {
		conn := &createTableConn{tables: map[string]bool{}, gap: 50 * time.Millisecond, hidden: true}
		created, errs := createInChunks(t, conn, 4)
		require.Empty(t, errs)
		assert.Equal(t, 1, created)
	})

	t.Run("a table that a different process created is an error", func(t *testing.T) {
		table := database.Table{Name: "big_table", Schema: "main", Dialect: dbio.TypeDbClickhouse}
		conn := &createTableConn{tables: map[string]bool{table.FullName(): true}, hidden: true}
		_, err := createTableIfNotExists(conn, iop.Dataset{}, &table, false)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "A concurrent process created it")
		assert.ErrorAs(t, err, new(tableExistsError), "createTable accepts it for a chunk")
	})

	t.Run("a chunk accepts a table that a different process created", func(t *testing.T) {
		table := database.Table{Name: "big_table", Schema: "main", Dialect: dbio.TypeDbClickhouse}
		conn := &createTableConn{tables: map[string]bool{table.FullName(): true}, hidden: true}

		chunk := &TaskExecution{Config: &Config{}}
		chunk.Config.Source.Options = &SourceOptions{ChunkCount: g.Ptr(4)}
		created, err := createTable(chunk, conn, table, iop.Dataset{}, false)
		require.NoError(t, err)
		assert.False(t, created)

		_, err = createTable(&TaskExecution{Config: &Config{Source: Source{Options: &SourceOptions{}}}}, conn, table, iop.Dataset{}, false)
		require.Error(t, err, "a stream without chunks keeps the error")
		assert.Contains(t, err.Error(), "A concurrent process created it")
	})

	assert.Empty(t, tableCreates.entries, "an entry stays after its last holder")
}

func TestCreateSchemaIfNotExists_Schemaless(t *testing.T) {
	fb := &createTableConn{typ: dbio.Type("firebird")}

	created, err := createSchemaIfNotExists(fb, "")
	require.NoError(t, err)
	assert.False(t, created)
	assert.Zero(t, fb.getSchemas.Load())
	assert.Zero(t, fb.execs.Load())

	created, err = createSchemaIfNotExists(fb, "main")
	require.NoError(t, err, "the schema is ignored")
	assert.False(t, created)
	assert.Zero(t, fb.getSchemas.Load())
	assert.Zero(t, fb.execs.Load())

	// other types still need a schema
	pg := &createTableConn{typ: dbio.TypeDbPostgres}
	_, err = createSchemaIfNotExists(pg, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "did not specify schema")
}

func TestPrepareFinalKeepsNewTable(t *testing.T) {
	table := database.Table{Name: "snap", Schema: "main", Dialect: dbio.TypeDbClickhouse}
	run := func(mode Mode, createdNow bool) *createTableConn {
		conn := &createTableConn{tables: map[string]bool{table.FullName(): true}}
		cfg := &Config{Mode: mode, Source: Source{Options: &SourceOptions{}}}
		cfg.Target.Options = &TargetOptions{}
		df := &iop.Dataflow{Columns: iop.NewColumnsFromFields("id")}
		err := prepareFinal(&TaskExecution{Config: cfg}, cfg, conn, table, df, createdNow)
		require.NoError(t, err)
		return conn
	}

	assert.Zero(t, run(FullRefreshMode, true).drops.Load(), "a table made in this run stays")
	assert.Equal(t, int32(1), run(FullRefreshMode, false).drops.Load(), "an old table is dropped")
	assert.Zero(t, run(TruncateMode, false).drops.Load(), "truncate does not drop")
	assert.Equal(t, int32(1), run(TruncateMode, false).execs.Load(), "truncate runs the truncate SQL")
}
