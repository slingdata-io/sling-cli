package database

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/filesys"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

// DuckDbConn is a Duck DB connection
type DuckDbConn struct {
	BaseConn
	URL string

	duck *iop.DuckDb

	extensions []string // from the 'extensions' property

	// the session statements that ran on the ADBC connection (0 = none)
	adbcSessionGen uint64
	adbcSessionMu  sync.Mutex

	// arrow lane read of the CLI sidecar, set by the gate (ADBC has its own)
	laneRead laneReader

	isInteractive bool

	txID int // the sidecar transaction that this connection opened, 0 when none
}

var DuckDbUseTempFile = false
var DuckDbMux = sync.Mutex{}
var DuckDbFileContext = map[string]*g.Context{} // so that collision doesn't happen
var DuckDbFileCmd = map[string]*exec.Cmd{}
var duckDbReadOnlyHint = "/* -readonly */"

// Init initiates the object
func (conn *DuckDbConn) Init() error {

	conn.BaseConn.URL = conn.URL
	conn.BaseConn.Type = dbio.TypeDbDuckDb
	if strings.HasPrefix(conn.URL, "motherduck") || strings.HasPrefix(conn.URL, "duckdb://md:") {
		conn.BaseConn.Type = dbio.TypeDbMotherDuck
	}

	// init duckdb instance
	conn.duck = iop.NewDuckDb(conn.Context().Ctx, g.MapToKVArr(conn.properties)...)

	// before BaseConn.Init, so that the ADBC libduckdb gets the same version
	if file := conn.GetProp("instance"); conn.BaseConn.Type == dbio.TypeDbDuckDb && file != ":memory:" && !strings.HasPrefix(file, "quack:") {
		conn.duck.PinFileVersion(file)
	}

	if err := conn.initExtensions(); err != nil {
		return err
	}

	instance := Connection(conn)
	conn.BaseConn.instance = &instance

	return conn.BaseConn.Init()
}

// GetURL returns the processed URL
func (conn *DuckDbConn) GetURL(newURL ...string) string {
	connURL := conn.BaseConn.URL
	if len(newURL) > 0 {
		connURL = newURL[0]
	}
	URL := strings.ReplaceAll(
		connURL,
		"duckdb://",
		"",
	)
	URL = strings.ReplaceAll(
		URL,
		"motherduck://",
		"md:",
	)
	return URL
}

// DuckDb returns the DuckDb instance
func (conn *DuckDbConn) DuckDb() *iop.DuckDb {
	return conn.duck
}

// GenerateDDL builds the CREATE TABLE plus post-CREATE indexes and column
// comments (covers DuckDB, DuckLake and MotherDuck).
func (conn *DuckDbConn) GenerateDDL(table Table, data iop.Dataset, temporary bool) (string, error) {
	// a file-export staging conn (geometry_as_varchar) stores geometry as hex
	// WKB varchar; the copy projection parses it at export
	if cast.ToBool(conn.GetProp("geometry_as_varchar")) {
		data.Columns = append(iop.Columns{}, data.Columns...)
		for i := range data.Columns {
			if data.Columns[i].Type.IsGeometry() {
				data.Columns[i].Type = iop.TextType
				data.Columns[i].DbType = "varchar"
			}
		}
	}

	ddl, err := conn.BaseConn.GenerateDDL(table, data, temporary)
	if err != nil {
		return ddl, g.Error(err)
	}

	// a temp table is local to the client, so the staging table of a Quack
	// target is a normal remote table (the name has a random suffix)
	if temporary && conn.isQuack() {
		ddl = strings.Replace(ddl, "create temp table", "create table", 1)
	}

	ddl, err = table.AddPrimaryKeyToDDL(ddl, data.Columns)
	if err != nil {
		return ddl, g.Error(err)
	}

	if conn.isQuack() {
		// Quack 2.0.0 cannot run CREATE INDEX on a remote catalog
		if !temporary && len(table.Indexes(data.Columns)) > 0 {
			g.Warn("indexes are not supported on a Quack server, skipping them for %s", table.FullName())
		}
		ddl = appendColumnComments(strings.TrimSpace(ddl), conn, table, data, temporary)
	} else {
		ddl = appendIndexesAndComments(strings.TrimSpace(ddl), conn, table, data, temporary)
	}

	return strings.TrimSpace(ddl), nil
}

// GetTableColumns falls back to a query for a view on a Quack server, because
// its information_schema has no columns for remote views.
func (conn *DuckDbConn) GetTableColumns(table *Table, fields ...string) (columns iop.Columns, err error) {
	columns, err = conn.BaseConn.GetTableColumns(table, fields...)
	if err == nil || !conn.isQuack() || table.IsQuery() {
		return columns, err
	}

	// a missing table also has no columns: fall back only for an existing object
	exists, qErr := conn.Query(g.F(
		"select 1 from information_schema.tables where table_schema = '%s' and table_name = '%s'"+noDebugKey,
		strings.ReplaceAll(table.Schema, "'", "''"), strings.ReplaceAll(table.Name, "'", "''"),
	))
	if qErr != nil || len(exists.Rows) == 0 {
		return columns, err
	}

	query, qErr := ParseTableName("select * from "+table.FDQN(), conn.GetType())
	if qErr != nil {
		return columns, err
	}
	if columns, qErr = conn.GetSQLColumns(query); qErr != nil || len(columns) == 0 {
		return iop.Columns{}, err
	}

	if len(fields) > 0 {
		filtered := iop.Columns{}
		for _, field := range fields {
			col := columns.GetColumn(field)
			if col == nil {
				return iop.Columns{}, g.Error("provided field '%s' not found in table %s", field, table.FullName())
			}
			filtered = append(filtered, *col)
		}
		columns = filtered
	}
	for i := range columns {
		columns[i].Database, columns[i].Schema, columns[i].Table = table.Database, table.Schema, table.Name
	}
	table.Columns = columns
	return columns, nil
}

func (conn *DuckDbConn) dbPath() (string, error) {
	dbPathU, err := net.NewURL(conn.GetURL())
	if err != nil {
		err = g.Error(err, "could not get duckdb file path")
		return "", err
	}
	dbPath := strings.ReplaceAll(conn.GetURL(), "?"+dbPathU.U.RawQuery, "")
	return dbPath, nil
}

// isQuack reports whether the instance is a remote Quack server (quack:<host>[:<port>]).
func (conn *DuckDbConn) isQuack() bool {
	return conn.duck != nil && conn.duck.QuackURI() != ""
}

// useADBC reports whether this connection runs on its ADBC handle alone.
// DuckDB locks an instance file per process, so a CLI session and an ADBC
// handle cannot both open the same file: the second open fails on the lock,
// and holding one blocks the other. When use_adbc is on, the ADBC handle is
// the engine and every query, read and import goes through it.
func (conn *DuckDbConn) useADBC() bool {
	return conn.BaseConn.UseADBC() && conn.adbc != nil
}

// initExtensions parses and validates the 'extensions' property.
func (conn *DuckDbConn) initExtensions() (err error) {
	conn.extensions, err = iop.ParseDuckDbExtensions(conn.GetProp("extensions"))
	return err
}

// loadExtensions installs and loads the extensions of the 'extensions' property.
// The sidecar loads them again in each new session.
func (conn *DuckDbConn) loadExtensions() error {
	useADBC := conn.useADBC()
	for _, extension := range conn.extensions {
		sql := iop.DuckDbExtensionSQL(extension) + noDebugKey
		var err error
		if useADBC {
			_, err = conn.adbc.ExecMulti(sql)
		} else {
			_, err = conn.duck.Exec(sql)
		}
		if err == nil {
			conn.duck.AddExtension(extension) // the session loads it again
		}
		if err != nil {
			if gErr, ok := err.(*g.ErrType); ok {
				err = gErr.OriginalError() // so that the message below shows first
			}
			return g.Error(err, "could not load duckdb extension '%s' from the 'extensions' property", extension)
		}
	}
	return nil
}

// applyADBCSession runs the session of the DuckDB instance (extensions,
// secrets, settings, session SQL such as the DuckLake ATTACH) on the ADBC
// connection, when it changed since the last run. The CLI sidecar runs the
// same statements at the start of each of its sessions.
func (conn *DuckDbConn) applyADBCSession(ctx context.Context) (err error) {
	if !conn.useADBC() {
		return nil
	}

	conn.adbcSessionMu.Lock()
	defer conn.adbcSessionMu.Unlock()

	stmts, gen := conn.duck.SessionStatements()
	if gen == conn.adbcSessionGen {
		return nil
	}

	for i := range stmts {
		stmts[i] = stmts[i] + noDebugKey
	}
	if _, err = conn.adbc.ExecMultiContext(ctx, stmts...); err != nil {
		msg := conn.duck.RedactSecrets(env.Clean(conn.Props(), err.Error()))
		return g.Error("could not run the duckdb session on the ADBC connection: %s", msg)
	}
	conn.adbcSessionGen = gen
	return nil
}

func (conn *DuckDbConn) Connect(timeOut ...int) (err error) {
	if conn.useADBC() {
		if err = conn.adbc.Connect(timeOut...); err != nil {
			return g.Error(err, "could not connect via ADBC")
		}
		conn.adbcSessionMu.Lock()
		conn.adbcSessionGen = 0 // a new ADBC connection has no session
		conn.adbcSessionMu.Unlock()
		if err = conn.loadExtensions(); err != nil {
			return err
		}
		if err = conn.applyADBCSession(conn.Context().Ctx); err != nil {
			return err
		}
		conn.SetProp("connected", "true")
		conn.SetProp("connect_time", cast.ToString(time.Now()))
		g.Debug(`opened "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
		return nil
	}

	connURL := conn.GetURL()

	if !conn.isQuack() {
		dbPath, err := conn.dbPath()
		if err != nil {
			return g.Error(err, "could not get db path")
		} else if conn.GetType() != dbio.TypeDbMotherDuck && !g.PathExists(dbPath) {
			g.Trace("The file %s does not exist, however it will be created if needed.", dbPath)
		}
	}

	connPool.Mux.Lock()
	dbConn, poolOk := connPool.DuckDbs[connURL]
	connPool.Mux.Unlock()

	if poolOk {
		conn.duck = dbConn.duck
	}

	usePool = os.Getenv("USE_POOL") == "TRUE"
	if usePool && !poolOk {
		connPool.Mux.Lock()
		connPool.DuckDbs[connURL] = conn
		connPool.Mux.Unlock()
	}

	if cast.ToBool(conn.duck.GetProp("connected")) {
		return nil
	} else if err = conn.duck.Open(); err != nil {
		return err
	}

	g.Debug(`opened "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))

	conn.SetProp("connected", "true")
	conn.SetProp("connect_time", cast.ToString(time.Now()))

	if conn.GetType() == dbio.TypeDbMotherDuck {
		_, err = conn.Exec("SET autoinstall_known_extensions=1; SET autoload_known_extensions=1;" + noDebugKey)
		if err != nil {
			return g.Error(err, "could not init extensions")
		}
	}

	if err = conn.loadExtensions(); err != nil {
		return err
	}

	if _, _, err = conn.duck.CopyFormat(); err != nil {
		return err
	}

	return nil
}

// sidecarTx reports whether transactions run in the CLI sidecar session.
// ADBC, Quack and LanceDB keep the BaseConn behavior.
func (conn *DuckDbConn) sidecarTx() bool {
	return !conn.useADBC() && !conn.isQuack() && conn.GetType() != dbio.TypeDbLanceDB
}

// MergeInTx reports whether a merge can run in one sidecar transaction.
// DuckDB 1.x rejects the reinsert of a deleted key in the same transaction
// when the table has a unique index that it loaded from disk.
func (conn *DuckDbConn) MergeInTx() bool {
	if !conn.sidecarTx() {
		return true
	}
	return !strings.HasPrefix(conn.duck.ResolveVersion(conn.duck.GetProp("duckdb_version")), "1.")
}

// BeginContext opens a transaction in the sidecar session. The options are
// ignored: DuckDB has one isolation level. When the session already has an
// open transaction (a shared session), the statements run in it.
func (conn *DuckDbConn) BeginContext(ctx context.Context, options ...*sql.TxOptions) (err error) {
	if !conn.sidecarTx() {
		return conn.BaseConn.BeginContext(ctx, options...)
	}
	if err = reconnectIfClosed(conn); err != nil {
		return g.Error(err, "could not reconnect")
	}
	conn.txID, err = conn.duck.BeginTx(ctx)
	return err
}

// Commit commits the sidecar transaction of this connection.
func (conn *DuckDbConn) Commit() error {
	if conn.txID == 0 {
		return conn.BaseConn.Commit()
	}
	txID := conn.txID
	conn.txID = 0
	return conn.duck.CommitTx(conn.Context().Ctx, txID)
}

// Rollback rolls back the sidecar transaction of this connection. It does
// nothing after Commit.
func (conn *DuckDbConn) Rollback() error {
	if conn.txID == 0 {
		return conn.BaseConn.Rollback()
	}
	txID := conn.txID
	conn.txID = 0
	return conn.duck.RollbackTx(conn.Context().Ctx, txID)
}

// ExecContext runs a sql query with context, returns `error`
func (conn *DuckDbConn) ExecMultiContext(ctx context.Context, sqls ...string) (result sql.Result, err error) {
	// connect first, so that session SQL (e.g. DuckLake ATTACH / USE) is set
	if err = reconnectIfClosed(conn); err != nil {
		return nil, g.Error(err, "Could not reconnect")
	}
	if conn.useADBC() {
		if err = conn.applyADBCSession(ctx); err != nil {
			return nil, err
		}
		return conn.adbc.ExecMultiContext(ctx, sqls...)
	}
	stmts := []string{}
	for _, q := range sqls {
		stmts = append(stmts, ParseSQLMultiStatements(q, conn.GetType())...)
	}
	return conn.duck.ExecMultiContext(ctx, stmts...)
}

func (conn *DuckDbConn) ExecContext(ctx context.Context, sql string, args ...interface{}) (result sql.Result, err error) {
	if err = reconnectIfClosed(conn); err != nil {
		return nil, g.Error(err, "Could not reconnect")
	}
	if conn.useADBC() {
		if err = conn.applyADBCSession(ctx); err != nil {
			return nil, err
		}
		return conn.adbc.ExecContext(ctx, sql, args...)
	}
	return conn.duck.ExecContext(ctx, sql, args...)
}

func (conn *DuckDbConn) Close() (err error) {
	// close both, so an ADBC error does not leave the duckdb process open
	var adbcErr error
	if conn.adbc != nil {
		adbcErr = conn.adbc.Close()
	}
	if conn.duck != nil {
		err = conn.duck.Close()
		if err == nil && !cast.ToBool(conn.GetProp("silent")) &&
			cast.ToBool(conn.GetProp("connected")) {
			g.Debug(`closed "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
		}
	}
	conn.SetProp("connected", "false")
	if adbcErr != nil {
		return adbcErr
	}
	return err
}

func (conn *DuckDbConn) StreamRowsContext(ctx context.Context, sql string, options ...map[string]interface{}) (ds *iop.Datastream, err error) {
	if conn.useADBC() {
		if err = conn.applyADBCSession(ctx); err != nil {
			return nil, err
		}
		return conn.adbc.StreamRowsContext(ctx, sql, options...)
	}
	return conn.duck.StreamContext(ctx, sql, options...)
}

// SetArrowLane sets the arrow lane engine. With ADBC, the ADBC handle reads
// the records. Otherwise the CLI sidecar does. A nil lane clears it.
func (conn *DuckDbConn) SetArrowLane(lane iop.ArrowLane, check LaneSchemaCheck) {
	if conn.useADBC() {
		conn.BaseConn.SetArrowLane(lane, check)
		return
	}
	conn.laneRead = laneReader{lane: lane, check: check, describedTypes: true}
}

// HasArrowLane reports whether the connection carries an arrow lane engine.
func (conn *DuckDbConn) HasArrowLane() bool {
	if conn.useADBC() {
		return conn.BaseConn.HasArrowLane()
	}
	return conn.laneRead.lane != nil
}

// ArrowRecordReadReason is "" when the CLI sidecar can give the arrow lane
// its records. Otherwise it tells why not.
func (conn *DuckDbConn) ArrowRecordReadReason() string {
	if !g.In(conn.GetType(), dbio.TypeDbDuckDb, dbio.TypeDbDuckLake, dbio.TypeDbMotherDuck) {
		return g.F("type %s", conn.GetType())
	} else if conn.useADBC() {
		return "use_adbc is on" // the ADBC handle reads the records
	}
	if format, err := conn.duck.SessionFormat(); err != nil {
		return g.F("the duckdb session moves data as csv (%s)", err.Error())
	} else if format != dbio.FileTypeArrow {
		return "the duckdb session moves data as csv"
	}
	return ""
}

// BulkExportStream reads a table or a query. When the gate marked the
// connection as an arrow lane candidate, the CLI sidecar gives Arrow records
// and no row is built. A stage 2 decline reads the rows.
func (conn *DuckDbConn) BulkExportStream(table Table) (ds *iop.Datastream, err error) {
	if conn.useADBC() {
		// the lane read of BaseConn goes straight to the ADBC handle
		if err = conn.applyADBCSession(conn.Context().Ctx); err != nil {
			return nil, err
		}
	} else if conn.laneRead.lane != nil && conn.GetProp("arrow_lane") == "candidate" {
		ds, err = conn.laneExportStream(table)
		if !errors.Is(err, ErrArrowLaneDeclined) {
			return ds, err
		}
	}
	return conn.BaseConn.BulkExportStream(table)
}

// laneExportStream is the lane read of the CLI sidecar. Stage 2 runs on the
// schema of a run with no rows first: a decline after the query starts would
// stop it, and a stop can kill the sidecar.
func (conn *DuckDbConn) laneExportStream(table Table) (ds *iop.Datastream, err error) {
	sql := table.Select()
	ctx := conn.Context().Ctx

	schema, cols, err := conn.duck.ArrowSchemaContext(ctx, sql)
	if err != nil {
		return nil, err
	}

	// a geometry column is read as hex WKB, which DESCRIBE gives as VARCHAR
	tableCols := table.Columns.FieldMap(true)
	for i, col := range cols {
		if j, ok := tableCols[strings.ToLower(col.Name)]; ok && table.Columns[j].Type.IsGeometry() {
			cols[i].Type = iop.GeometryType
		}
	}

	if _, ok, _ := conn.laneRead.accept(schema, cols); !ok {
		return nil, ErrArrowLaneDeclined
	}

	queryContext := g.NewContext(ctx)
	reader, cols, err := conn.duck.QueryArrowContext(queryContext.Ctx, sql)
	if err != nil {
		queryContext.Cancel()
		return nil, err
	}

	// the stream releases the reader, which ends the query
	ds, err = conn.laneRead.stream(queryContext, conn.Self(), sql, reader, cols, func() {})
	if errors.Is(err, ErrArrowLaneDeclined) {
		reader.Release()
		queryContext.Cancel()
	}
	return ds, err
}

// InsertBatchStream inserts a stream into a table in batch
func (conn *DuckDbConn) InsertBatchStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	df, err := iop.MakeDataFlow(ds)
	if err != nil {
		return
	}
	return conn.BulkImportFlow(tableFName, df)
}

// InsertStream demonstrates loading data into a BigQuery table using a file on the local filesystem.
func (conn *DuckDbConn) InsertStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	df, err := iop.MakeDataFlow(ds)
	if err != nil {
		return
	}
	return conn.BulkImportFlow(tableFName, df)
}

// ArrowFileImportReason returns "" when this connection can load a local Arrow
// IPC file with read_arrow, else the reason why not.
func (conn *DuckDbConn) ArrowFileImportReason() string {
	if !g.In(conn.GetType(), dbio.TypeDbDuckDb, dbio.TypeDbDuckLake, dbio.TypeDbMotherDuck) {
		return g.F("target type %s does not load arrow files with read_arrow", conn.GetType())
	}
	if conn.BaseConn.UseADBC() {
		return "use_adbc is on, the ADBC handle loads the data"
	}

	format, _, err := conn.duck.CopyFormat()
	if err != nil {
		return err.Error()
	} else if format != dbio.FileTypeArrow {
		return "copy_format is csv"
	}

	if format, err = conn.duck.SessionFormat(); err != nil {
		return err.Error()
	} else if format != dbio.FileTypeArrow {
		return "duckdb could not load the arrow extension"
	}
	return ""
}

// importArrowFiles loads local Arrow IPC files into a table with read_arrow.
// The file fields map to the dataflow columns by position, and DuckDB casts
// the values to the column types of the table.
func (conn *DuckDbConn) importArrowFiles(tableFName string, df *iop.Dataflow, files []*iop.ArrowFile) (count uint64, err error) {
	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return 0, g.Error(err, "could not get table name for import")
	}

	// loads the extension of the session, one time
	if format, err := conn.duck.SessionFormat(); err != nil {
		return 0, err
	} else if format != dbio.FileTypeArrow {
		return 0, g.Error("duckdb could not load the arrow extension")
	}

	columnNames := lo.Map(df.Columns.Names(), func(col string, i int) string {
		return `"` + col + `"`
	})

	// the sidecar reports the running total_changes of the session, so the
	// rows of one insert are the difference of the total before and after
	totalChanges := func(sql string) (int64, error) {
		result, err := conn.duck.ExecContext(conn.Context().Ctx, sql)
		if err != nil || result == nil {
			return 0, err
		}
		return result.RowsAffected()
	}

	for _, file := range files {
		if n := len(file.Schema.Fields()); n != len(df.Columns) {
			return count, g.Error("arrow file %s has %d fields, the stream has %d", file.Path, n, len(df.Columns))
		}

		before, err := totalChanges("select 1" + noDebugKey)
		if err != nil {
			return count, g.Error(err, "could not read the changes of the duckdb session")
		}

		sql := g.F(`insert into %s (%s) select * from %s`, table.FDQN(), strings.Join(columnNames, ", "), conn.duck.ReadArrowExpr(file.Path))
		total, err := totalChanges(sql)
		if err != nil {
			return count, g.Error(err, "could not insert into %s", tableFName)
		}

		loaded := total - before
		if file.Rows >= 0 && loaded != file.Rows {
			return count, g.Error("arrow file %s loaded %d rows, expected %d", file.Path, loaded, file.Rows)
		}

		count += uint64(loaded)
		file.MarkLoaded(loaded)
		g.Debug("duckdb: loaded arrow file %s into %s (%d rows)", file.Path, tableFName, loaded)
	}

	return count, nil
}

// generateImportSelectExprs returns the select list for an import insert.
// A geometry column that the table stores as native geometry is parsed from
// its hex WKB csv encoding. A non-geometry table column gets plain hex WKB.
// It returns "*" when the stream has no geometry column.
func (conn *DuckDbConn) generateImportSelectExprs(table *Table, columns iop.Columns) (string, error) {
	hasGeometry := false
	for _, col := range columns {
		if col.Type.IsGeometry() {
			hasGeometry = true
			break
		}
	}
	if !hasGeometry {
		return "*", nil
	}

	// information_schema needs the schema name. an unqualified table
	// lives in the current schema.
	if table.Schema == "" {
		data, err := conn.Self().Query("select current_schema() as schema_name")
		if err != nil || len(data.Rows) == 0 {
			return "", g.Error(err, "could not get the current schema for %s", table.FullName())
		}
		table.Schema = cast.ToString(data.Rows[0][0])
	}

	tgtColumns, err := conn.Self().GetColumns(table.FullName())
	if err != nil {
		return "", g.Error(err, "could not get columns of %s", table.FullName())
	}

	nativeGeometry := map[string]bool{} // lower name -> table column is geometry
	for _, col := range tgtColumns {
		nativeGeometry[strings.ToLower(col.Name)] = col.Type.IsGeometry()
	}

	exprs := make([]string, len(columns))
	for i, col := range columns {
		qName := dbio.TypeDbDuckDb.Quote(col.Name)
		native, exists := nativeGeometry[strings.ToLower(col.Name)]
		switch {
		case !col.Type.IsGeometry() || !exists:
			exprs[i] = qName
		case native:
			// try() makes malformed hex a null instead of failing the insert
			exprs[i] = g.F("try(st_geomfromwkb(unhex(%s))) as %s", qName, qName)
		default:
			// plain hex WKB (no EWKB SRID), as CastColumnForSelect from a temp table
			exprs[i] = g.F("hex(st_aswkb(try(st_geomfromwkb(unhex(%s))))) as %s", qName, qName)
		}
	}
	return strings.Join(exprs, ", "), nil
}

func (conn *DuckDbConn) importViaTempCSVs(tableFName string, df *iop.Dataflow) (count uint64, err error) {

	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		err = g.Error(err, "could not get table name for import")
		return
	}

	folderPath := path.Join(env.GetTempFolder(), "duckdb", "import", env.CleanTableName(tableFName), g.NowFileStr())
	fileReadyChn := make(chan filesys.FileReady, 3)

	go func() {
		fs, err := filesys.NewFileSysClient(dbio.TypeFileLocal, conn.PropArrExclude("url")...)
		if err != nil {
			df.Context.CaptureErr(g.Error(err, "Could not get fs client for Local"))
			return
		}

		_, err = fs.WriteDataflowReady(df, folderPath, fileReadyChn, conn.importConfig(dbio.FileTypeNone))
		if err != nil {
			df.Context.CaptureErr(g.Error(err, "Error writing dataflow to disk: "+folderPath))
			return
		}
	}()

	doInsert := func(file filesys.FileReady) (err error) {
		columnNames := lo.Map(file.Columns.Names(), func(col string, i int) string {
			return `"` + col + `"`
		})

		selectExpr, err := conn.generateImportSelectExprs(&table, file.Columns)
		if err != nil {
			return err
		}

		sqlLines := []string{
			g.F(`insert into %s (%s) select %s from %s;`, table.FDQN(), strings.Join(columnNames, ", "), selectExpr, conn.duck.ReadCsvExpr(file.Node.Path(), file.Columns)),
		}

		sql := strings.Join(sqlLines, ";\n")

		result, err := conn.duck.ExecContext(conn.Context().Ctx, sql)
		if err != nil {
			return g.Error(err, "could not insert into %s", tableFName)
		}

		if result != nil {
			inserted, _ := result.RowsAffected()
			g.Debug("inserted %d rows", inserted)
		}

		return nil
	}

	for file := range fileReadyChn {
		// sequential inserting, no wait group
		err = doInsert(file)

		// delete file
		env.RemoveLocalTempFile(file.Node.Path())

		if err != nil {
			return 0, err
		}

	}

	return df.Count(), nil
}

// importArrowLane loads the records of the arrow lane with an Arrow transport
// (copy_method arrow_file or arrow_http). The gate declines the csv
// transports, so a csv format here is a wiring bug.
func (conn *DuckDbConn) importArrowLane(tableFName string, df *iop.Dataflow) (count uint64, err error) {
	format, err := conn.duck.SessionFormat()
	if err != nil {
		return 0, err
	} else if format != dbio.FileTypeArrow {
		got := conn.GetProp("copy_method")
		if got == "" {
			got = "copy_format " + string(format)
		}
		return 0, g.Error("the arrow lane needs copy_method arrow_file or arrow_http (got %s)", got)
	}
	return conn.importViaStream(tableFName, df, format)
}

// importViaStream loads the dataflow in parts, one INSERT each. An Arrow
// import reads temp Arrow files (copy_method arrow_file, the default) or a
// local HTTP server (arrow_http). A csv import reads the HTTP server.
func (conn *DuckDbConn) importViaStream(tableFName string, df *iop.Dataflow, format dbio.FileType) (count uint64, err error) {

	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		err = g.Error(err, "could not get table name for import")
		return
	}

	sc := conn.importConfig(format)

	var streamPartChn chan iop.HttpStreamPart
	if format == dbio.FileTypeArrow && conn.duck.ArrowCopyMethod() == iop.DuckDbCopyArrowFile {
		streamPartChn, err = conn.duck.DataflowToArrowFiles(df, sc)
	} else {
		streamPartChn, err = conn.duck.DataflowToHttpStream(df, sc)
	}
	if err != nil {
		return 0, g.Error(err, "could not setup the import stream")
	}

	// Unblock the producer if we leave the loop early (insert error). Without
	// this it stays parked on an unbuffered send and the process hangs.
	var cancelStream context.CancelFunc
	defer func() {
		if cancelStream != nil {
			cancelStream()
		}
	}()

	// Process each stream part
	for streamPart := range streamPartChn {
		cancelStream = streamPart.Cancel
		columnNames := lo.Map(streamPart.Columns.Names(), func(col string, i int) string {
			return `"` + col + `"`
		})

		selectExpr, err := conn.generateImportSelectExprs(&table, streamPart.Columns)
		if err != nil {
			streamPart.Done()
			return df.Count(), g.Error(err, "could not insert into %s", tableFName)
		}

		// Generate insert SQL using the fromExpr from streamPart
		sqlLines := []string{
			g.F(`insert into %s (%s) select %s from %s;`, table.FDQN(), strings.Join(columnNames, ", "), selectExpr, streamPart.FromExpr),
		}

		sql := strings.Join(sqlLines, ";\n")

		result, err := conn.duck.ExecContext(conn.Context().Ctx, sql)
		streamPart.Done()
		if err != nil {
			return df.Count(), g.Error(err, "could not insert into %s", tableFName)
		}

		if result != nil {
			inserted, _ := result.RowsAffected()
			g.Trace("inserted %d rows into %s", inserted, tableFName)
		}
	}

	// a failed source ends the stream early, so the caller must not commit
	return df.Count(), df.Err()
}

// importConfig gives the stream config of an import in format. Each part of
// the stream goes to one INSERT. An Arrow import without file_max_bytes gets
// iop.DuckDbArrowImportMaxBytes; file_max_bytes: 0 removes the bound.
func (conn *DuckDbConn) importConfig(format dbio.FileType) (config iop.StreamConfig) {
	config = conn.duck.DefaultCsvConfig()
	config.Format = format
	if val := conn.GetProp("file_max_rows"); val != "" {
		config.FileMaxRows = cast.ToInt64(val)
	}
	if val := conn.GetProp("file_max_bytes"); val != "" {
		config.FileMaxBytes = cast.ToInt64(val)
	} else if format == dbio.FileTypeArrow {
		config.FileMaxBytes = iop.DuckDbArrowImportMaxBytes
	}
	return config
}

// GenerateMergeSQL generates the upsert SQL using the database default strategy.
func (conn *DuckDbConn) GenerateMergeSQL(srcTable string, tgtTable string, pkFields []string) (sql string, err error) {
	return conn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, nil)
}

// GenerateMergeSQLWithStrategy generates the merge SQL using the specified strategy.
// DuckDB supports all four merge strategies.
func (conn *DuckDbConn) GenerateMergeSQLWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (sql string, err error) {
	return conn.BaseConn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, strategy)
}

// CastColumnForSelect casts to the correct target column type
func (conn *DuckDbConn) CastColumnForSelect(srcCol iop.Column, tgtCol iop.Column) (selectStr string) {
	qName := conn.Self().Quote(srcCol.Name)

	switch {
	case srcCol.Type != iop.TimestampzType && tgtCol.Type == iop.TimestampzType:
		selectStr = g.F("%s::%s", qName, tgtCol.DbType)
	case srcCol.Type == iop.TimestampzType && tgtCol.Type != iop.TimestampzType:
		selectStr = g.F("%s::%s", qName, tgtCol.DbType)
	case srcCol.Type.IsGeometry() && !tgtCol.Type.IsGeometry():
		// keep the hex WKB transport form for a non-geometry target column
		selectStr = g.F("hex(st_aswkb(%s))", qName)
	default:
		selectStr = qName
	}

	return selectStr
}

// MakeDuckDbSecretProps convert conn props to duckdb secret props
func MakeDuckDbSecretProps(conn Connection, secretType iop.DuckDbSecretType) (secretProps map[string]string) {
	secretProps = map[string]string{}

	fillSecretProps := func(secretKeyMap map[string]string) {
		for connPropKey, duckDbSecretKey := range secretKeyMap {
			connPropKey = strings.ToLower(connPropKey)
			duckDbSecretKey = strings.ToUpper(duckDbSecretKey)
			if value := conn.GetProp(connPropKey); value != "" {
				if connPropKey == "s3_bucket" {
					// add prefix (don't modify original value)
					if secretType == iop.DuckDbSecretTypeR2 {
						value = "r2://" + value
					} else {
						value = "s3://" + value
					}
				}
				secretProps[duckDbSecretKey] = value
			}
		}
	}

	switch secretType {
	case iop.DuckDbSecretTypeS3, iop.DuckDbSecretTypeR2:
		fillSecretProps(map[string]string{
			"s3_access_key_id":     "KEY_ID",
			"s3_secret_access_key": "SECRET",
			"s3_region":            "REGION",
			"s3_bucket":            "SCOPE",
			"s3_session_token":     "SESSION_TOKEN",
			"s3_endpoint":          "ENDPOINT",
			"s3_profile":           "PROFILE",
			"use_ssl":              "USE_SSL",
			"url_style":            "URL_STYLE",
			"assume_role_arn":      "ASSUME_ROLE_ARN",
			"chain":                "CHAIN",
			"provider":             "PROVIDER",
			"validation":           "VALIDATION",
		})
		// PROFILE / CHAIN / ASSUME_ROLE_ARN / VALIDATION are only valid on
		// the credential_chain provider (default config rejects them).
		if _, hasProv := secretProps["PROVIDER"]; !hasProv {
			needsChain := false
			for _, k := range []string{"CHAIN", "PROFILE", "ASSUME_ROLE_ARN", "VALIDATION"} {
				if _, ok := secretProps[k]; ok {
					needsChain = true
					break
				}
			}
			if needsChain {
				secretProps["PROVIDER"] = "credential_chain"
			}
		}
		if _, hasArn := secretProps["ASSUME_ROLE_ARN"]; hasArn {
			if _, hasChain := secretProps["CHAIN"]; !hasChain {
				secretProps["CHAIN"] = "sts"
			}
		}
	case iop.DuckDbSecretTypeAzure:
		fillSecretProps(map[string]string{
			"azure_connection_string": "CONNECTION_STRING",
			"azure_account_name":      "ACCOUNT_NAME",
			"azure_client_secret":     "CLIENT_SECRET",
			"http_proxy":              "HTTP_PROXY",
			"proxy_user_name":         "PROXY_USER_NAME",
			"proxy_password":          "PROXY_PASSWORD",
			"client_certificate_path": "CLIENT_CERTIFICATE_PATH",
			"azure_tenant_id":         "TENANT_ID",
			"azure_client_id":         "CLIENT_ID",
			"provider":                "PROVIDER",
		})

		// DuckDB azure secrets (config provider) only accept CONNECTION_STRING /
		// ACCOUNT_NAME / ENDPOINT / proxy keys. Account key and SAS must be
		// embedded in CONNECTION_STRING.
		if _, has := secretProps["CONNECTION_STRING"]; !has {
			accountName := conn.GetProp("azure_account_name")
			if accountKey := conn.GetProp("azure_account_key"); accountKey != "" {
				secretProps["CONNECTION_STRING"] = g.F(
					"DefaultEndpointsProtocol=https;AccountName=%s;AccountKey=%s;EndpointSuffix=core.windows.net",
					accountName, accountKey,
				)
				delete(secretProps, "ACCOUNT_NAME")
			} else if sasToken := conn.GetProp("azure_sas_token"); sasToken != "" {
				sasToken = strings.TrimPrefix(sasToken, "?")
				if accountName != "" {
					secretProps["CONNECTION_STRING"] = g.F(
						"BlobEndpoint=https://%s.blob.core.windows.net/;SharedAccessSignature=%s",
						accountName, sasToken,
					)
					delete(secretProps, "ACCOUNT_NAME")
				}
			}
		}

		// TENANT_ID / CLIENT_SECRET / CLIENT_CERTIFICATE_PATH / CLIENT_ID are
		// provider-specific — auto-select the right PROVIDER.
		if _, hasProv := secretProps["PROVIDER"]; !hasProv {
			_, hasTenant := secretProps["TENANT_ID"]
			_, hasSecret := secretProps["CLIENT_SECRET"]
			_, hasCert := secretProps["CLIENT_CERTIFICATE_PATH"]
			_, hasClient := secretProps["CLIENT_ID"]
			if hasTenant || hasSecret || hasCert {
				secretProps["PROVIDER"] = "service_principal"
			} else if hasClient {
				secretProps["PROVIDER"] = "managed_identity"
			}
		}
	case iop.DuckDbSecretTypeGCS:
		// via HMAC keys (S3 interoperability)
		// https://console.cloud.google.com/storage/settings;tab=interoperability
		fillSecretProps(map[string]string{
			"gcs_access_key_id":     "KEY_ID",
			"gcs_secret_access_key": "SECRET",
		})
	case iop.DuckDbSecretTypeIceberg:
		fillSecretProps(map[string]string{
			"rest_token":               "TOKEN",
			"rest_uri":                 "ENDPOINT",
			"rest_oauth_client_id":     "CLIENT_ID",
			"rest_oauth_client_secret": "CLIENT_SECRET",
			"rest_oauth_scope":         "OAUTH2_SCOPE",
			"rest_oauth_grant_type":    "OAUTH2_GRANT_TYPE",
			"rest_oauth_server_uri":    "OAUTH2_SERVER_URI",
		})
	default:
		g.Warn("could not make secret props for `%s`", secretType)
	}

	return secretProps
}
