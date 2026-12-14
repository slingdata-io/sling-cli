package database

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/jmoiron/sqlx"
	"github.com/shopspring/decimal"
	"github.com/slingdata-io/sling-cli/core"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

// ClickhouseConn is a Clikchouse connection
type ClickhouseConn struct {
	BaseConn
	URL     string
	version string
}

// QuerySettingsContext returns ctx with settings that the driver sends with each statement on it. The conn keeps no state.
func (conn *ClickhouseConn) QuerySettingsContext(ctx context.Context, settings map[string]string) context.Context {
	s := make(clickhouse.Settings, len(settings))
	for k, v := range settings {
		s[k] = v
	}
	return clickhouse.Context(ctx, clickhouse.WithSettings(s))
}

// Init initiates the object
func (conn *ClickhouseConn) Init() error {

	conn.BaseConn.URL = conn.URL
	conn.BaseConn.Type = dbio.TypeDbClickhouse

	instance := Connection(conn)
	conn.BaseConn.instance = &instance
	return conn.BaseConn.Init()
}

func (conn *ClickhouseConn) getVersion() {
	data, err := conn.Query(`SELECT version()` + env.NoDebugKey)
	if err != nil {
		conn.version = "21.0"
	} else if len(data.Rows) > 0 {
		conn.version = cast.ToString(data.Rows[0][0])
	}
}

func (conn *ClickhouseConn) Version() int {
	parts := strings.Split(conn.version, ".")
	if len(parts) > 0 {
		v := cast.ToInt(parts[0])
		if v == 0 {
			v = 21
		}
		return v
	}
	return 21
}

// openClickhouseTunnel opens the DSN through a tunnel on 127.0.0.1. The DSN cannot carry
// the TLS ServerName, so it is set to the original host here.
func openClickhouseTunnel(connURL, tlsHost string) (*sqlx.DB, error) {
	opts, err := clickhouse.ParseDSN(connURL)
	if err != nil {
		return nil, g.Error(err, "could not parse clickhouse url")
	}
	if opts.TLS != nil && opts.TLS.ServerName == "" && !opts.TLS.InsecureSkipVerify {
		opts.TLS.ServerName = tlsHost
	}
	return sqlx.NewDb(clickhouse.OpenDB(opts), "clickhouse"), nil
}

func (conn *ClickhouseConn) Connect(timeOut ...int) (err error) {
	tlsConfig, err := conn.makeTlsConfig()
	if err != nil {
		return g.Error(err, "could not make tls config")
	}

	// use base connect for HTTP and non-TLS connection
	if tlsConfig == nil {
		err = conn.BaseConn.Connect(timeOut...)
		if err != nil {
			if strings.Contains(err.Error(), "unexpected packet [72]") {
				// 72 is ASCII "H": the server replied with HTTP
				err = g.Error(err, "the server at %s:%s did not reply with the ClickHouse native protocol (the reply looks like HTTP). Verify the host and port: the native port is usually 9000 (9440 with TLS), the HTTP port is 8123 (8443 with TLS). To connect over HTTP, use `http_url`.", conn.GetProp("host"), conn.GetProp("port"))
			} else if strings.Contains(err.Error(), "unexpected packet") {
				g.Info(env.MagentaString("Try using the `http_url` instead to connect to Clickhouse via HTTP. See https://docs.slingdata.io/connections/database-connections/clickhouse"))
			}
		} else {
			conn.getVersion()
		}
		return err
	}

	// Handle ClickHouse specific TLS settings
	if cast.ToBool(conn.GetProp("secure")) {
		if cast.ToBool(conn.GetProp("skip_verify")) {
			tlsConfig.InsecureSkipVerify = true
		}
	}

	settings := clickhouse.Settings{}
	g.JSONConvert(conn.GetProp("extra_settings"), &settings)

	// Build address from host and port
	host := conn.GetProp("host")
	if host == "" {
		host = "127.0.0.1"
	}
	port := conn.GetProp("port")
	if port == "" {
		port = "9000"
	}
	addr := host + ":" + port

	// a tunnel changes the address to 127.0.0.1, verify the certificate against the original host
	if tlsConfig.ServerName == "" && !tlsConfig.InsecureSkipVerify {
		tlsConfig.ServerName = host
	}

	// build chOptions
	chOptions := clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: conn.GetProp("database"),
			Username: conn.GetProp("username"),
			Password: conn.GetProp("password"),
		},
		TLS:         tlsConfig,
		Settings:    settings,
		DialTimeout: time.Second * 30,
		Compression: &clickhouse.Compression{
			Method: clickhouse.CompressionZSTD,
		},
		Debug:                cast.ToBool(conn.GetProp("debug")),
		BlockBufferSize:      10,
		MaxCompressionBuffer: 10240,
		ClientInfo: clickhouse.ClientInfo{
			Products: []struct {
				Name    string
				Version string
			}{
				{Name: "sling", Version: core.Version},
			},
		},
	}

	// for debugging
	chOptionsMap := g.M(
		"addr", chOptions.Addr,
		"auth", g.M(
			"database", chOptions.Auth.Database,
			"username", chOptions.Auth.Username,
			"password", chOptions.Auth.Password,
		),
		"tls", g.M(
			"enabled", chOptions.TLS != nil,
			"insecure_skip_verify", chOptions.TLS != nil && chOptions.TLS.InsecureSkipVerify,
		),
		"settings", chOptions.Settings,
		"dial_timeout", chOptions.DialTimeout.String(),
		"compression", g.M(
			"method", chOptions.Compression.Method.String(),
		),
		"debug", chOptions.Debug,
		"block_buffer_size", chOptions.BlockBufferSize,
		"max_compression_buffer", chOptions.MaxCompressionBuffer,
		"client_info", g.M(
			"products", chOptions.ClientInfo.Products,
		),
	)

	var tryNum int

	to := 15
	if len(timeOut) > 0 && timeOut[0] != 0 {
		to = timeOut[0]
	}

	usePool = os.Getenv("USE_POOL") == "TRUE"
	// g.Trace("conn.Type: %s", conn.Type)
	// g.Trace("conn.URL: " + conn.Self().GetURL())
	if conn.Type == "" {
		return g.Error("Invalid URL? conn.Type needs to be specified")
	}

	connURL := conn.Self().ConnString()

	// start SSH Tunnel with SSH_TUNNEL prop
	if sshURL := conn.GetProp("SSH_TUNNEL"); sshURL != "" {
		// Extract host and port from chOptions.Addr
		if len(chOptions.Addr) == 0 {
			return g.Error("no addresses configured for SSH tunnel")
		}

		originalAddr := chOptions.Addr[0] // use first address
		parts := strings.Split(originalAddr, ":")
		if len(parts) != 2 {
			return g.Error("invalid address format for SSH tunnel: %s", originalAddr)
		}

		connHost := parts[0]
		connPort := cast.ToInt(parts[1])
		if connPort == 0 {
			connPort = conn.GetType().DefPort()
		}

		sshOptions := iop.NewSSHOptions(func(key string) string { return conn.GetProp(key) })
		localPort, err := iop.OpenTunnelSSH(connHost, connPort, sshURL, conn.GetProp("SSH_PRIVATE_KEY"), conn.GetProp("SSH_PASSPHRASE"), sshOptions)
		if err != nil {
			return g.Error(err, "could not connect to ssh tunnel server")
		}

		// Update chOptions.Addr to use localhost with the local tunnel port
		newAddr := g.F("127.0.0.1:%d", localPort)
		chOptions.Addr[0] = newAddr

		g.Trace("SSH tunnel established: %s -> %s", originalAddr, newAddr)
		conn.SetProp("ssh_tunnel_local_addr", newAddr) // store for potential 3rd party bulk loading
	} else if proxyURL := cmp.Or(conn.GetProp("PROXY_URL"), os.Getenv("SLING_PROXY")); proxyURL != "" {
		localPort, err := iop.OpenTunnelProxy(proxyURL, host, cast.ToInt(port))
		if err != nil {
			return g.Error(err, "could not establish SOCKS5 proxy tunnel")
		}
		chOptions.Addr[0] = g.F("127.0.0.1:%d", localPort)
	}

	if conn.db == nil {
		connURL = conn.Self().GetURL(connURL)
		connPool.Mux.Lock()
		db, poolOk := connPool.Dbs[connURL]
		connPool.Mux.Unlock()

		driver := getDriverName(conn)
		g.Trace("driver=%s conn_options=%s", driver, g.Marshal(chOptionsMap))

		if !usePool || !poolOk {

			dbConn := clickhouse.OpenDB(&chOptions)
			dbConn.SetMaxIdleConns(5)
			dbConn.SetMaxOpenConns(10)
			dbConn.SetConnMaxLifetime(30 * time.Minute)
			dbConn.SetConnMaxIdleTime(5 * time.Minute)

			db = sqlx.NewDb(dbConn, driver)
		} else {
			conn.SetProp("POOL_USED", cast.ToString(poolOk))
		}

		conn.db = db

		tryNum++

		// 15 sec timeout
		pingCtx, cancel := context.WithTimeout(conn.Context().Ctx, time.Duration(to)*time.Second)
		_ = cancel // lint complaint

		err = conn.db.PingContext(pingCtx)
		if err != nil {
			if strings.Contains(err.Error(), "unexpected packet") {
				g.Info(env.MagentaString("Try using the `http_url` instead to connect to Clickhouse via HTTP. See https://docs.slingdata.io/connections/database-connections/clickhouse"))
			}
			return g.Error(err, "could not connect to database")
		}

		if !cast.ToBool(conn.GetProp("silent")) {
			g.Debug(`opened "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
		}

		// add to pool after successful connection
		if usePool && !poolOk {
			connPool.Mux.Lock()
			connPool.Dbs[connURL] = db
			connPool.Mux.Unlock()

			// expire the connection from pool after 10 minutes of
			timer := time.NewTimer(time.Duration(10*60) * time.Second)
			go func() {
				select {
				case <-timer.C:
					connPool.Mux.Lock()
					delete(connPool.Dbs, connURL)
					connPool.Mux.Unlock()
				}
			}()
		}
	}

	conn.SetProp("connected", "true")
	conn.SetProp("connect_time", cast.ToString(time.Now()))

	err = conn.BaseConn.Connect(timeOut...)
	if err != nil {
		if strings.Contains(err.Error(), "unexpected packet") {
			g.Info(env.MagentaString("Try using the `http_url` instead to connect to Clickhouse via HTTP. See https://docs.slingdata.io/connections/database-connections/clickhouse"))
		}
	} else {
		conn.getVersion()
	}

	return err
}

func (conn *ClickhouseConn) ConnString() string {

	if url := conn.GetProp("http_url"); url != "" {
		if strings.HasPrefix(url, "https://") && !strings.Contains(url, "secure=true") {
			// let's add `secure=true` query param
			parsedURL, err := net.NewURL(url)
			if err != nil {
				return url // fallback to original URL if parsing fails
			}

			query := parsedURL.U.Query()
			query.Set("secure", "true")
			parsedURL.U.RawQuery = query.Encode()

			url = parsedURL.String()
		}
		return url
	}

	// http_port is for the ADBC driver. The native driver sends unknown query
	// keys as settings, the server rejects them, and the driver hangs.
	connURL := conn.BaseConn.ConnString()
	if parsedURL, err := net.NewURL(connURL); err == nil && parsedURL.U.Query().Has("http_port") {
		query := parsedURL.U.Query()
		query.Del("http_port")
		parsedURL.U.RawQuery = query.Encode()
		connURL = parsedURL.String()
	}
	return connURL
}

// NewTransaction creates a new transaction
func (conn *ClickhouseConn) NewTransaction(ctx context.Context, options ...*sql.TxOptions) (Transaction, error) {

	context := g.NewContext(ctx)

	if len(options) == 0 {
		options = []*sql.TxOptions{&sql.TxOptions{}}
	}

	tx, err := conn.Db().BeginTxx(context.Ctx, options[0])
	if err != nil {
		return nil, g.Error(err, "could not begin Tx")
	}

	Tx := &BaseTransaction{Tx: tx, Conn: conn.Self(), context: context}
	conn.tx = Tx

	return Tx, nil
}

// GenerateDDL generates a DDL based on a dataset
func (conn *ClickhouseConn) GenerateDDL(table Table, data iop.Dataset, temporary bool) (ddl string, err error) {
	ddl, err = conn.BaseConn.GenerateDDL(table, data, temporary)
	if err != nil {
		return ddl, g.Error(err)
	}

	orderBy := "tuple()"
	primaryKey := ""
	if keyCols := data.Columns.GetKeys(iop.PrimaryKey); len(keyCols) > 0 {
		colNames := conn.Template().QuoteNames(keyCols.Names()...)
		primaryKey = g.F("primary key (%s)", strings.Join(colNames, ", "))
		orderBy = strings.Join(colNames, ", ")
	}
	ddl = g.R(ddl, "primary_key", primaryKey, "order_by", orderBy)

	partitionBy := ""
	if keys, ok := table.Keys[iop.PartitionKey]; ok {
		// allow custom SQL expression for partitioning
		partitionBy = g.F("partition by (%s)", strings.Join(keys, ", "))
	} else if keyCols := data.Columns.GetKeys(iop.PartitionKey); len(keyCols) > 0 {
		colNames := conn.Template().QuoteNames(keyCols.Names()...)
		partitionBy = g.F("partition by %s", strings.Join(colNames, ", "))
	}
	ddl = strings.ReplaceAll(ddl, "{partition_by}", partitionBy)

	// ClickHouse data-skipping indexes are declared inline in CREATE TABLE as
	// `INDEX <name> <expr> TYPE <type> GRANULARITY <n>` clauses within the
	// column list, not as separate CREATE INDEX statements.
	if !temporary {
		table.Dialect = conn.GetType()
		ddl = conn.injectInlineIndexes(ddl, &table, data.Columns)
	}

	return strings.TrimSpace(ddl), nil
}

// injectInlineIndexes appends ClickHouse INDEX clauses into the CREATE TABLE
// column list. ClickHouse requires a TYPE and GRANULARITY for each index; when
// the user omits TYPE we default to minmax with granularity 1.
func (conn *ClickhouseConn) injectInlineIndexes(ddl string, table *Table, columns iop.Columns) string {
	indexes := table.Indexes(columns)
	if len(indexes) == 0 {
		return ddl
	}

	clauses := []string{}
	for _, ti := range indexes {
		def := ti.Def
		if len(def.Columns) == 0 && def.Expression == "" {
			continue
		}

		// warn for unsupported attributes (where/include/unique are no-ops)
		if def.Where != "" {
			g.Warn("index %q: clickhouse does not support partial-index 'where'; clause ignored", def.Name)
		}
		if len(def.Include) > 0 {
			g.Warn("index %q: clickhouse does not support covering-index 'include'; clause ignored", def.Name)
		}
		if def.Unique {
			g.Warn("index %q: clickhouse data-skipping indexes are not unique; 'unique' ignored", def.Name)
		}

		// expression: prefer Expression, else the (comma-joined) column list
		expr := def.Expression
		if expr == "" {
			parts := []string{}
			for _, c := range def.Columns {
				if isIndexExpression(c.Name) {
					parts = append(parts, c.Name)
				} else {
					parts = append(parts, conn.Self().Quote(c.Name))
				}
			}
			expr = strings.Join(parts, ", ")
			if len(parts) > 1 {
				expr = "(" + expr + ")"
			}
		}

		idxType := def.Type
		if idxType == "" {
			idxType = "minmax"
		}

		clauses = append(clauses, g.F("INDEX %s %s TYPE %s GRANULARITY 1", conn.Self().Quote(def.Name), expr, idxType))
	}

	if len(clauses) == 0 {
		return ddl
	}

	// inject before the closing paren of the column list: find ") engine="
	marker := ") engine="
	idx := strings.Index(strings.ToLower(ddl), marker)
	if idx < 0 {
		g.Warn("could not inject clickhouse inline indexes (unexpected DDL shape)")
		return ddl
	}
	injection := ",\n  " + strings.Join(clauses, ",\n  ")
	return ddl[:idx] + injection + ddl[idx:]
}

// BulkImportStream inserts a stream into a table
func (conn *ClickhouseConn) BulkImportStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	if conn.UseADBC() {
		conn.adbc.SetProp("insert_concurrency", conn.GetProp("insert_concurrency"))
		return conn.adbc.BulkImportStream(tableFName, ds)
	}

	return conn.InsertBatchStream(tableFName, ds)
}

// InsertBatchStream inserts a stream through the native driver. The
// use_bulk: false load shares this row loop with the bulk load.
func (conn *ClickhouseConn) InsertBatchStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	var columns iop.Columns

	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		err = g.Error(err, "could not get table name for import")
		return
	}

	// set default schema
	conn.Exec(g.F("use `%s`", table.Schema))

	// set OnSchemaChange
	if df := ds.Df(); df != nil && cast.ToBool(conn.GetProp("adjust_column_type")) {
		oldOnColumnChanged := df.OnColumnChanged
		df.OnColumnChanged = func(col iop.Column) error {

			// sleep to allow transaction to close
			time.Sleep(100 * time.Millisecond)

			ds.Context.Lock()
			defer ds.Context.Unlock()

			// use pre-defined function
			err = oldOnColumnChanged(col)
			if err != nil {
				return g.Error(err, "could not process ColumnChange for Clickhouse")
			}

			return nil
		}
	}

	if n := cast.ToInt(conn.GetProp("insert_concurrency")); n > 1 {
		count, err = conn.bulkImportConcurrent(table, tableFName, ds, n)
		if err != nil {
			return count, err
		}
		ds.SetEmpty()
		return count, nil
	}

	tx := &chInsertTx{conn: conn}
	for batch := range ds.BatchChan {
		if batch.ColumnsChanged() || batch.IsFirst() {
			columns, err = conn.GetColumns(tableFName, batch.Columns.Names()...)
			if err != nil {
				return count, g.Error(err, "could not get matching list of columns from table")
			}
		}

		cnt, err := conn.insertBatch(tx, table, tableFName, batch, columns, ds)
		count += cnt
		if err != nil {
			return count, g.Error(err, "could not copy data")
		}
	}

	ds.SetEmpty()

	g.Trace("COPY %d ROWS", count)
	return count, nil
}

// bulkImportConcurrent inserts the batches with n workers. Each worker takes
// whole batches and writes them in its own transaction, so the commit of one
// batch does not stop the read of the next.
func (conn *ClickhouseConn) bulkImportConcurrent(table Table, tableFName string, ds *iop.Datastream, n int) (count uint64, err error) {
	g.Debug("inserting into %s with %d concurrent inserts", tableFName, n)

	var (
		total    atomic.Uint64
		failed   atomic.Bool
		colsMu   sync.Mutex
		errMu    sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx := &chInsertTx{conn: conn, own: true}
			for batch := range ds.BatchChan {
				if failed.Load() {
					return
				}

				colsMu.Lock()
				columns, err := conn.GetColumns(tableFName, batch.Columns.Names()...)
				colsMu.Unlock()
				if err != nil {
					err = g.Error(err, "could not get matching list of columns from table")
				} else {
					var cnt uint64
					cnt, err = conn.insertBatch(tx, table, tableFName, batch, columns, ds)
					total.Add(cnt)
				}

				if err != nil {
					failed.Store(true)
					errMu.Lock()
					if firstErr == nil {
						firstErr = g.Error(err, "could not copy data")
					}
					errMu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()

	return total.Load(), firstErr
}

// chInsertTx is the transaction that one insert worker writes in. A shared
// one uses the connection-wide transaction. An own one has a transaction on a
// separate pool connection, for concurrent inserts.
type chInsertTx struct {
	conn *ClickhouseConn
	own  bool
	tx   *sqlx.Tx
}

func (t *chInsertTx) needsBegin() bool {
	return t.own || t.conn.Tx() == nil
}

func (t *chInsertTx) begin() (err error) {
	opts := &sql.TxOptions{Isolation: sql.LevelDefault}
	if !t.own {
		return t.conn.Begin(opts)
	}
	t.tx, err = t.conn.Db().BeginTxx(t.conn.Context().Ctx, opts)
	return err
}

func (t *chInsertTx) prepare(query string) (*sql.Stmt, error) {
	if !t.own {
		return t.conn.Prepare(query)
	}
	return t.tx.PrepareContext(t.conn.Context().Ctx, query)
}

func (t *chInsertTx) commit() error {
	if !t.own {
		return t.conn.Commit()
	}
	tx := t.tx
	t.tx = nil
	return tx.Commit()
}

func (t *chInsertTx) rollback() {
	if !t.own {
		t.conn.Rollback()
		return
	}
	if t.tx != nil {
		t.tx.Rollback()
		t.tx = nil
	}
}

// insertBatch inserts the rows of one batch and commits them.
func (conn *ClickhouseConn) insertBatch(tx *chInsertTx, table Table, tableFName string, batch *iop.Batch, columns iop.Columns, ds *iop.Datastream) (count uint64, err error) {
	// COPY needs a transaction
	if tx.needsBegin() {
		err = tx.begin()
		if err != nil {
			return count, g.Error(err, "could not begin")
		}
		defer tx.rollback()
	}

	insCols, err := conn.ValidateColumnNames(columns, batch.Columns.Names())
	if err != nil {
		return count, g.Error(err, "columns mismatch")
	}

	insertStatement := conn.GenerateInsertStatement(
		table.FullName(),
		insCols,
		1,
	)

	stmt, err := tx.prepare(insertStatement)
	if err != nil {
		g.Trace("%s: %#v", table, columns.Names())
		return count, g.Error(err, "could not prepare statement")
	}

	var decimalCols, intCols, jsonCols, int64Cols, floatCols, boolCols []int
	var timeCols []struct {
		i   int
		col iop.Column
	}
	insColMap := insCols.Map()
	for i, col := range batch.Columns {
		insCol := g.PtrVal(insColMap[col.Name])
		if insCol.IsDate() || insCol.IsDatetime() {
			timeCols = append(timeCols, struct {
				i   int
				col iop.Column
			}{i, insCol})
		}
		switch {
		case col.Type == iop.DecimalType:
			decimalCols = append(decimalCols, i)
		case col.Type == iop.SmallIntType:
			intCols = append(intCols, i)
		case col.Type == iop.JsonType:
			// jsonCols = append(jsonCols, i) // disable cause it gives issues (2025-05-01)
		case col.Type.IsInteger():
			int64Cols = append(int64Cols, i)
		case col.Type == iop.FloatType:
			floatCols = append(floatCols, i)
		case col.Type == iop.BoolType:
			// only set as bool if target column type is boolean/int
			// need to maintain string booleans for existing replications
			// see https://github.com/slingdata-io/sling-cli/issues/626
			if insCol.IsBool() || insCol.IsInteger() {
				boolCols = append(boolCols, i)
			}
		}
	}

	batchStart := time.Now()
	maxDur := ds.Sp.Config.BatchMaxDuration

	for row := range batch.Rows() {
		var eG g.ErrorGroup

		// set decimals correctly
		for _, colI := range decimalCols {
			if row[colI] != nil {
				val, err := decimal.NewFromString(cast.ToString(row[colI]))
				if err == nil {
					row[colI] = val
				}
				eG.Capture(err)
			}
		}

		// set JSON correctly
		for _, colI := range jsonCols {
			if row[colI] != nil {
				sVal := cast.ToString(row[colI])
				mVal, _ := g.UnmarshalMap(sVal)
				val := chcol.NewJSON()
				err := val.Scan(mVal)
				if !g.LogError(err, "could not convert value `%s` for clickhouse JSON", sVal) {
					row[colI] = val
				} else {
					row[colI] = nil
				}
			}
		}

		// set Int32 correctly
		for _, colI := range intCols {
			if row[colI] != nil {
				row[colI], err = cast.ToIntE(row[colI])
				eG.Capture(err)
			}
		}

		// set Int64 correctly
		for _, colI := range int64Cols {
			if row[colI] != nil {
				row[colI], err = cast.ToInt64E(row[colI])
				eG.Capture(err)
			}
		}

		// set Float64 correctly
		for _, colI := range floatCols {
			if row[colI] != nil {
				row[colI], err = cast.ToFloat64E(row[colI])
				eG.Capture(err)
			}
		}

		// set Bool correctly if target column is not string
		for _, colI := range boolCols {
			if row[colI] != nil {
				row[colI], err = cast.ToBoolE(row[colI])
				eG.Capture(err)
			}
		}

		// set infinity dates to NULL
		for _, tc := range timeCols {
			val, err := clickhouseInfiniteTimeToNull(row[tc.i], tc.col)
			row[tc.i] = val
			eG.Capture(err)
		}

		if err = eG.Err(); err != nil {
			err = g.Error(err, "could not convert value for COPY into table %s", tableFName)
			ds.Context.CaptureErr(err)
			return count, err
		}

		count++
		// Do insert
		ds.Context.Lock()
		_, err := stmt.Exec(row...)
		ds.Context.Unlock()
		if err != nil {
			ds.Context.CaptureErr(g.Error(err, "could not COPY into table %s", tableFName))
			g.Trace("error for row: %#v", row)
			return count, g.Error(err, "could not execute statement")
		}

		// clickhouse-go may buffer Exec inside the TX and only flush on
		// Commit — so producer-side batch_max_duration alone can miss.
		// Commit on a wall-clock ceiling here so slow/long loads still
		// release the connection periodically.
		if maxDur > 0 && time.Since(batchStart) >= maxDur {
			if err = stmt.Close(); err != nil {
				return count, g.Error(err, "could not close statement before duration commit")
			}
			if err = tx.commit(); err != nil {
				return count, g.Error(err, "could not commit transaction (max_duration)")
			}
			g.Debug("committed clickhouse batch by max_duration=%s rows_so_far=%d", maxDur, count)
			if err = tx.begin(); err != nil {
				return count, g.Error(err, "could not begin after duration commit")
			}
			stmt, err = tx.prepare(insertStatement)
			if err != nil {
				return count, g.Error(err, "could not prepare statement after duration commit")
			}
			batchStart = time.Now()
		}
	}

	err = stmt.Close()
	if err != nil {
		return count, g.Error(err, "could not close statement")
	}

	err = tx.commit()
	if err != nil {
		return count, g.Error(err, "could not commit transaction")
	}

	return count, nil
}

// StreamRowsContext streams the rows of a query. It adds a hint when the
// driver cannot read an AggregateFunction column.
func (conn *ClickhouseConn) StreamRowsContext(ctx context.Context, query string, options ...map[string]interface{}) (ds *iop.Datastream, err error) {
	ds, err = conn.BaseConn.StreamRowsContext(ctx, query, options...)
	if err != nil && strings.Contains(err.Error(), `unsupported column type "AggregateFunction(`) {
		// a new root error, because the CLI prints only the root message
		err = g.Error("%s\nThe result has a column of type AggregateFunction. The ClickHouse driver cannot read this type. In custom SQL, wrap the column in finalizeAggregation(col), or use a -Merge combinator with GROUP BY (for example minMerge(col)).", g.ErrMsgSimple(err))
	}
	return
}

// BulkExportStream streams the rows in bulk
func (conn *ClickhouseConn) BulkExportStream(table Table) (ds *iop.Datastream, err error) {
	// append SELECT FORMAT if specified (such as CSVWithNames)
	// low-memory streaming!
	sql := table.Select()
	if val := conn.GetProp("export_stream_format"); val != "" {
		sql = sql + " FORMAT " + val
	}

	return conn.BaseConn.StreamRows(sql, g.M("columns", table.Columns))
}

// GenerateInsertStatement returns the proper INSERT statement
func (conn *ClickhouseConn) GenerateInsertStatement(tableName string, cols iop.Columns, numRows int) string {
	values := make([]string, len(cols))
	qFields := make([]string, len(cols)) // quoted fields

	valuesStr := ""
	c := 0
	for n := 0; n < numRows; n++ {
		for i, col := range cols {
			c++
			values[i] = conn.bindVar(i+1, col.Name, n, c)
			// disabled due to issues (2025-05-01)
			// if col.Type == iop.JsonType {
			// 	values[i] = values[i] + "::JSON" // cast to JSOn
			// }
			qFields[i] = conn.Self().Quote(col.Name)
		}
		valuesStr += fmt.Sprintf("(%s),", strings.Join(values, ", "))
	}

	statement := g.R(
		"insert into {table} ({fields}) values  {values}",
		"table", tableName,
		"fields", strings.Join(qFields, ", "),
		"values", strings.TrimSuffix(valuesStr, ","),
	)
	g.Trace("insert statement: "+strings.Split(statement, ") values  ")[0]+")"+" x %d", numRows)
	return statement
}

// Merge inserts / updates from a srcTable into a target table.
// Assuming the srcTable has some or all of the tgtTable fields with matching types
func (conn *ClickhouseConn) Merge(srcTable string, tgtTable string, primKeys []string) (rowAffCnt int64, err error) {
	maxTries := 10
	tryCount := 0

retry:
	tryCount++
	rowAffCnt, err = conn.BaseConn.Merge(srcTable, tgtTable, primKeys)
	if err != nil && strings.Contains(err.Error(), "Too many unfinished mutations") && tryCount <= maxTries {
		g.Warn("got error: `Too many unfinished mutations`. Retrying after 5 seconds... (attempt %d/%d)", tryCount, maxTries)
		time.Sleep(5 * time.Second)

		// re-open transaction
		conn.Rollback()
		txOptions := sql.TxOptions{Isolation: sql.LevelDefault}
		if err = conn.BeginContext(conn.context.Ctx, &txOptions); err != nil {
			err = g.Error(err, "could not re-open transaction to complete merge")
			return 0, err
		}

		goto retry
	}

	return rowAffCnt, err
}

// DropTable kills pending mutations referencing the table before dropping it.
func (conn *ClickhouseConn) DropTable(tableNames ...string) (err error) {
	for _, tableName := range tableNames {
		table, pErr := ParseTableName(tableName, conn.GetType())
		if pErr != nil || table.Schema == "" || table.Name == "" {
			continue
		}

		// clickhouse has no schema layer; Table.Schema holds the database name
		killSQL := g.F(
			"kill mutation where database = '%s' and table = '%s' and not is_done"+env.NoDebugKey,
			strings.ReplaceAll(table.Schema, "'", "''"),
			strings.ReplaceAll(table.Name, "'", "''"),
		)
		if _, kErr := conn.Self().Exec(killSQL); kErr != nil {
			g.Trace("DropTable: KILL MUTATION for %s failed (continuing): %v", tableName, kErr)
		}
	}

	return conn.BaseConn.DropTable(tableNames...)
}

// GenerateMergeSQL generates the upsert SQL using the database default strategy (delete_insert).
func (conn *ClickhouseConn) GenerateMergeSQL(srcTable string, tgtTable string, pkFields []string) (sql string, err error) {
	return conn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, nil)
}

// GenerateMergeSQLWithStrategy generates the merge SQL using the specified strategy.
// ClickHouse only supports insert and delete_insert strategies (no native MERGE support).
func (conn *ClickhouseConn) GenerateMergeSQLWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (sql string, err error) {
	return conn.BaseConn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, strategy)
}

// clickhouseInfiniteTimeToNull maps the Postgres and DuckDB "infinity" and
// "-infinity" values to NULL. An empty DbType counts as Nullable.
func clickhouseInfiniteTimeToNull(val any, tgtCol iop.Column) (any, error) {
	s, ok := val.(string)
	if !ok || (s != "infinity" && s != "-infinity") {
		return val, nil
	}
	if tgtCol.DbType == "" || strings.HasPrefix(tgtCol.DbType, "Nullable(") {
		return nil, nil
	}
	return nil, g.Error("column %q (%s) is not Nullable and cannot hold %q. Make the column Nullable or change the source value", tgtCol.Name, tgtCol.DbType, s)
}

// clickhouseInfiniteSentinel returns the label of an Arrow date or timestamp
// value that a Postgres or DuckDB driver uses for infinity. The Postgres ADBC
// driver wraps its int32 / int64 infinity around the 2000-01-01 epoch offset.
func clickhouseInfiniteSentinel(dt arrow.DataType, raw int64) (label string, ok bool) {
	const (
		pgDateOffset = 10956
		pgTsOffset   = 946684799999999
	)
	switch dt := dt.(type) {
	case *arrow.Date32Type:
		switch raw {
		case math.MaxInt32, math.MinInt32 + pgDateOffset:
			return "infinity", true
		case -math.MaxInt32, math.MinInt32, math.MinInt32 + pgDateOffset + 1:
			return "-infinity", true
		}
	case *arrow.TimestampType:
		switch raw {
		case math.MaxInt64:
			return "infinity", true
		case -math.MaxInt64, math.MinInt64:
			return "-infinity", true
		}
		if dt.Unit == arrow.Microsecond {
			switch raw {
			case math.MinInt64 + pgTsOffset:
				return "infinity", true
			case math.MinInt64 + pgTsOffset + 1:
				return "-infinity", true
			}
		}
	}
	return "", false
}

// clickhouseNullInfiniteRecord sets the infinity cells of the date and
// timestamp columns to NULL. It returns rec when no cell matches. Else it
// returns a new record that the caller owns, and true.
func clickhouseNullInfiniteRecord(rec arrow.RecordBatch, tgtCols iop.Columns) (out arrow.RecordBatch, changed bool, err error) {
	schema := rec.Schema()
	arrs := make([]arrow.Array, rec.NumCols())
	defer func() {
		for i, arr := range arrs {
			if arr != nil && arr != rec.Column(i) {
				arr.Release()
			}
		}
	}()

	var fields []arrow.Field
	for i, col := range rec.Columns() {
		arrs[i] = col

		var raw func(j int) int64
		switch a := col.(type) {
		case *array.Date32:
			raw = func(j int) int64 { return int64(a.Value(j)) }
		case *array.Timestamp:
			raw = func(j int) int64 { return int64(a.Value(j)) }
		default:
			continue
		}

		var hits []int
		var labels []string
		for j := 0; j < col.Len(); j++ {
			if col.IsNull(j) {
				continue
			}
			if label, ok := clickhouseInfiniteSentinel(col.DataType(), raw(j)); ok {
				hits = append(hits, j)
				labels = append(labels, label)
			}
		}
		if len(hits) == 0 {
			continue
		}

		field := schema.Field(i)
		tgtCol := iop.Column{Name: field.Name}
		if c := tgtCols.GetColumn(field.Name); c != nil {
			tgtCol = *c
		}
		for k := range hits {
			if _, err = clickhouseInfiniteTimeToNull(labels[k], tgtCol); err != nil {
				return nil, false, err
			}
		}

		data := col.Data()
		offset, length := data.Offset(), col.Len()
		bitmap := memory.NewResizableBuffer(memory.NewGoAllocator())
		bitmap.Resize(int(bitutil.BytesForBits(int64(offset + length))))
		nulls := 0
		for j := 0; j < length; j++ {
			valid := !col.IsNull(j)
			bitutil.SetBitTo(bitmap.Bytes(), offset+j, valid)
			if !valid {
				nulls++
			}
		}
		for _, j := range hits {
			bitutil.ClearBit(bitmap.Bytes(), offset+j)
		}
		nulls += len(hits)

		// ClickHouse range-checks the values under the nulls: zero the sentinels
		width := col.DataType().(arrow.FixedWidthDataType).BitWidth() / 8
		vals := slices.Clone(data.Buffers()[1].Bytes())
		for _, j := range hits {
			clear(vals[(offset+j)*width : (offset+j+1)*width])
		}
		valBuf := memory.NewBufferBytes(vals)

		newData := array.NewData(col.DataType(), length, []*memory.Buffer{bitmap, valBuf}, nil, nulls, offset)
		arrs[i] = array.MakeFromData(newData)
		newData.Release()
		bitmap.Release()
		valBuf.Release()

		if fields == nil {
			fields = slices.Clone(schema.Fields())
		}
		fields[i].Nullable = true
	}

	if fields == nil {
		return rec, false, nil
	}

	meta := schema.Metadata()
	return array.NewRecord(arrow.NewSchema(fields, &meta), arrs, rec.NumRows()), true, nil
}

// clickhouseInfinityReader sets the infinity dates of the records to NULL.
type clickhouseInfinityReader struct {
	array.RecordReader
	cols  iop.Columns
	refs  atomic.Int64
	cur   arrow.RecordBatch
	owned bool
	err   error
}

func (r *clickhouseInfinityReader) Retain() { r.refs.Add(1) }

func (r *clickhouseInfinityReader) Release() {
	if r.refs.Add(-1) != 0 {
		return
	}
	r.releaseCur()
	r.RecordReader.Release()
}

func (r *clickhouseInfinityReader) releaseCur() {
	if r.cur != nil && r.owned {
		r.cur.Release()
	}
	r.cur, r.owned = nil, false
}

func (r *clickhouseInfinityReader) Next() bool {
	r.releaseCur()
	if r.err != nil || !r.RecordReader.Next() {
		return false
	}
	r.cur, r.owned, r.err = clickhouseNullInfiniteRecord(r.RecordReader.RecordBatch(), r.cols)
	if r.err != nil {
		r.cur = nil
		return false
	}
	return true
}

func (r *clickhouseInfinityReader) RecordBatch() arrow.RecordBatch { return r.cur }

func (r *clickhouseInfinityReader) Record() arrow.RecordBatch { return r.cur }

func (r *clickhouseInfinityReader) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.RecordReader.Err()
}

func (conn *ClickhouseConn) GetNativeType(col iop.Column) (nativeType string, err error) {
	nativeType, err = conn.BaseConn.GetNativeType(col)

	// ClickHouse has no separate NOT NULL clause; non-nullability is expressed by
	// the absence of the Nullable(T) wrapper. Strip it when the column is part of
	// the primary key, or explicitly declared not_null via the columns: DSL.
	// This directly addresses the Discord report (not_null -> Nullable(UUID)).
	notNull := col.IsKeyType(iop.PrimaryKey) || (col.IsDDLExplicit() && !col.IsNullable())
	if notNull && strings.HasPrefix(nativeType, "Nullable(") {
		nativeType = strings.TrimPrefix(nativeType, "Nullable(")
		nativeType = strings.TrimSuffix(nativeType, ")")
	}

	return nativeType, err
}

// CastColumnForSelect casts to the correct target column type
func (conn *ClickhouseConn) CastColumnForSelect(srcCol iop.Column, tgtCol iop.Column) (selectStr string) {
	qName := conn.Self().Quote(srcCol.Name)

	switch {
	case srcCol.IsInteger() && tgtCol.IsString():
		fallthrough
	case srcCol.IsBool() && tgtCol.IsString():
		selectStr = g.F("case when %s = 1 then 'true' else 'false' end", qName)
	case srcCol.IsInteger() && tgtCol.IsInteger():
		// ClickHouse 21.x rejects an IN whose two sides have different integer
		// widths (Code: 53). Match the width of the target column. Keep a
		// Nullable(T) target, else a NULL fails the cast (Code: 349).
		tgtType := strings.TrimSuffix(strings.TrimPrefix(tgtCol.DbType, "Nullable("), ")")
		srcType := strings.TrimSuffix(strings.TrimPrefix(srcCol.DbType, "Nullable("), ")")
		if tgtType == "" || strings.EqualFold(tgtType, srcType) {
			selectStr = qName
		} else {
			selectStr = g.F("cast(%s as %s)", qName, tgtCol.DbType)
		}
	default:
		selectStr = qName
	}

	return selectStr
}
