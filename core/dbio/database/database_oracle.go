package database

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"runtime"
	"strings"
	"time"

	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/samber/lo"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/spf13/cast"
	"github.com/xo/dburl"

	"github.com/flarco/g"
	"github.com/flarco/g/csv"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
)

// OracleConn is a Postgres connection
type OracleConn struct {
	BaseConn
	URL     string
	version string
}

/*
Version	Initial Release	Date
11.2 (11g Release 2)	11.2.0.1	2009
12.1 (12c Release 1)	12.1.0.1	2013
12.2 (12c Release 2)	12.2.01	2016
18 (18c)	18.3.0	2018
19 (19c)	19.3.0	2019
21 (21c)	21.3.0	2021
*/

// Init initiates the object
func (conn *OracleConn) Init() error {

	conn.BaseConn.URL = conn.URL
	conn.BaseConn.Type = dbio.TypeDbOracle
	conn.BaseConn.defaultPort = 1521
	conn.version = "11"

	if conn.BaseConn.GetProp("allow_bulk_import") == "" {
		conn.SetProp("allow_bulk_import", "true")
	}

	instance := Connection(conn)
	conn.BaseConn.instance = &instance

	return conn.BaseConn.Init()
}

func (conn *OracleConn) Version() int {
	parts := strings.Split(conn.version, ".")
	if len(parts) > 0 {
		v := cast.ToInt(parts[0])
		if v == 0 {
			v = 11
		}
		return v
	}
	return 11
}

// setTypeMap adjusts the type map depending on the version
func (conn *OracleConn) setTypeMap() {
	if conn.Version() >= 20 {
		conn.template.GeneralTypeMap["json"] = "json"
	}
}

func (conn *OracleConn) Connect(timeOut ...int) (err error) {
	err = conn.BaseConn.Connect(timeOut...)
	if err != nil {
		return err
	}

	// get version
	data, err := conn.Query(`select version from product_component_version` + noDebugKey)
	if err != nil {
		conn.version = "11.0"
	} else if len(data.Rows) > 0 {
		conn.version = cast.ToString(data.Rows[0][0])
	}

	conn.setTypeMap()

	return nil
}

func (conn *OracleConn) ConnString() string {

	propMapping := map[string]string{
		"sid":               "SID",
		"jdbc_str":          "connStr",
		"ssl":               "ssl",
		"ssl_verify":        "ssl verify",
		"wallet":            "wallet",
		"auth_type":         "AUTH TYPE",
		"auth_serv":         "AUTH SERV",
		"os_user":           "OS USER",
		"os_password":       "OS PASS",
		"domain":            "DOMAIN",
		"encryption":        "encryption",
		"data_integrity":    "data integrity",
		"unix_socket":       "unix socket",
		"timeout":           "TIMEOUT",
		"proxy_client_name": "proxy client name",
		"dba_privilege":     "dba privilege",
		"lob_fetch":         "lob fetch",
		"prefetch_rows":     "PREFETCH_ROWS",
		"client_charset":    "client charset",
		"language":          "language",
		"territory":         "territory",
		"trace_file":        "trace file",
	}

	// infinite timeout by default. go-ora defaults PrefetchRows to 25, which
	// forces a network round-trip every 25 rows and cripples large reads.
	// Overridden below when `prefetch_rows` is set (lower it for LOB-heavy tables).
	options := map[string]string{"TIMEOUT": "0", "PREFETCH_ROWS": "100"}

	// When service_name is explicitly provided, do not forward `sid` as an
	// option — go-ora's ConnectionConfig prefers SID over ServiceName when
	// both are set, which causes ORA-12505 against PDBs/services like
	// FREEPDB1. The `sid` prop is often auto-populated from the URL path
	// (see connection.setURL), so dropping it here is the safe choice when
	// the caller asked for service-name semantics.
	serviceName := conn.GetProp("service_name")
	for key, new_key := range propMapping {
		if key == "sid" && serviceName != "" {
			continue
		}
		if val := conn.GetProp(key); val != "" {
			options[new_key] = val
		}
	}

	connStr := go_ora.BuildUrl(
		conn.GetProp("host"),
		cast.ToInt(conn.GetProp("port")),
		conn.GetProp("service_name"),
		conn.GetProp("username"),
		conn.GetProp("password"),
		options,
	)

	if tns := conn.GetProp("tns"); tns != "" {
		connStr = go_ora.BuildJDBC(conn.GetProp("username"), conn.GetProp("password"), tns, options)
	}

	return connStr
}

// ExecMultiContext runs multiple sql queries with context, stops at the first error
func (conn *OracleConn) ExecMultiContext(ctx context.Context, qs ...string) (result sql.Result, err error) {
	stmts := []string{}
	for _, q := range qs {
		q2 := strings.TrimRight(strings.TrimSpace(strings.ToLower(q)), ";")
		cond1 := strings.HasPrefix(q2, "begin") && strings.HasSuffix(q2, "end")
		cond2 := strings.Contains(q2, "execute immediate")
		if cond1 || cond2 {
			stmts = append(stmts, q) // PL/SQL block is one statement
			continue
		}

		for _, sql := range ParseSQLMultiStatements(q) {
			stmts = append(stmts, strings.TrimSuffix(sql, ";"))
		}
	}

	runner := statementRunner{exec: func(ctx context.Context, q string) (sql.Result, error) {
		return conn.Self().ExecContext(ctx, q)
	}}
	return runner.run(ctx, stmts)
}

func (conn *OracleConn) GetTableColumns(table *Table, fields ...string) (columns iop.Columns, err error) {
	columns, err = conn.BaseConn.GetTableColumns(table, fields...)
	if err != nil {
		// try synonym
		conn.SetProp("get_synonym", "true")
		columns, err = conn.BaseConn.GetTableColumns(table, fields...)
		conn.SetProp("get_synonym", "false")
	}
	return
}

// GetNativeType keeps the national types NVARCHAR2 and NCLOB, which hold text
// that a non-Unicode database charset cannot. Not NCHAR: go-ora reports
// VARCHAR2 result columns as NCHAR.
func (conn *OracleConn) GetNativeType(col iop.Column) (nativeType string, err error) {
	nativeType, err = conn.BaseConn.GetNativeType(col)
	if err != nil || !col.IsString() || col.IsBinary() {
		return
	}

	switch strings.ToUpper(col.DbType) {
	case "NCLOB":
		return "nclob", nil
	case "NVARCHAR2":
		length := 0
		if _, scanErr := fmt.Sscanf(nativeType, "varchar(%d)", &length); scanErr == nil && length <= 2000 {
			return g.F("nvarchar2(%d)", length), nil
		}
		return "nclob", nil // above the NVARCHAR2 limit of 2000 chars
	}
	return
}

// processOracleInsertRow binds strings for national (N) columns in the
// national charset. go-ora binds a plain string in the database charset.
func processOracleInsertRow(columns iop.Columns, row []any) []any {
	for i := range row {
		if i >= len(columns) {
			break
		}
		v, ok := row[i].(string)
		if !ok {
			continue
		}
		if dbType := columns[i].DbType; strings.EqualFold(dbType, "NVARCHAR2") || strings.EqualFold(dbType, "NCHAR") || strings.EqualFold(dbType, "NCLOB") {
			row[i] = go_ora.NVarChar(v)
		}
	}
	return row
}

func (conn *OracleConn) GenerateDDL(table Table, data iop.Dataset, temporary bool) (string, error) {

	ddl, err := conn.BaseConn.GenerateDDL(table, data, temporary)
	if err != nil {
		return ddl, g.Error(err)
	}

	ddl = strings.TrimSpace(ddl)

	ddl, err = table.AddPrimaryKeyToDDL(ddl, data.Columns)
	if err != nil {
		return ddl, g.Error(err)
	}

	// indexes only on the final table (see note in postgres GenerateDDL)
	if !temporary {
		for _, index := range table.Indexes(data.Columns) {
			idxDDL := index.CreateDDL()
			if idxDDL == "" {
				continue
			}
			ddl = strings.ReplaceAll(
				ddl,
				"EXCEPTION",
				g.F("EXECUTE IMMEDIATE '%s';\nEXCEPTION", idxDDL),
			)
		}
	}

	return ddl, nil
}

func (conn *OracleConn) SubmitTemplate(level string, templateMap map[string]string, name string, values map[string]interface{}) (data iop.Dataset, err error) {
	if cast.ToBool(conn.GetProp("get_synonym")) && name == "columns" {
		name = "columns_synonym"
	}
	return conn.BaseConn.SubmitTemplate(level, templateMap, name, values)
}

func (conn *OracleConn) sqlldrPath() string {
	if val := conn.GetProp("sqlldr_path"); val != "" {
		return val
	}
	return "sqlldr"
}

// BulkImportStream bulk import stream
func (conn *OracleConn) BulkImportStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	_, err = exec.LookPath(conn.sqlldrPath())
	if err != nil {
		g.Debug("sqlldr not found in path. Using cursor...")
		return conn.BaseConn.InsertBatchStream(tableFName, ds)
	} else if conn.GetProp("allow_bulk_import") != "true" {
		return conn.BaseConn.InsertBatchStream(tableFName, ds)
	}

	// needs to get columns to shape stream
	columns, err := conn.GetColumns(tableFName)
	if err != nil {
		err = g.Error(err, "could not get column list")
		return
	}

	// sqlldr cannot load char data into a BLOB as bytes, and HEXTORAW stops at 2000 bytes
	for _, col := range columns {
		if col.IsBinary() || g.In(strings.ToUpper(col.DbType), "BLOB", "RAW", "LONG RAW") {
			g.Debug("column %s is binary. Using cursor instead of sqlldr...", col.Name)
			return conn.BaseConn.InsertBatchStream(tableFName, ds)
		}
	}

	ds, err = ds.Shape(columns)
	if err != nil {
		err = g.Error(err, "could not shape stream")
		return
	}

	// logic to insert rows with values containing new line chars
	// addFilePath is additional rows to be inserted
	countTot, err := conn.SQLLoad(tableFName, ds, columns)
	if err != nil {
		return 0, g.Error(err, "Error with SQLLoad")
	}

	return countTot, nil
}

// SQLLoad uses sqlldr to Bulk Import
// cat test1.csv | sqlldr system/oracle@oracle.host:1521/xe control=sqlldr.ctl log=/dev/stdout bad=/dev/stderr
// cannot import when newline in value. Need to scan for new lines.
func (conn *OracleConn) SQLLoad(tableFName string, ds *iop.Datastream, tgtColumns ...iop.Columns) (count uint64, err error) {
	var stderr, stdout bytes.Buffer

	connURL := conn.ConnString()
	if su := conn.GetProp("ssh_url"); su != "" {
		connURL = su // use ssh url if specified
	}

	url, err := dburl.Parse(connURL)
	if err != nil {
		err = g.Error(err, "Error dburl.Parse(conn.URL)")
		return
	}

	// write to ctlPath
	ctlPath := path.Join(env.GetTempFolder(), g.NewTsID(g.F("oracle.%s.sqlldr", env.CleanTableName(tableFName)))+".ctl")
	ctlStr := g.R(
		conn.BaseConn.GetTemplateValue("core.sqlldr"),
		"table", tableFName,
		"columns", conn.getColumnsString(ds, tgtColumns...),
	)
	err = os.WriteFile(
		ctlPath,
		[]byte(ctlStr),
		0755,
	)
	if err != nil {
		err = g.Error(err, "Error writing to "+ctlPath)
		return
	}

	g.Debug("sqlldr ctl file content (%s):\n%s", ctlPath, ctlStr)

	password, _ := url.User.Password()
	hostPort := url.Host
	sid := strings.ReplaceAll(url.Path, "/", "")
	credHost := fmt.Sprintf(
		"%s/%s@%s/%s", url.User.Username(),
		password, hostPort, sid,
	)

	dataPath := "/dev/stdin"
	logPath := "/dev/stdout"

	// the columns that need post-updates
	postUpdates := cmap.New[int]()

	if runtime.GOOS == "windows" {
		dataPath = path.Join(env.GetTempFolder(), g.NewTsID(g.F("oracle.%s", env.CleanTableName(tableFName)))+".temp.csv")
		logPath = path.Join(env.GetTempFolder(), g.NewTsID(g.F("oracle.%s", env.CleanTableName(tableFName)))+".log")

		file, err := os.Create(dataPath)
		if err != nil {
			err = g.Error(err, "could not create temp file")
			return 0, err
		}

		g.Debug("writing to temp csv file: %s", dataPath)
		err = conn.writeCsv(ds, file, &postUpdates)
		if err != nil {
			err = g.Error(err, "could not write to temp file")
			return 0, err
		}

		defer func() {
			file.Close()
			env.RemoveLocalTempFile(dataPath)
		}()

		defer func() { env.RemoveLocalTempFile(logPath) }()
	}

retry:
	proc := exec.CommandContext(ds.Context.Ctx,
		conn.sqlldrPath(),
		"'"+credHost+"'",
		"control="+ctlPath,
		"discardmax=0",
		"errors=0",
		"data="+dataPath,
		"log="+logPath,
		"bad="+logPath,
	)
	proc.WaitDelay = 15 * time.Second

	ds.SetConfig(conn.Props())
	proc.Stderr = &stderr
	proc.Stdout = &stdout

	if runtime.GOOS != "windows" {
		proc.Stdin = conn.sqlLoadCsvReader(ds, &postUpdates)
	}

	// run and wait for finish
	cmdStr := strings.ReplaceAll(strings.Join(proc.Args, " "), credHost, "****")
	g.Debug(cmdStr)
	err = proc.Run()

	// Delete ctrl file
	defer func() { env.RemoveLocalTempFile(ctlPath) }()

	if err != nil {
		if strings.Contains(err.Error(), "text file busy") {
			g.Warn("could not start sqlldr (%s), retrying...", err.Error())
			time.Sleep(1 * time.Second)
			goto retry
		}

		errOutput := stderr.String() + stdout.String()

		// detect OOM specifically so users get actionable guidance
		if strings.Contains(errOutput, "SQL*Loader-700") || strings.Contains(errOutput, "Out of memory") {
			return ds.Count, g.Error(
				err,
				"SQL*Loader ran out of memory (SQL*Loader-700). Try reducing batch size or the char() allocation size for string columns.\n\nOutput:\n%s",
				errOutput,
			)
		}

		err = g.Error(
			err,
			fmt.Sprintf(
				"Oracle Import Command:\n%s\n\nControl File:\n%s\n\nOracle Import Error:%s\n%s",
				cmdStr, ctlStr, stderr.String(), stdout.String(),
			),
		)
		return ds.Count, err
	}

	if ds.Err() != nil {
		return ds.Count, g.Error(ds.Err(), "context error")
	}

	// transformation to correctly post process quotes, newlines, and delimiter afterwards
	setCols := []string{}
	for _, c := range postUpdates.Items() {
		col := ds.Columns[c]
		colName := conn.Quote(col.Name)
		expr := fmt.Sprintf(
			`REPLACE(REPLACE(%s, chr(13)), '~/N/~', chr(10))`,
			conn.Quote(colName),
		)
		setCols = append(
			setCols, fmt.Sprintf(`%s = %s`, conn.Quote(colName), expr),
		)
	}

	// do update statement if needed
	if len(setCols) > 0 {
		setColsStr := strings.Join(setCols, ", ")
		sql := fmt.Sprintf(`UPDATE %s SET %s`, tableFName, setColsStr)
		_, err = conn.Exec(sql)
		if err != nil {
			err = g.Error(err, "could not apply post update query")
			return
		}
	}
	return ds.Count, err
}

// CurrentSchema returns the name of the current schema
func (conn *OracleConn) CurrentSchema() (schemaName string, err error) {
	if schemaName = conn.GetProp("schema"); schemaName != "" {
		return schemaName, nil
	}

	data, err := conn.Query("SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') FROM dual")
	if err != nil {
		return schemaName, g.Error(err)
	}

	schemaName = cast.ToString(data.Rows[0][0])
	conn.SetProp("schema", schemaName)

	return schemaName, nil
}

func (conn *OracleConn) getColumnsString(ds *iop.Datastream, tgtColumns ...iop.Columns) string {
	// build lookup of target column length by name (from GetColumns/metadata)
	tgtLength := map[string]int{}
	tgtLob := map[string]bool{}
	if len(tgtColumns) > 0 {
		for _, col := range tgtColumns[0] {
			// Oracle reports data_length=4000 for LOB columns, which are not limited to 4000
			switch strings.ToUpper(col.DbType) {
			case "CLOB", "NCLOB", "BLOB", "LONG":
				tgtLob[strings.ToLower(col.Name)] = true
				continue
			}
			if col.DbPrecision > 0 {
				tgtLength[strings.ToLower(col.Name)] = col.DbPrecision
			} else if col.Stats.MaxLen > 0 {
				tgtLength[strings.ToLower(col.Name)] = col.Stats.MaxLen
			}
		}
	}

	columnsString := ""
	for _, col := range ds.Columns {
		expr := ""
		colName := conn.Quote(col.Name)
		colNameEscaped := strings.ReplaceAll(colName, `"`, `\"`)
		if col.Type == iop.DateType {
			expr = fmt.Sprintf(
				`"TO_DATE(:%s, 'YYYY-MM-DD HH24:MI:SS')"`,
				colNameEscaped,
			)
		} else if col.Type == iop.DatetimeType || col.Type == iop.TimestampType {
			expr = fmt.Sprintf(
				`"TO_TIMESTAMP(:%s, 'YYYY-MM-DD HH24:MI:SS.FF6')"`,
				colNameEscaped,
			)
		} else if col.Type == iop.TimestampzType {
			expr = fmt.Sprintf(
				`"TO_TIMESTAMP_TZ(:%s, 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')"`,
				colNameEscaped,
			)
		} else if col.IsString() {
			charSize := 400000 // default fallback when precision is unknown
			if p, ok := tgtLength[strings.ToLower(col.Name)]; ok && p > 0 {
				charSize = p
			} else if col.DbPrecision > 0 {
				charSize = col.DbPrecision
			} else if col.Stats.MaxLen > 0 && !tgtLob[strings.ToLower(col.Name)] {
				// a LOB keeps the default: MaxLen is from a sample of rows
				charSize = col.Stats.MaxLen
			}
			expr = g.F("char(%d) NULLIF %s=BLANKS", charSize, colName)
		}
		columnsString += fmt.Sprintf("  %s %s,\n", colName, expr)
	}
	return strings.TrimSuffix(columnsString, ",\n")
}

// sqlLoadCsvReader creates a Reader with with a newline checker
// for SQLoad.
func (conn *OracleConn) sqlLoadCsvReader(ds *iop.Datastream, pu *cmap.ConcurrentMap[string, int]) (r *io.PipeReader) {
	pipeR, pipeW := io.Pipe()

	go func() {
		defer pipeW.Close()
		err := conn.writeCsv(ds, pipeW, pu)
		if err != nil && !strings.Contains(err.Error(), io.ErrClosedPipe.Error()) {
			ds.Context.CaptureErr(g.Error(err, "error writing to sqlldr stdin pipe"))
			ds.Context.Cancel()
			return
		}
	}()

	return pipeR
}

func (conn *OracleConn) writeCsv(ds *iop.Datastream, writer io.Writer, pu *cmap.ConcurrentMap[string, int]) (err error) {

	w := csv.NewWriter(writer)

	_, err = w.Write(ds.Columns.Names())
	if err != nil {
		ds.Context.CaptureErr(g.Error(err, "Error writing ds.Fields"))
		ds.Context.Cancel()
		return
	}

	for row0 := range ds.Rows() {
		// convert to csv string
		row := make([]string, len(row0))
		for i, val := range row0 {
			if val == nil {
				row[i] = ""
				continue
			}

			valS := ds.Sp.CastToStringCSV(i, val, ds.Columns[i].Type)
			if strings.Contains(valS, "\n") {
				valS = strings.ReplaceAll(valS, "\r", "")
				valS = strings.ReplaceAll(valS, "\n", `~/N/~`)
				pu.Set(cast.ToString(i), i)
			}

			if ds.Columns[i].Type == iop.DateType {
				// casting unsafely, but has been determined by ParseString
				// convert to Oracle Time format
				val = ds.Sp.CastValWithoutStats(i, val, ds.Columns[i].Type)
				valS = val.(time.Time).Format("2006-01-02 15:04:05")
			} else if ds.Columns[i].Type == iop.DatetimeType || ds.Columns[i].Type == iop.TimestampType {
				// convert to Oracle Timestamp format
				val = ds.Sp.CastValWithoutStats(i, val, ds.Columns[i].Type)
				valS = val.(time.Time).Format("2006-01-02 15:04:05.000000")
			} else if ds.Columns[i].Type == iop.TimestampzType {
				// convert to Oracle Timestamp format
				val = ds.Sp.CastValWithoutStats(i, val, ds.Columns[i].Type)
				valS = val.(time.Time).Format("2006-01-02 15:04:05.000000 -07:00")
			}
			row[i] = valS
		}

		_, err = w.Write(row)
		if err != nil {
			ds.Context.CaptureErr(g.Error(err, "Error w.Write(row)"))
			ds.Context.Cancel()
			return
		}
		w.Flush()

	}

	return
}

// GenerateInsertStatement returns the proper INSERT statement
func (conn *OracleConn) GenerateInsertStatement(tableName string, cols iop.Columns, numRows int) string {
	fields := cols.Names()
	values := make([]string, len(fields))
	qFields := make([]string, len(fields)) // quoted fields

	intos := []string{}
	c := 0
	for n := 0; n < numRows; n++ {
		for i, field := range fields {
			c++
			valField := strings.TrimPrefix(strings.ReplaceAll(field, `"`, ""), "_") // cannot start with "_"
			if len(valField) > 28 {
				valField = valField[:28]
			}
			values[i] = conn.bindVar(i+1, valField, n, c)
			qFields[i] = conn.Self().Quote(field)
		}

		// for Oracle
		intos = append(intos, g.R(
			"INTO {table} ({fields}) values  ({values})",
			"table", tableName,
			"fields", strings.Join(qFields, ", "),
			"values", strings.Join(values, ","),
		))
	}

	g.Trace("Count of Bind Vars: %d", c)
	statement := g.R(
		`INSERT ALL {intosStr} select 1 from DUAL`,
		"intosStr", strings.Join(intos, "\n"),
	)
	return statement
}

// CastColumnForSelect casts to the correct target column type
func (conn *OracleConn) CastColumnForSelect(srcCol iop.Column, tgtCol iop.Column) (selectStr string) {
	qName := conn.Self().Quote(srcCol.Name)
	srcDbType := strings.ToLower(srcCol.DbType)
	tgtDbType := strings.ToLower(tgtCol.DbType)
	tgtCol.DbPrecision = lo.Ternary(tgtCol.DbPrecision == 0, 4000, tgtCol.DbPrecision)

	switch {
	case srcDbType == "xmltype":
		// XMLTYPE columns cause the go-ora driver to hang when reading directly.
		// Cast to CLOB to extract XML content as text.
		// See: https://github.com/sijms/go-ora/issues/562
		selectStr = g.F("(%s).getclobval()", qName)
	case srcDbType != "clob" && tgtDbType == "clob":
		selectStr = g.F("to_clob(%s)", qName)
	case srcDbType == "clob" && tgtCol.IsString() && tgtDbType != "clob" && tgtDbType != "nclob":
		selectStr = g.F("cast(%s as varchar2(%d))", qName, tgtCol.DbPrecision)
	default:
		selectStr = qName
	}

	return selectStr
}
