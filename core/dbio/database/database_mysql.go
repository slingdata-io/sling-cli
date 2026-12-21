package database

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"cloud.google.com/go/cloudsqlconn"
	cloudsqlmysql "cloud.google.com/go/cloudsqlconn/mysql/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/spf13/cast"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/xo/dburl"
)

// MySQLConn is a MySQL or MariaDB connection
type MySQLConn struct {
	BaseConn
	URL                string
	isCloudSQL         bool
	localInfileEnabled bool
	cloudSQLCleanup    func()
	tlsRegistered      bool   // a tls config is registered under sling_conn_id
	dsn                string // the last DSN from GetURL, used to open the db
}

// Init initiates the object
func (conn *MySQLConn) Init() error {

	conn.BaseConn.URL = conn.URL
	conn.BaseConn.Type = dbio.TypeDbMySQL
	conn.BaseConn.defaultPort = 3306

	if strings.HasPrefix(conn.URL, "mariadb://") {
		conn.BaseConn.Type = dbio.TypeDbMariaDB
	}

	// Turn off Bulk export for now
	// the LoadDataOutFile needs special circumstances
	conn.BaseConn.SetProp("allow_bulk_export", "false")

	// Enable allowAllFiles for LOAD DATA LOCAL INFILE via RegisterReaderHandler
	// This is required for the go-sql-driver to use Reader:: syntax
	if conn.BaseConn.GetProp("allow_all_files") == "" &&
		conn.BaseConn.GetProp("allowAllFiles") == "" {
		conn.BaseConn.SetProp("allow_all_files", "true")
	}

	instance := Connection(conn)
	conn.BaseConn.instance = &instance

	return conn.BaseConn.Init()
}

// checkLocalInfileEnabled checks if the MySQL server allows LOCAL INFILE
// and caches the result in the struct field for subsequent calls
func (conn *MySQLConn) checkLocalInfileEnabled() {
	// Query the server using raw DB to avoid datastream context issues
	var varName, varValue string
	err := conn.db.QueryRow("SHOW GLOBAL VARIABLES LIKE 'local_infile'").Scan(&varName, &varValue)
	if err != nil {
		g.Debug("could not check local_infile variable: %v", err)
		return
	}

	conn.localInfileEnabled = strings.ToLower(varValue) == "on" || varValue == "1"

	if conn.localInfileEnabled {
		g.Debug("local_infile is enabled on MySQL server")
	}
}

// GetURL returns the processed URL
func (conn *MySQLConn) GetURL(newURL ...string) string {
	connURL := conn.BaseConn.URL
	if len(newURL) > 0 {
		connURL = newURL[0]
	}

	connURL = strings.Replace(connURL, "mariadb://", "mysql://", 1)
	u, err := dburl.Parse(connURL)
	if err != nil {
		g.LogError(err, "could not parse MySQL URL")
		return connURL
	}

	// param keys from https://github.com/go-sql-driver/mysql?tab=readme-ov-file#parameters
	paramKeyMapping := map[string]string{
		"allow_all_files":             "allowAllFiles",
		"allow_cleartext_passwords":   "allowCleartextPasswords",
		"allow_fallback_to_plaintext": "allowFallbackToPlaintext",
		"allow_native_passwords":      "allowNativePasswords",
		"allow_old_passwords":         "allowOldPasswords",
		"charset":                     "charset",
		"check_conn_liveness":         "checkConnLiveness",
		"collation":                   "collation",
		"client_found_rows":           "clientFoundRows",
		"columns_with_alias":          "columnsWithAlias",
		"interpolate_params":          "interpolateParams",
		"loc":                         "loc",
		"time_truncate":               "timeTruncate",
		"max_allowed_packet":          "maxAllowedPacket",
		"multi_statements":            "multiStatements",
		"parse_time":                  "parseTime",
		"read_timeout":                "readTimeout",
		"reject_read_only":            "rejectReadOnly",
		"server_pub_key":              "serverPubKey",
		"timeout":                     "timeout",
		"tls":                         "tls",
		"write_timeout":               "writeTimeout",
		"connection_attributes":       "connectionAttributes",
	}

	query := u.Query()
	for key, libKey := range paramKeyMapping {
		if val := conn.GetProp(key); val != "" {
			query.Set(libKey, val)
		}
		if libKey != key {
			if val := conn.GetProp(libKey); val != "" {
				query.Set(libKey, val)
			}
		}
	}

	// use the tls config registered in Connect, it has the original host as ServerName
	if val := strings.ToLower(query.Get("tls")); val == "custom" || (val == "true" && conn.tlsRegistered) {
		query.Set("tls", conn.GetProp("sling_conn_id"))
	}

	// reconstruct the url
	u.RawQuery = query.Encode()
	u, err = dburl.Parse(u.String())
	if err != nil {
		g.LogError(err, "could not parse MySQL URL")
		return connURL
	}

	conn.dsn = u.DSN
	return u.DSN
}

// skipQueryCache reopens the db so that each session has query_cache_type=0.
// The MySQL 5.7 query cache returns a result in the protocol format of the
// client that cached it (MySQL bug #83346). A client that negotiated a
// different CLIENT_DEPRECATE_EOF value then panics or gets zero rows.
func (conn *MySQLConn) skipQueryCache() error {
	var cacheType string
	var cacheSize int64
	err := conn.db.QueryRow("select @@query_cache_type, @@query_cache_size").Scan(&cacheType, &cacheSize)
	if err != nil || cacheSize == 0 || strings.EqualFold(cacheType, "OFF") || cacheType == "0" {
		return nil // MySQL 8+ has no query cache
	}
	if usePool {
		g.Debug("query cache is on and USE_POOL is set, sessions keep the query cache")
		return nil
	}

	cfg, err := mysql.ParseDSN(conn.dsn)
	if err != nil {
		return g.Error(err, "could not parse MySQL DSN")
	}
	if cfg.Params == nil {
		cfg.Params = map[string]string{}
	}
	cfg.Params["query_cache_type"] = "0"

	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return g.Error(err, "could not make MySQL connector")
	}
	db := sqlx.NewDb(sql.OpenDB(connector), "mysql")
	if err = db.PingContext(conn.Context().Ctx); err != nil {
		db.Close()
		return g.Error(err, "could not connect with query_cache_type=0")
	}

	conn.db.Close()
	conn.db = db
	g.Debug("query cache is on, set query_cache_type=0 for sling sessions")
	return nil
}

func (conn *MySQLConn) Connect(timeOut ...int) (err error) {

	// Check if this is a Cloud SQL connection with IAM auth
	if conn.GetProp("gcp_instance") != "" && conn.GetProp("gcp_use_iam_auth") == "true" {
		conn.isCloudSQL = true
		g.Trace("detected Cloud SQL connection with IAM authentication")
		return conn.connectCloudSQL(timeOut...)
	}

	// register tls
	tlsConfig, err := conn.makeTlsConfig()
	if err != nil {
		return g.Error(err, "could not register tls")
	} else if tlsConfig != nil {
		// the driver takes ServerName from the address, which is 127.0.0.1 through a tunnel
		if u, err := url.Parse(conn.Self().ConnString()); err == nil && tlsConfig.ServerName == "" && !tlsConfig.InsecureSkipVerify {
			tlsConfig.ServerName = u.Hostname()
		}
		mysql.RegisterTLSConfig(conn.GetProp("sling_conn_id"), tlsConfig)
		conn.tlsRegistered = true
	}

	err = conn.BaseConn.Connect(timeOut...)
	if err != nil {
		return err
	}

	if err = conn.skipQueryCache(); err != nil {
		return err
	}

	// Check and cache local_infile setting after connect
	conn.checkLocalInfileEnabled()

	return nil
}

// connectCloudSQL establishes a connection to Google Cloud SQL MySQL using IAM authentication
func (conn *MySQLConn) connectCloudSQL(timeOut ...int) error {
	ctx := conn.Context().Ctx

	// Build instance connection name: project:region:instance
	gcpProject := conn.GetProp("gcp_project")
	gcpRegion := conn.GetProp("gcp_region")
	gcpInstance := conn.GetProp("gcp_instance")

	if gcpProject == "" || gcpRegion == "" || gcpInstance == "" {
		return g.Error("gcp_project, gcp_region, and gcp_instance are required for Cloud SQL IAM authentication")
	}

	instanceName := fmt.Sprintf("%s:%s:%s", gcpProject, gcpRegion, gcpInstance)
	g.Debug("cloud SQL instance connection name: %s", instanceName)

	// Build dialer options with IAM authentication
	dialerOpts := []cloudsqlconn.Option{
		cloudsqlconn.WithIAMAuthN(),
	}

	// Support lazy refresh for serverless environments
	if cast.ToBool(conn.GetProp("gcp_lazy_refresh")) {
		g.Trace("enabling lazy refresh mode for Cloud SQL connector")
		dialerOpts = append(dialerOpts, cloudsqlconn.WithLazyRefresh())
	}

	// Support three credential methods: ADC (default), credentials file, or credentials JSON
	if credJSON := conn.GetProp("gcp_key_body"); credJSON != "" {
		decodedCredJSON, err := iop.DecodeJSONIfBase64(credJSON)
		if err != nil {
			return g.Error(err, "could not decode GCP credentials")
		}
		dialerOpts = append(dialerOpts, cloudsqlconn.WithCredentialsJSON([]byte(decodedCredJSON)))
	} else if credsFile := conn.GetProp("gcp_key_file"); credsFile != "" {
		dialerOpts = append(dialerOpts, cloudsqlconn.WithCredentialsFile(credsFile))
	} else {
		g.Debug("using Application Default Credentials (ADC) for Cloud SQL authentication")
	}

	// Support private IP connections
	defaultDialOpts := []cloudsqlconn.DialOption{}
	if cast.ToBool(conn.GetProp("gcp_use_private_ip")) {
		g.Trace("using private IP for Cloud SQL connection")
		defaultDialOpts = append(defaultDialOpts, cloudsqlconn.WithPrivateIP())
	}
	if len(defaultDialOpts) > 0 {
		dialerOpts = append(dialerOpts, cloudsqlconn.WithDefaultDialOptions(defaultDialOpts...))
	}

	// Generate unique driver name to avoid conflicts with multiple Cloud SQL connections
	driverName := fmt.Sprintf("cloudsql-mysql-%d", time.Now().UnixNano())
	g.Trace("registering Cloud SQL MySQL driver: %s", driverName)

	// Register the Cloud SQL MySQL driver
	cleanup, err := cloudsqlmysql.RegisterDriver(driverName, dialerOpts...)
	if err != nil {
		return g.Error(err, "could not register Cloud SQL MySQL driver")
	}

	// Store cleanup function for later use
	conn.cloudSQLCleanup = func() {
		if err := cleanup(); err != nil {
			g.LogError(err, "error during Cloud SQL cleanup")
		}
	}

	// Format the IAM username (MySQL uses short format without domain)
	user := conn.formatIAMUsername()
	database := conn.GetProp("database")

	if database == "" {
		conn.cloudSQLCleanup()
		return g.Error("database property is required for Cloud SQL connection")
	}

	// Build MySQL DSN for Cloud SQL
	// Format: user@driver-name(instance-connection-name)/database?parseTime=true
	dsn := fmt.Sprintf("%s@%s(%s)/%s?parseTime=true",
		user, driverName, instanceName, database)

	g.Trace("connecting to Cloud SQL MySQL instance => %s", dsn)

	// Open the connection using the Cloud SQL driver
	db, err := sqlx.Open(driverName, dsn)
	if err != nil {
		conn.cloudSQLCleanup()
		return g.Error(err, "could not open Cloud SQL MySQL connection")
	}

	conn.db = db

	// Configure connection pool settings
	maxConns := cast.ToInt(conn.GetProp("max_conns"))
	if maxConns == 0 {
		maxConns = 25
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns / 4) // 25% of max connections
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)

	g.Trace("cloud SQL connection pool configured: max_open=%d, max_idle=%d", maxConns, maxConns/4)

	// Set timeout if provided
	timeout := 15
	if len(timeOut) > 0 && timeOut[0] > 0 {
		timeout = timeOut[0]
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
	defer cancel()

	// Test the connection
	if err = db.PingContext(timeoutCtx); err != nil {
		conn.cloudSQLCleanup()
		errorMsg := err.Error()

		// Provide helpful troubleshooting hints
		hints := []string{
			"Common issues:",
			"1. IAM authentication not enabled on instance: gcloud sql instances patch INSTANCE --database-flags=cloudsql_iam_authentication=on",
			"2. Service account missing 'Cloud SQL Client' role: gcloud projects add-iam-policy-binding PROJECT --member=serviceAccount:SA@PROJECT.iam.gserviceaccount.com --role=roles/cloudsql.client",
			"3. Database user not created with IAM auth: CREATE USER 'username'@'%' IDENTIFIED WITH authentication_cloudsql_iam;",
			"4. Username format incorrect (should be short format, e.g., 'my-sa' not 'my-sa@project.iam')",
			"5. Network connectivity issue (check gcp_use_private_ip setting and VPC configuration)",
		}

		return g.Error("Cloud SQL connection ping failed: %s\n%s", errorMsg, strings.Join(hints, "\n"))
	}

	conn.BaseConn.URL = fmt.Sprintf("mysql://%s@cloudsql(%s)/%s", user, instanceName, database)
	conn.Type = dbio.TypeDbMySQL

	if !cast.ToBool(conn.GetProp("silent")) {
		g.Debug(`opened "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
	}

	conn.postConnect()

	// Check and cache local_infile setting after connect
	conn.checkLocalInfileEnabled()

	return nil
}

// formatIAMUsername formats the username for MySQL Cloud SQL IAM authentication
// MySQL requires a short username format (max 32 chars) without domain suffixes
// Examples:
//   - my-sa@my-project.iam.gserviceaccount.com -> my-sa
//   - my-sa@my-project.iam -> my-sa
//   - user@gmail.com -> user
func (conn *MySQLConn) formatIAMUsername() string {
	user := conn.GetProp("user")

	if user == "" {
		g.Warn("Cloud SQL username not specified, using 'root'")
		return "root"
	}

	originalUser := user

	// Remove .gserviceaccount.com suffix if present
	user = strings.TrimSuffix(user, ".gserviceaccount.com")

	// Remove .iam suffix if present
	user = strings.TrimSuffix(user, ".iam")

	// Extract just the username part (everything before @)
	if idx := strings.Index(user, "@"); idx > 0 {
		user = user[:idx]
	}

	// MySQL has a 32-character username limit
	if len(user) > 32 {
		g.Warn("Username exceeds MySQL's 32-character limit: %s (length: %d)", user, len(user))
	}

	if user != originalUser {
		g.Trace("formatted IAM username: %s -> %s", originalUser, user)
	}

	return user
}

// Close closes the MySQL connection and cleans up Cloud SQL resources if applicable
func (conn *MySQLConn) Close() error {
	// Cleanup Cloud SQL resources first
	if conn.isCloudSQL {
		g.Trace("closing Cloud SQL connection and cleaning up resources")

		if conn.cloudSQLCleanup != nil {
			conn.cloudSQLCleanup()
			conn.cloudSQLCleanup = nil
		}
	}

	// Call base connection close
	return conn.BaseConn.Close()
}

func (conn *MySQLConn) GenerateDDL(table Table, data iop.Dataset, temporary bool) (string, error) {

	ddl, err := conn.BaseConn.GenerateDDL(table, data, temporary)
	if err != nil {
		return ddl, g.Error(err)
	}

	ddl, err = table.AddPrimaryKeyToDDL(ddl, data.Columns)
	if err != nil {
		return ddl, g.Error(err)
	}

	// indexes & comments only on the final table (see note in postgres GenerateDDL)
	if !temporary {
		for _, index := range table.Indexes(data.Columns) {
			if idxDDL := index.CreateDDL(); idxDDL != "" {
				ddl = ddl + ";\n" + idxDDL
			}
		}

		for _, stmt := range table.ColumnCommentsDDL(conn, data.Columns) {
			ddl = ddl + ";\n" + stmt
		}
	}

	return ddl, nil
}

// BulkInsert
// Common Error: ERROR 3948 (42000) at line 1: Loading local data is disabled; this must be enabled on both the client and server sides
// Need to enable on serer side: https://stackoverflow.com/a/60027776
// mysql server needs to be launched with '--local-infile=1' flag
// mysql --local-infile=1 -h {host} -P {port} -u {user} -p{password} mysql -e "LOAD DATA LOCAL INFILE '/dev/stdin' INTO TABLE {table} FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '\"' IGNORE 1 LINES;"

// mysqlLaneExportHook is set by the closed database_mysql_arrow..go. The stub
// reads through the ADBC driver.
var mysqlLaneExportHook = func(conn *MySQLConn, adbcConn *ArrowDBConn, sql string) (*iop.Datastream, error) {
	return adbcConn.laneExportStream(sql, nil)
}

// laneExportStream is the lane's read.
func (conn *MySQLConn) laneExportStream(adbcConn *ArrowDBConn, sql string) (*iop.Datastream, error) {
	return mysqlLaneExportHook(conn, adbcConn, sql)
}

// BulkExportStream bulk Export
func (conn *MySQLConn) BulkExportStream(table Table) (ds *iop.Datastream, err error) {
	// Arrow lane: read Arrow records when the gate marked this connection. A
	// stage 2 decline reads rows with the native driver.
	if adbcConn, ok := conn.BaseConn.arrowLaneReader(); ok {
		ds, err = conn.laneExportStream(adbcConn, table.Select())
		if !errors.Is(err, ErrArrowLaneDeclined) {
			return ds, err
		}
	}

	_, err = exec.LookPath("mysql")
	if err != nil {
		g.Trace("mysql not found in path. Using cursor...")
		return conn.BaseConn.StreamRows(table.Select(), g.M("columns", table.Columns))
	} else if runtime.GOOS == "windows" {
		return conn.BaseConn.StreamRows(table.Select(), g.M("columns", table.Columns))
	}

	if conn.BaseConn.GetProp("allow_bulk_export") != "true" {
		return conn.BaseConn.StreamRows(table.Select(), g.M("columns", table.Columns))
	}

	copyCtx := g.NewContext(conn.Context().Ctx)
	stdOutReader, err := conn.LoadDataOutFile(copyCtx, table.Select())
	if err != nil {
		return ds, err
	}

	csv := iop.CSV{Reader: stdOutReader}
	ds, err = csv.ReadStreamContext(copyCtx.Ctx)

	return ds, err
}

// BulkImportStream bulk import stream
func (conn *MySQLConn) BulkImportStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	// Check ADBC first
	if conn.UseADBC() {
		conn.Commit()
		return conn.adbc.BulkImportStream(tableFName, ds)
	}

	// Get columns to shape stream
	columns, err := conn.GetColumns(tableFName)
	if err != nil {
		err = g.Error(err, "could not get column list")
		return
	}

	ds, err = ds.Shape(columns)
	if err != nil {
		err = g.Error(err, "could not shape stream")
		return
	}

	// Check server capability (cached from connect)
	// Note: LoadDataLocal keeps the connection busy, so we can't use it when
	// adjust_column_type is enabled (it requires queries during load)
	useBulk := conn.GetProp("use_bulk") != "false"
	adjustColumnType := cast.ToBool(conn.GetProp("adjust_column_type"))

	if conn.localInfileEnabled && useBulk && !adjustColumnType {
		// Use native Go driver - no external binary needed
		return conn.LoadDataLocal(tableFName, ds)
	}

	// Log why we're not using LoadDataLocal
	if !conn.localInfileEnabled {
		g.Debug("local_infile is disabled on server, using fallback")
	} else if !useBulk {
		g.Debug("use_bulk is false, using InsertBatchStream")
	} else if adjustColumnType {
		g.Debug("adjust_column_type enabled, using InsertBatchStream to allow concurrent queries")
	}

	// Final fallback: InsertBatchStream
	g.Trace("using InsertBatchStream as fallback")
	return conn.BaseConn.InsertBatchStream(tableFName, ds)
}

// LoadDataOutFile Bulk Export
// Possible error: ERROR 1227 (42000) at line 1: Access denied; you need (at least one of) the FILE privilege(s) for this operation
// File privilege needs to be granted to user
// also the --secure-file-priv option needs to be set properly for it to work.
// https://stackoverflow.com/questions/9819271/why-is-mysql-innodb-insert-so-slow to improve innodb insert speed
func (conn *MySQLConn) LoadDataOutFile(ctx *g.Context, sql string) (stdOutReader io.Reader, err error) {
	var stderr bytes.Buffer
	url, err := dburl.Parse(conn.URL)
	if err != nil {
		err = g.Error(err, "Error dburl.Parse(conn.URL)")
		return
	}

	password, _ := url.User.Password()
	host := strings.ReplaceAll(url.Host, ":"+url.Port(), "")
	database := strings.ReplaceAll(url.Path, "/", "")
	query := g.R(
		`{sql} INTO OUTFILE '/dev/stdout'
		FIELDS ENCLOSED BY '"' TERMINATED BY ',' ESCAPED BY '"'
		LINES TERMINATED BY '\r\n'`,
		"sql", sql,
	)
	proc := exec.Command(
		"mysql",
		// "--local-infile=1",
		"-h", host,
		"-P", url.Port(),
		"-u", url.User.Username(),
		"-p"+password,
		database,
		"-e", strings.ReplaceAll(query, "\n", " "),
	)
	proc.Stderr = &stderr
	stdOutReader, err = proc.StdoutPipe()

	go func() {
		err := proc.Run()
		if err != nil {
			// bytes, _ := proc.CombinedOutput()
			cmdStr := strings.ReplaceAll(strings.Join(proc.Args, " "), password, "****")
			err = g.Error(
				err,
				fmt.Sprintf(
					"MySQL Export Command -> %s\nMySQL Export Error  -> %s",
					cmdStr, stderr.String(),
				),
			)
			ctx.CaptureErr(err)
			g.LogError(err, "could not export from MySQL")
		}
	}()

	return stdOutReader, err
}

// LoadDataLocal uses go-sql-driver/mysql's RegisterReaderHandler for LOAD DATA LOCAL INFILE
// This allows streaming data directly to MySQL without requiring the external mysql binary
func (conn *MySQLConn) LoadDataLocal(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	// Generate unique handler name to avoid conflicts in concurrent operations
	handlerName := "sling_" + uuid.New().String()

	// The MySQL LOAD DATA template uses IGNORE 1 LINES, so we need the header.
	// BoolAsInt is required because MySQL's LOAD DATA doesn't convert true/false to 1/0.
	// EscapeBackslash is required because MySQL uses backslash as escape character
	// (e.g., \N = NULL, \" = quote). We need to double backslashes in data so
	// literal backslashes are preserved and not interpreted as escape sequences.
	cfg := iop.LoaderStreamConfig(true)
	cfg.BoolAsInt = true
	cfg.EscapeBackslash = true
	cfg.BinaryAsHex = true

	// Each batch in the datastream needs its own LOAD DATA LOCAL INFILE execution,
	// because the reader handler is consumed once per Exec. Without a per-batch loop,
	// only the first batch is loaded when batch_limit splits the stream and the rest
	// is silently dropped.
	defer mysql.DeregisterReaderHandler(handlerName)

	// binary columns are hex-encoded in the CSV (BinaryAsHex), so read them
	// into positional @vars and decode via UNHEX on load
	columnsSpec := ""
	hasBinary := false
	for _, col := range ds.Columns {
		if col.IsBinary() {
			hasBinary = true
			break
		}
	}
	if hasBinary {
		fields := make([]string, len(ds.Columns))
		sets := []string{}
		for i, col := range ds.Columns {
			if col.IsBinary() {
				varName := g.F("@v%d", i)
				fields[i] = varName
				sets = append(sets, g.F("%s = UNHEX(%s)", conn.Quote(col.Name), varName))
			} else {
				fields[i] = conn.Quote(col.Name)
			}
		}
		columnsSpec = g.F("\n(%s)\nSET %s", strings.Join(fields, ", "), strings.Join(sets, ", "))
	}

	tmpl := conn.GetTemplateValue("core.load_data_local_reader")
	loadQuery := g.R(tmpl,
		"handler_name", handlerName,
		"table", tableFName,
		"columns_spec", columnsSpec,
	)
	g.Trace("LoadDataLocal query: %s", loadQuery)

	for batchR := range ds.NewCsvReaderChnl(cfg) {
		reader := batchR.Reader
		mysql.RegisterReaderHandler(handlerName, func() io.Reader {
			return reader
		})

		_, err = conn.Exec(loadQuery)
		if err != nil {
			return ds.Count, g.Error(err, "LoadDataLocal failed for table %s", tableFName)
		}
	}

	if err = ds.Err(); err != nil {
		return ds.Count, g.Error(err, "datastream error during LoadDataLocal for table %s", tableFName)
	}

	return ds.Count, nil
}

// UPSERT
// https://vladmihalcea.com/how-do-upsert-and-merge-work-in-oracle-sql-server-postgresql-and-mysql/
// GenerateMergeSQL generates the upsert SQL using the database default strategy (delete_insert).
func (conn *MySQLConn) GenerateMergeSQL(srcTable string, tgtTable string, pkFields []string) (sql string, err error) {
	return conn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, nil)
}

// GenerateMergeSQLWithStrategy generates the merge SQL using the specified strategy.
// MySQL only supports insert and delete_insert strategies (no native MERGE support).
func (conn *MySQLConn) GenerateMergeSQLWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (sql string, err error) {
	// Get the merge config from base
	mc, err := conn.BaseConn.GenerateMergeConfigWithStrategy(srcTable, tgtTable, pkFields, strategy)
	if err != nil {
		return "", g.Error(err, "could not generate merge config")
	}

	// Parse table names for MariaDB compatibility
	// see https://github.com/slingdata-io/sling-cli/issues/135
	srcT, err := ParseTableName(srcTable, conn.GetType())
	if err != nil {
		return "", g.Error(err, "could not parse srcTable")
	}

	tgtT, err := ParseTableName(tgtTable, conn.GetType())
	if err != nil {
		return "", g.Error(err, "could not parse tgtTable")
	}

	// Replace src. and tgt. aliases with actual table names for MariaDB compatibility
	mc.Map["src_tgt_pk_equal"] = strings.ReplaceAll(mc.Map["src_tgt_pk_equal"], "src.", srcT.NameQ()+".")
	mc.Map["src_tgt_pk_equal"] = strings.ReplaceAll(mc.Map["src_tgt_pk_equal"], "tgt.", tgtT.NameQ()+".")

	// Handle innodb_lock_wait_timeout if set
	var prefix string
	if timeout := conn.GetProp("innodb_lock_wait_timeout"); timeout != "" {
		prefix = g.F("SET innodb_lock_wait_timeout = %s;\n", timeout)
	}

	// Generate SQL using template substitution (same as BaseConn.GenerateMergeSQLWithStrategy)
	sql = g.R(
		mc.Template,
		"src_table", srcTable,
		"tgt_table", tgtTable,
		"src_tgt_pk_equal", mc.Map["src_tgt_pk_equal"],
		"src_upd_pk_equal", strings.ReplaceAll(mc.Map["src_tgt_pk_equal"], "tgt.", "upd."),
		"src_del_pk_equal", strings.ReplaceAll(mc.Map["src_tgt_pk_equal"], "tgt.", "del."),
		"pk_fields", mc.Map["pk_fields"],
		"src_pk_fields", mc.Map["src_pk_fields"],
		"tgt_pk_fields", mc.Map["tgt_pk_fields"],
		"set_fields", mc.Map["set_fields"],
		"set_fields_values", mc.Map["set_fields_values"],
		"insert_fields", mc.Map["insert_fields"],
		"src_insert_fields", mc.Map["src_insert_fields"],
		"src_fields", mc.Map["src_fields"],
		"tgt_fields", mc.Map["tgt_fields"],
		"placeholder_fields", mc.Map["placeholder_fields"],
	)

	return prefix + sql, nil
}

func processMySqlLikeInsertRow(columns iop.Columns, row []any) []any {
	for i := range row {
		if row[i] == nil {
			continue
		}

		col := columns[i]
		if col.Type == iop.BoolType &&
			(strings.Contains(col.DbType, "int") || strings.Contains(col.DbType, "bool")) {
			// MySQL/MariaDB store booleans as TINYINT, StarRocks uses BOOLEAN
			// Convert boolean/string values to integer 0/1
			if cast.ToBool(row[i]) {
				row[i] = 1
			} else {
				row[i] = 0
			}
		}
	}
	return row
}
