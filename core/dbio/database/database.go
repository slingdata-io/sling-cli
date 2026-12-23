package database

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/flarco/g/net"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"

	"github.com/slingdata-io/sling-cli/core/dbio/filesys"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/env"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/SAP/go-hdb/driver"
	_ "github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	_ "github.com/databricks/databricks-sql-go"
	_ "github.com/exasol/exasol-driver-go"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	_ "github.com/mattn/go-sqlite3"
	_ "github.com/microsoft/go-mssqldb"
	_ "github.com/microsoft/go-mssqldb/azuread"
	_ "github.com/microsoft/go-mssqldb/integratedauth/krb5"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	_ "github.com/snowflakedb/gosnowflake"

	_ "github.com/flarco/bigquery"
	// _ "github.com/solcates/go-sql-bigquery"
	"github.com/spf13/cast"
	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// InferDBStream may need to be `true`, since precision and scale is not guaranteed.
// If `false`, will use the database stream source schema
var InferDBStream = false

func init() {
	if val := os.Getenv("SLING_INFER_DB_STREAM"); val != "" {
		InferDBStream = cast.ToBool(val)
	}
}

// Connection is the Base interface for Connections
type Connection interface {
	Base() *BaseConn
	BaseURL() string
	Begin(options ...*sql.TxOptions) error
	BeginContext(ctx context.Context, options ...*sql.TxOptions) error
	BulkExportFlow(table Table) (*iop.Dataflow, error)
	BulkExportStream(table Table) (*iop.Datastream, error)
	BulkImportFlow(tableFName string, df *iop.Dataflow) (count uint64, err error)
	BulkImportStream(tableFName string, ds *iop.Datastream) (count uint64, err error)
	CastColumnForSelect(srcColumn iop.Column, tgtColumn iop.Column) string
	CastColumnsForSelect(srcColumns iop.Columns, tgtColumns iop.Columns) []string
	Close() error
	Commit() error
	CompareChecksums(tableName string, columns iop.Columns) (err error)
	Connect(timeOut ...int) error
	ConnString() string
	Context() *g.Context
	CreateTable(tableName string, cols iop.Columns, tableDDL string) (err error)
	CreateTemporaryTable(tableName string, cols iop.Columns) (err error)
	CurrentDatabase() (string, error)
	CurrentSchema() (string, error)
	Db() *sqlx.DB
	DbX() *DbX
	DropTable(...string) error
	DropView(...string) error
	Exec(sql string, args ...interface{}) (result sql.Result, err error)
	ExecContext(ctx context.Context, sql string, args ...interface{}) (result sql.Result, err error)
	ExecMulti(sqls ...string) (result sql.Result, err error)
	ExecMultiContext(ctx context.Context, sqls ...string) (result sql.Result, err error)
	GenerateDDL(table Table, data iop.Dataset, temporary bool) (string, error)
	GenerateInsertStatement(tableName string, cols iop.Columns, numRows int) string
	GenerateMergeSQL(srcTable string, tgtTable string, pkFields []string) (sql string, err error)
	GetAnalysis(string, map[string]interface{}) (string, error)
	GetColumns(tableFName string, fields ...string) (iop.Columns, error)
	GetColumnsFull(string) (iop.Dataset, error)
	GetColumnStats(tableName string, fields ...string) (columns iop.Columns, err error)
	GetCount(string) (int64, error)
	GetDatabases() (iop.Dataset, error)
	GetMaxValue(t Table, colName string) (value any, col iop.Column, err error)
	GetDDL(string) (string, error)
	GetGormConn(config *gorm.Config) (*gorm.DB, error)
	GetIndexes(string) (iop.Dataset, error)
	GetNativeType(col iop.Column) (nativeType string, err error)
	GetPrimaryKeys(string) (iop.Dataset, error)
	GetProp(...string) string
	GetSchemas() (iop.Dataset, error)
	GetSchemata(level SchemataLevel, schemaName string, tableNames ...string) (Schemata, error)
	GetSQLColumns(table Table) (columns iop.Columns, err error)
	GetTableColumns(table *Table, fields ...string) (columns iop.Columns, err error)
	GetTablesAndViews(string) (iop.Dataset, error)
	GetTables(string) (iop.Dataset, error)
	GetTemplateValue(path string) (value string)
	GetType() dbio.Type
	GetURL(newURL ...string) string
	GetViews(string) (iop.Dataset, error)
	Info() ConnInfo
	Init() error
	InsertBatchStream(tableFName string, ds *iop.Datastream) (count uint64, err error)
	InsertStream(tableFName string, ds *iop.Datastream) (count uint64, err error)
	Kill() error
	LoadTemplates() error
	MustExec(sql string, args ...interface{}) (result sql.Result)
	NewTransaction(ctx context.Context, options ...*sql.TxOptions) (Transaction, error)
	OptimizeTable(table *Table, columns iop.Columns, isTemp ...bool) (ok bool, err error)
	Prepare(query string) (stmt *sql.Stmt, err error)
	ProcessTemplate(level, text string, values map[string]interface{}) (sql string, err error)
	Props() map[string]string
	PropsArr() []string
	Query(sql string, options ...map[string]interface{}) (iop.Dataset, error)
	QueryContext(ctx context.Context, sql string, options ...map[string]interface{}) (iop.Dataset, error)
	Quote(field string) string
	RenameTable(table string, newTable string) (err error)
	Rollback() error
	RunAnalysis(string, map[string]interface{}) (iop.Dataset, error)
	Schemata() Schemata
	Self() Connection
	SetProp(string, string)
	StreamRecords(sql string) (<-chan map[string]interface{}, error)
	StreamRows(sql string, options ...map[string]interface{}) (*iop.Datastream, error)
	StreamRowsContext(ctx context.Context, sql string, options ...map[string]interface{}) (ds *iop.Datastream, err error)
	SubmitTemplate(level string, templateMap map[string]string, name string, values map[string]interface{}) (data iop.Dataset, err error)
	SwapTable(srcTable string, tgtTable string) (err error)
	TableExists(table Table) (exists bool, err error)
	Template() dbio.Template
	Tx() Transaction
	Unquote(string) string
	Merge(srcTable string, tgtTable string, pkFields []string) (rowAffCnt int64, err error)
	MergeWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (rowAffCnt int64, err error)
	GenerateMergeSQLWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (sql string, err error)
	GenerateMergeConfigWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (mc MergeConfig, err error)
	ValidateColumnNames(tgtCols iop.Columns, colNames []string) (newCols iop.Columns, err error)
	AddMissingColumns(table Table, newCols iop.Columns) (ok bool, err error)
	UseADBC() bool
	SetArrowLane(lane iop.ArrowLane, check LaneSchemaCheck)
	HasArrowLane() bool
}

type ConnInfo struct {
	Host      string
	Port      int
	Database  string
	User      string
	Password  string
	Schema    string
	Warehouse string
	Role      string
	URL       *net.URL
}

// BaseConn is a database connection
type BaseConn struct {
	Connection
	URL         string
	Type        dbio.Type // the type of database for sqlx: postgres, mysql, sqlite
	db          *sqlx.DB
	tx          Transaction
	Data        iop.Dataset
	defaultPort int
	instance    *Connection
	context     *g.Context
	template    dbio.Template
	schemata    Schemata
	properties  map[string]string
	sshClient   *iop.SSHClient
	Log         []string
	adbc        Connection
	tlsHost     string // original host, for TLS verification when a tunnel changes it to 127.0.0.1
}

// Pool is a pool of connections
type Pool struct {
	Dbs     map[string]*sqlx.DB
	DuckDbs map[string]*DuckDbConn
	Mux     sync.Mutex
}

var (
	// UseBulkExportFlowCSV to use BulkExportFlowCSV
	UseBulkExportFlowCSV = false

	ddlDefDecLength = 20

	ddlMinDecLength = 24
	ddlMaxDecScale  = 24

	ddlMaxDecLength = 38
	ddlMinDecScale  = 6

	tempCloudStorageFolder = "sling_temp"

	noDebugKey = env.NoDebugKey

	connPool = Pool{Dbs: map[string]*sqlx.DB{}, DuckDbs: map[string]*DuckDbConn{}}
	usePool  = os.Getenv("USE_POOL") == "TRUE"
)

func init() {
	if os.Getenv("SLING_TEMP_CLOUD_FOLDER") != "" || os.Getenv("FILEPATH_SLUG") != "" {
		tempCloudStorageFolder = os.Getenv("SLING_TEMP_CLOUD_FOLDER")
		if tempCloudStorageFolder == "" {
			tempCloudStorageFolder = os.Getenv("FILEPATH_SLUG") // legacy
		}
	}

}

// NewConn return the most proper connection for a given database
func NewConn(URL string, props ...string) (Connection, error) {
	return NewConnContext(context.Background(), URL, props...)
}

// NewConnContext return the most proper connection for a given database with context
// props are provided as `"Prop1=Value1", "Prop2=Value2", ...`
func NewConnContext(ctx context.Context, URL string, props ...string) (Connection, error) {
	var conn Connection

	// URL is actually just DB Name in this case
	// see TestEnvURL
	OrigURL := URL
	if newURL := os.Getenv(strings.TrimLeft(URL, "$")); newURL != "" {
		URL = newURL
	}

	if !strings.Contains(URL, ":") {
		err := g.Error("could not detect URL")
		return nil, g.Error(err, "invalid URL")
	}

	// Add / Extract Props from URL
	u, err := net.NewURL(URL)
	if err == nil {
		vars := env.Vars()
		for k, v := range u.Query() {
			props = append(props, g.F("%s=%s", k, v))
			if _, ok := vars[strings.ToUpper(k)]; ok {
				u.PopParam(k)
			}
		}
		URL = u.String() // update url

		// issue with some drivers not parsing special characters in go escaped format
		if u.Password() != "" {
			passwordEncOld := strings.Replace(u.U.User.String(), u.Username()+":", "", 1)
			// userinfo does not decode "+" as a space
			passwordEncNew := strings.ReplaceAll(url.QueryEscape(u.Password()), "+", "%20")
			URL = strings.Replace(URL, ":"+passwordEncOld+"@", ":"+passwordEncNew+"@", 1)
		}
	} else {
		return nil, g.Error(err, "could not parse URL")
	}

	concurrency := 10
	if strings.HasPrefix(URL, "postgres") {
		if strings.Contains(URL, "redshift.amazonaws.com") || strings.Contains(URL, "redshift-serverless.amazonaws.com") {
			conn = &RedshiftConn{URL: URL}
		} else {
			conn = &PostgresConn{URL: URL}
		}
	} else if strings.HasPrefix(URL, "redshift") {
		conn = &RedshiftConn{URL: URL}
	} else if strings.HasPrefix(URL, "athena") {
		conn = &AthenaConn{URL: URL}
	} else if strings.HasPrefix(URL, "trino") {
		conn = &TrinoConn{URL: URL}
	} else if strings.HasPrefix(URL, "fabric:") {
		conn = &MsFabricConn{URL: URL}
	} else if strings.HasPrefix(URL, "sqlserver:") {
		conn = &MsSQLServerConn{URL: URL}
	} else if strings.HasPrefix(URL, "starrocks:") {
		conn = &StarRocksConn{URL: URL}
	} else if strings.HasPrefix(URL, "mysql:") {
		conn = &MySQLConn{URL: URL}
	} else if strings.HasPrefix(URL, "mongo") {
		conn = &MongoDBConn{URL: URL}
	} else if strings.HasPrefix(URL, "elasticsearch") {
		conn = &ElasticsearchConn{URL: URL}
	} else if strings.HasPrefix(URL, "opensearch") {
		conn = &OpenSearchConn{URL: URL}
	} else if strings.HasPrefix(URL, "prometheus") {
		conn = &PrometheusConn{URL: URL}
	} else if strings.HasPrefix(URL, "mariadb:") {
		conn = &MySQLConn{URL: URL}
	} else if strings.HasPrefix(URL, "oracle:") {
		conn = &OracleConn{URL: URL}
		// concurrency = 2
	} else if strings.HasPrefix(URL, "bigquery:") {
		conn = &BigQueryConn{URL: URL}
	} else if strings.HasPrefix(URL, "bigtable:") {
		conn = &BigTableConn{URL: URL}
	} else if strings.HasPrefix(URL, "clickhouse:") {
		conn = &ClickhouseConn{URL: URL}
	} else if strings.HasPrefix(URL, "exasol:") {
		conn = &ExasolConn{URL: URL}
	} else if strings.HasPrefix(URL, "hdb:") || strings.HasPrefix(URL, "hana:") {
		conn = &HanaConn{URL: URL}
	} else if strings.HasPrefix(URL, "proton:") {
		conn = &ProtonConn{URL: URL}
	} else if strings.HasPrefix(URL, "snowflake") {
		conn = &SnowflakeConn{URL: URL}
	} else if strings.HasPrefix(URL, "databricks") {
		conn = &DatabricksConn{URL: URL}
	} else if strings.HasPrefix(URL, "d1") {
		conn = &D1Conn{URL: URL}
	} else if strings.HasPrefix(URL, "sqlite:") {
		conn = &SQLiteConn{URL: URL}
	} else if strings.HasPrefix(URL, "dbase:") || strings.HasPrefix(URL, "dbf:") {
		conn = &DbaseConn{URL: URL}
	} else if strings.HasPrefix(URL, "duckdb:") || strings.HasPrefix(URL, "motherduck:") {
		conn = &DuckDbConn{URL: URL}
	} else if strings.HasPrefix(URL, "ducklake:") {
		conn = &DuckLakeConn{DuckDbConn: DuckDbConn{URL: URL}}
	} else if strings.HasPrefix(URL, "iceberg:") {
		conn = &IcebergConn{URL: URL}
	} else if strings.HasPrefix(URL, "lancedb:") {
		conn = &LanceDBConn{DuckDbConn: DuckDbConn{URL: URL}}
	} else if strings.HasPrefix(URL, "azuretable:") {
		conn = &AzureTableConn{URL: URL}
	} else if strings.HasPrefix(URL, "adbc:") || strings.HasPrefix(URL, "flightsql:") {
		conn = &ArrowDBConn{URL: URL}
	} else if strings.HasPrefix(URL, "odbc:") {
		conn = &ODBCConn{URL: URL}
	} else if strings.HasPrefix(URL, "scylladb:") {
		conn = &ScyllaDBConn{URL: URL}
	} else if strings.HasPrefix(URL, "dynamodb:") {
		conn = &DynamoDBConn{URL: URL}
	} else if strings.HasPrefix(URL, "firebolt:") {
		conn = &FireboltConn{URL: URL}
	} else {
		conn = &BaseConn{URL: URL}
	}

	conn.Base().setContext(ctx, concurrency)

	// Add / Extract provided Props
	for _, propStr := range props {
		arr := strings.Split(propStr, "=")
		if len(arr) == 1 && arr[0] != "" {
			conn.SetProp(arr[0], "")
		} else if len(arr) == 2 {
			conn.SetProp(arr[0], arr[1])
		} else if len(arr) > 2 {
			val := strings.Join(arr[1:], "=")
			conn.SetProp(arr[0], val)
		}
	}

	// Init
	conn.SetProp("orig_url", OrigURL)
	conn.SetProp("orig_prop_keys", g.Marshal(lo.Keys(conn.Base().properties))) // used when caching conn

	if val := conn.GetProp("concurrency"); val != "" {
		concurrency = cast.ToInt(val)
		conn.Base().setContext(ctx, concurrency)
	}

	err = conn.Init()

	// set sling_conn_id
	prefix := g.F("conn-%s-%s-", conn.GetType(), conn.GetProp("name"))
	conn.SetProp("sling_conn_id", g.RandSuffix(prefix, 3))

	return conn, err
}

func getDriverName(conn Connection) (driverName string) {
	dbType := conn.GetType()
	switch dbType {
	case dbio.TypeDbPostgres, dbio.TypeDbRedshift:
		driverName = "postgres"
	case dbio.TypeDbMySQL, dbio.TypeDbMariaDB, dbio.TypeDbStarRocks:
		driverName = "mysql"
	case dbio.TypeDbOracle:
		driverName = "oracle"
	case dbio.TypeDbBigQuery:
		driverName = "bigquery"
	case dbio.TypeDbSnowflake:
		driverName = "snowflake"
	case dbio.TypeDbDatabricks:
		driverName = "databricks"
	case dbio.TypeDbSQLite:
		driverName = "sqlite3"
	case dbio.TypeDbDuckDb, dbio.TypeDbMotherDuck, dbio.TypeDbDuckLake, dbio.TypeDbLanceDB:
		driverName = "duckdb"
	case dbio.TypeDbSQLServer:
		driverName = "sqlserver"
	case dbio.TypeDbAzure, dbio.TypeDbFabric, dbio.TypeDbAzureDWH:
		driverName = "azuresql"
	case dbio.TypeDbTrino:
		driverName = "trino"
	case dbio.TypeDbProton:
		driverName = "proton"
	case dbio.TypeDbExasol:
		driverName = "exasol"
	case dbio.TypeDbHana:
		driverName = "hdb"
	case dbio.TypeDbArrowDBC:
		driverName = "flightsql"
	case dbio.TypeDbODBC:
		driverName = "odbc"
	default:
		driverName = dbType.String()
	}

	// for custom specified driver
	if driver := conn.GetProp("driver"); driver != "" {
		return driver
	}

	return
}

func getDialector(conn Connection) (driverDialector gorm.Dialector) {
	switch conn.GetType() {
	case dbio.TypeDbPostgres, dbio.TypeDbRedshift:
		driverDialector = postgres.Open(conn.Self().BaseURL())
	case dbio.TypeDbSQLite:
		driverDialector = sqlite.Open(conn.Self().GetURL())
	default:
		g.LogError(g.Error("No Gorm Dialector found for %s", conn.GetType()))
	}
	return
}

// BaseURL returns the base Conn
func (conn *BaseConn) Base() *BaseConn {
	return conn
}

// BaseURL returns the base URL with default port
func (conn *BaseConn) BaseURL() string {
	return conn.URL
}

// ConnString returns the connection string needed for connection
func (conn *BaseConn) ConnString() string {
	if val := conn.GetProp("CONN_STR"); val != "" {
		return val
	}
	return conn.URL
}

// GetURL returns the processed URL
func (conn *BaseConn) GetURL(newURL ...string) string {
	if len(newURL) > 0 {
		return newURL[0]
	}
	return conn.URL
}

// Init initiates the connection object & add default port if missing
func (conn *BaseConn) Init() (err error) {
	if conn.instance == nil {
		instance := Connection(conn)
		conn.instance = &instance
	}

	// sets all the available env vars as default if not already set
	for k, v := range env.Vars() {
		if conn.GetProp(k) == "" {
			conn.SetProp(k, v)
		}
	}

	if conn.defaultPort != 0 {
		connU, err := url.Parse(conn.URL)
		if err != nil {
			return g.Error(err, "could not parse connection URL")
		}
		connHost := connU.Hostname()
		connPort := cast.ToInt(connU.Port())
		if connPort == 0 {
			conn.URL = strings.ReplaceAll(
				conn.URL, g.F("@%s", connHost),
				g.F("@%s:%d", connHost, conn.defaultPort),
			)
		}
	}

	if string(conn.GetType()) == "" {
		return g.Error("Could not determine database type.")
	}

	err = conn.LoadTemplates()
	if err != nil {
		return err
	}

	conn.schemata = Schemata{
		Databases: map[string]Database{},
	}

	if conn.UseADBC() && !strings.HasPrefix(conn.URL, "adbc:") {
		conn.adbc, err = NewAdbcConn(conn)
		if err != nil {
			return g.Error(err, "could not init ADBC connection")
		}
	}

	return nil
}

func (conn *BaseConn) setContext(ctx context.Context, concurrency int) {
	c := g.NewContext(ctx, concurrency)
	if conn.context != nil {
		c.Map = conn.context.Map
	}
	conn.context = c
}

// Self returns the respective connection Instance
// This is useful to refer back to a subclass method
// from the superclass level. (Aka overloading)
func (conn *BaseConn) Self() Connection {
	return *conn.instance
}

// Db returns the sqlx db object
func (conn *BaseConn) Db() *sqlx.DB {
	return conn.db
}

// DbX returns the DbX object
func (conn *BaseConn) DbX() *DbX {
	return &DbX{db: conn.db}
}

// Tx returns the current sqlx tx object
func (conn *BaseConn) Tx() Transaction {
	return conn.tx
}

// GetType returns the type db object
func (conn *BaseConn) GetType() dbio.Type {
	return conn.Type
}

// Context returns the db context
func (conn *BaseConn) Context() *g.Context {
	return conn.context
}

// Schemata returns the Schemata object
func (conn *BaseConn) Schemata() Schemata {
	return conn.schemata
}

// Template returns the Template object
func (conn *BaseConn) Template() dbio.Template {
	return conn.template
}

// UseADBC returns if connection should use ADBC
func (conn *BaseConn) UseADBC() bool {
	return cast.ToBool(conn.GetProp("use_adbc"))
}

// SetArrowLane sets the arrow lane engine on the ADBC sub-connection. It is a
// no-op for a connection that has no ADBC sub-connection, which keeps the row
// path in place. The eligibility gate calls it before the read.
func (conn *BaseConn) SetArrowLane(lane iop.ArrowLane, check LaneSchemaCheck) {
	if adbcConn, ok := conn.Self().(*ArrowDBConn); ok {
		adbcConn.SetArrowLane(lane, check)
		return
	}
	if conn.adbc == nil {
		return
	}
	if adbcConn, ok := conn.adbc.(*ArrowDBConn); ok {
		adbcConn.SetArrowLane(lane, check)
	}
}

// HasArrowLane reports whether the connection carries an arrow lane engine.
func (conn *BaseConn) HasArrowLane() bool {
	if adbcConn, ok := conn.Self().(*ArrowDBConn); ok {
		return adbcConn.laneRead.lane != nil
	}
	if adbcConn, ok := conn.adbc.(*ArrowDBConn); ok {
		return adbcConn.laneRead.lane != nil
	}
	return false
}

// GetProp returns the value of a property
func (conn *BaseConn) GetProp(key ...string) string {
	conn.context.Mux.Lock()
	defer conn.context.Mux.Unlock()
	for _, k := range key {
		if val, ok := conn.properties[strings.ToLower(k)]; ok {
			return val
		}
	}
	return ""
}

// SetProp sets the value of a property
func (conn *BaseConn) SetProp(key string, val string) {
	conn.context.Mux.Lock()
	if conn.properties == nil {
		conn.properties = map[string]string{}
	}
	conn.properties[strings.ToLower(key)] = val
	conn.context.Mux.Unlock()
}

// PropArr returns an array of properties
func (conn *BaseConn) PropArr() []string {
	return conn.PropArrExclude() // don't exclude any key
}

func (conn *BaseConn) PropArrExclude(exclude ...string) []string {
	props := []string{}
	conn.context.Mux.Lock()
	for k, v := range conn.properties {
		if g.In(k, exclude...) {
			continue
		}
		props = append(props, g.F("%s=%s", k, v))
	}
	conn.context.Mux.Unlock()
	return props
}

// ReplaceProps used when reusing a connection
// since the provided props can change, this is used
// to delete old original props and set new ones
func (conn *BaseConn) ReplaceProps(newProps map[string]string) {
	oldPropKeys := []string{}

	g.Unmarshal(conn.GetProp("orig_prop_keys"), oldPropKeys)

	conn.context.Mux.Lock()
	for _, k := range oldPropKeys {
		delete(conn.properties, k)
	}

	// set new props
	for k, v := range newProps {
		conn.properties[k] = v
	}

	conn.context.Mux.Unlock()
}

// Props returns a map properties
func (conn *BaseConn) Props() map[string]string {
	m := map[string]string{}
	conn.context.Mux.Lock()
	for k, v := range conn.properties {
		m[k] = v
	}
	conn.context.Mux.Unlock()
	return m
}

// Kill kill the database connection
func (conn *BaseConn) Kill() error {
	conn.context.Cancel()
	conn.SetProp("connected", "false")
	return nil
}

// Connect connects to the database
func (conn *BaseConn) Connect(timeOut ...int) (err error) {
	var tryNum int

	to := 15
	if len(timeOut) > 0 && timeOut[0] != 0 {
		to = timeOut[0]
	}

	usePool = os.Getenv("USE_POOL") == "TRUE"
	// g.Trace("conn.Type: %s", conn.GetType())
	// g.Trace("conn.URL: " + conn.Self().GetURL())
	if conn.Type == "" {
		return g.Error("Invalid URL? conn.Type needs to be specified")
	}

	connURL := conn.Self().ConnString()
	conn.tlsHost = ""

	// start SSH Tunnel with SSH_TUNNEL prop
	if sshURL := conn.GetProp("SSH_TUNNEL"); sshURL != "" {

		connU, err := url.Parse(connURL)
		if err != nil {
			return g.Error(err, "could not parse connection URL for SSH forwarding")
		}

		connHost := connU.Hostname()
		connPort := cast.ToInt(connU.Port())
		if connPort == 0 {
			connPort = conn.defaultPort
			connURL = strings.ReplaceAll(
				connURL, g.F("@%s", connHost),
				g.F("@%s:%d", connHost, connPort),
			)
		}

		sshOptions := iop.NewSSHOptions(func(key string) string { return conn.GetProp(key) })
		localPort, err := iop.OpenTunnelSSH(connHost, connPort, sshURL, conn.GetProp("SSH_PRIVATE_KEY"), conn.GetProp("SSH_PASSPHRASE"), sshOptions)
		if err != nil {
			return g.Error(err, "could not connect to ssh tunnel server")
		}

		connURL = strings.ReplaceAll(
			connURL, g.F("@%s:%d", connHost, connPort),
			g.F("@127.0.0.1:%d", localPort),
		)
		conn.tlsHost = connHost
		g.Trace("new connection URL: " + conn.Self().GetURL(connURL))
		conn.SetProp("ssh_url", connURL) // set ssh url for 3rd party bulk loading
	}

	// start SOCKS5 proxy tunnel with SLING_PROXY env var
	proxyURL := conn.GetProp("PROXY_URL")
	if proxyURL == "" {
		proxyURL = os.Getenv("SLING_PROXY")
	}
	if proxyURL != "" {
		connU, err := url.Parse(connURL)
		if err != nil {
			return g.Error(err, "could not parse connection URL for proxy forwarding")
		}

		connHost := connU.Hostname()
		if connHost != "" {
			connPort := cast.ToInt(connU.Port())
			if connPort == 0 {
				connPort = conn.defaultPort
				connURL = strings.ReplaceAll(
					connURL, g.F("@%s", connHost),
					g.F("@%s:%d", connHost, connPort),
				)
			}

			localPort, err := iop.OpenTunnelProxy(proxyURL, connHost, connPort)
			if err != nil {
				return g.Error(err, "could not establish SOCKS5 proxy tunnel")
			}

			connURL = strings.ReplaceAll(
				connURL, g.F("@%s:%d", connHost, connPort),
				g.F("@127.0.0.1:%d", localPort),
			)
			if conn.tlsHost == "" {
				conn.tlsHost = connHost
			}
			g.Trace("new connection URL via proxy: " + conn.Self().GetURL(connURL))
		}
	}

	if conn.db == nil {
		connURL = conn.Self().GetURL(connURL)
		connPool.Mux.Lock()
		db, poolOk := connPool.Dbs[connURL]
		connPool.Mux.Unlock()

		driver := getDriverName(conn)
		g.Trace("driver=%s conn_url=%s", driver, connURL)

		// lib/pq panics if these well-defined env vars are set, even when empty.
		// See parseEnviron in github.com/lib/pq/conn.go.
		if driver == "postgres" {
			for _, key := range []string{"PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGREALM", "PGREQUIRESSL", "PGSSLCRL", "PGREQUIREPEER", "PGKRBSRVNAME", "PGGSSLIB", "PGSYSCONFDIR", "PGLOCALEDIR"} {
				if _, ok := os.LookupEnv(key); ok {
					g.Warn("ignoring env var %s (not supported by the postgres driver)", key)
					os.Unsetenv(key)
				}
			}
		}

		if !usePool || !poolOk {
			if conn.Type == dbio.TypeDbPostgres {
				db, err = openPgx(connURL, conn.tlsHost)
			} else if conn.Type == dbio.TypeDbClickhouse && conn.tlsHost != "" {
				db, err = openClickhouseTunnel(connURL, conn.tlsHost)
			} else {
				db, err = sqlx.Open(driver, connURL)
			}
			if err != nil {
				return g.Error(err, "Could not connect to DB: %s", driver)
			}
		} else {
			conn.SetProp("POOL_USED", cast.ToString(poolOk))
		}

		conn.db = db

	retry:
		tryNum++

		// 15 sec timeout
		pingCtx, cancel := context.WithTimeout(conn.Context().Ctx, time.Duration(to)*time.Second)
		_ = cancel // lint complaint

		if conn.Type != dbio.TypeDbBigQuery {
			err = conn.db.PingContext(pingCtx)
			if err != nil {
				msg := ""
				switch conn.Type {
				case dbio.TypeDbPostgres, dbio.TypeDbRedshift:
					if val := conn.GetProp("sslmode"); !strings.EqualFold(val, "require") {
						msg = " (try adding `sslmode=require` or `sslmode=disable`)"
					}
				case dbio.TypeDbSnowflake:
					if strings.Contains(err.Error(), "000605") {
						// retry, snowflake server-side error
						// https://github.com/snowflakedb/gosnowflake/blob/master/restful.go#L30
						time.Sleep(5 * time.Second)
						g.Warn("Snowflake server-side error when trying to connect: %s\nRetrying connection.", err.Error())
						if tryNum < 5 {
							goto retry
						}
					}
				}
				return g.Error(err, "could not connect to database"+env.Clean(conn.Props(), msg))
			}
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

	// connect ADBC
	if conn.UseADBC() && conn.adbc != nil {
		if err = conn.adbc.Connect(); err != nil {
			return g.Error(err, "could not connect via ADBC")
		}
	}

	conn.postConnect()

	return nil
}

func reconnectIfClosed(conn Connection) (err error) {
	// g.Warn("connected => %s", conn.GetProp("connected"))
	if conn.GetProp("connected") != "true" {
		if !cast.ToBool(conn.GetProp("silent")) && conn.GetProp("connected") == "false" {
			g.Debug("connection was closed, reconnecting")
		}
		err = conn.Self().Connect()
		if err != nil {
			err = g.Error(err, "Could not connect")
			return
		}
	}
	return
}

func (conn *BaseConn) setDb(db *sqlx.DB) {
	conn.db = db
}

func (conn *BaseConn) setTx(tx Transaction) {
	conn.tx = tx
}

func (conn *BaseConn) postConnect() {

	conn.SetProp("connected", "true")
	// RFC3339 so it parses back; time.String() adds a monotonic suffix
	conn.SetProp("connect_time", time.Now().Format(time.RFC3339Nano))

}

// Close closes the connection
func (conn *BaseConn) Close() error {
	var err error
	if conn.db != nil {
		err = conn.db.Close()
		conn.db = nil
		if err == nil && !cast.ToBool(conn.GetProp("silent")) {
			g.Debug(`closed "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
		}
	}
	if conn.sshClient != nil {
		conn.sshClient.Close()
		conn.sshClient = nil
	}
	if conn.UseADBC() && conn.adbc != nil {
		conn.adbc.Close()
	}
	conn.SetProp("connected", "false")
	return err
}

// LogSQL logs a query for debugging
func (conn *BaseConn) LogSQL(query string, args ...any) {
	query = strings.TrimSpace(query)
	query = strings.TrimSuffix(query, ";")

	// keep only the last queries: a long-lived conn (CDC state, lease) logs each cycle
	conn.Log = append(conn.Log, query)
	if len(conn.Log) > 100 {
		conn.Log = conn.Log[len(conn.Log)-100:]
	}

	env.LogSQL(conn.Props(), query, args...)
}

// GetGormConn returns the gorm db connection
func (conn *BaseConn) GetGormConn(config *gorm.Config) (*gorm.DB, error) {
	return gorm.Open(getDialector(conn), config)
}

// GetTemplateValue returns the value of the path
func (conn *BaseConn) GetTemplateValue(path string) (value string) {
	return conn.Self().GetType().GetTemplateValue(path)
}

// LoadTemplates loads the appropriate yaml template
func (conn *BaseConn) LoadTemplates() (err error) {
	conn.template, err = conn.Self().GetType().Template()
	return
}

// StreamRecords the records of a sql query, returns `result`, `error`
func (conn *BaseConn) StreamRecords(sql string) (<-chan map[string]interface{}, error) {

	ds, err := conn.Self().StreamRows(sql)
	if err != nil {
		err = g.Error(err, "error in StreamRowsContext")
	}
	return ds.Records(), err
}

// BulkExportStream streams the rows in bulk
func (conn *BaseConn) BulkExportStream(table Table) (ds *iop.Datastream, err error) {
	// letting the native driver handle export, which is fast enough generally
	// some ADBC drivers do not handle time zones like sling does.
	// for example, SQL server datetimeoffset is exported as timestamp (looses time zone)
	// Also, arrow would need to be serialized, just as via driver, so we loose advantage
	//
	// The arrow lane is the exception: when the eligibility gate marked this
	// connection as a candidate, the records go straight to the target and no
	// row is built. The fidelity reason above still holds for the row path,
	// so a stage 2 decline reads with the native driver.
	if adbcConn, ok := conn.arrowLaneReader(); ok {
		ds, err = adbcConn.laneExportStream(table.Select(), table.Columns)
		if !errors.Is(err, ErrArrowLaneDeclined) {
			return ds, err
		}
	}

	g.Trace("BulkExportStream not implemented for %s", conn.GetType())
	ds, err = conn.Self().StreamRows(table.Select(), g.M("columns", table.Columns))
	if err != nil {
		return ds, err
	}
	table.RestoreGeometryTypes(ds)
	return ds, nil
}

// BulkImportStream import the stream rows in bulk
func (conn *BaseConn) BulkImportStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	if conn.UseADBC() {
		// the ADBC session is separate: an open tx here can hold DDL locks it waits on (#816)
		if err = conn.Commit(); err != nil {
			return 0, g.Error(err, "could not commit before ADBC bulk import")
		}
		conn.adbc.SetProp("insert_concurrency", conn.GetProp("insert_concurrency"))
		return conn.adbc.BulkImportStream(tableFName, ds)
	}
	g.Trace("BulkImportStream not implemented for %s", conn.GetType())
	return conn.Self().InsertBatchStream(tableFName, ds)
}

// StreamRows the rows of a sql query, returns `result`, `error`
func (conn *BaseConn) StreamRows(sql string, options ...map[string]interface{}) (ds *iop.Datastream, err error) {
	return conn.Self().StreamRowsContext(conn.Context().Ctx, sql, options...)
}

// StreamRowsContext streams the rows of a sql query with context, returns `result`, `error`.
// With the option `read_all`, it reads the rows after the limit and the other result
// sets too. A close before that point can cancel the rest of a batch.
func (conn *BaseConn) StreamRowsContext(ctx context.Context, query string, options ...map[string]interface{}) (ds *iop.Datastream, err error) {
	err = reconnectIfClosed(conn)
	if err != nil {
		err = g.Error(err, "Could not reconnect")
		return
	}

	opts := getQueryOptions(options)

	Limit := uint64(0) // infinite
	if val := cast.ToUint64(opts["limit"]); val > 0 {
		Limit = val
	}

	readAll := cast.ToBool(opts["read_all"])

	fetchedColumns := iop.Columns{}
	if val, ok := opts["columns"].(iop.Columns); ok {
		fetchedColumns = val
	}

	start := time.Now()
	if strings.TrimSpace(query) == "" {
		return ds, g.Error("Empty Query")
	}

	queryContext := g.NewContext(ctx)

	conn.LogSQL(query)
	var result *sqlx.Rows
	if conn.tx != nil {
		result, err = conn.tx.QueryContext(queryContext.Ctx, query)
	} else if conn.db == nil {
		queryContext.Cancel()
		return ds, g.Error("no connection instance")
	} else {
		result, err = conn.handle(ctx).QueryxContext(queryContext.Ctx, query)
	}

	if err != nil && err.Error() == "EOF" {
		// for clickhouse
		err = nil
	} else if err != nil {
		queryContext.Cancel()
		if strings.Contains(query, noDebugKey) && !g.IsDebugLow() {
			return ds, g.Error(err, "SQL Error")
		}
		return ds, g.Error(err, "SQL Error for:\n"+query)
	}

	var colTypes []ColumnType
	if result != nil {
		dbColTypes, err := getColumnTypes(result)
		if err != nil {
			queryContext.Cancel()
			return ds, g.Error(err, "could not get column types")
		}

		colTypes = lo.Map(dbColTypes, func(ct *sql.ColumnType, i int) ColumnType {
			nullable, _ := ct.Nullable()
			length, _ := ct.Length()
			precision, scale, _ := ct.DecimalSize()

			if length == math.MaxInt64 {
				length = math.MaxInt32
			}

			dataType := ct.DatabaseTypeName()

			if conn.Type == dbio.TypeDbSnowflake {
				if dataType == "FIXED" && scale == 0 {
					dataType = "BIGINT"
				}
			}

			// pgx gives the oid of a type that it does not know (enum, extension)
			if conn.Type == dbio.TypeDbPostgres && dataType != "" && strings.Trim(dataType, "0123456789") == "" {
				dataType = ""
			}

			colType := ColumnType{
				Name:             ct.Name(),
				DatabaseTypeName: dataType,
				FetchedColumn:    fetchedColumns.GetColumn(ct.Name()),
				Length:           cast.ToInt(length),
				Precision:        cast.ToInt(precision),
				Scale:            cast.ToInt(scale),
				Nullable:         nullable,
				CT:               ct,
			}

			// if !strings.Contains(query, noDebugKey) {
			// 	g.Warn("%#v", colType)
			// }

			return colType
		})
	}

	// assign separaetly to avoid conn.Data.Columns sync issues
	columns := SQLColumns(colTypes, conn) // type mapping logic !

	conn.Data.Result = result
	conn.Data.SQL = query
	conn.Data.Duration = time.Since(start).Seconds()
	conn.Data.Rows = [][]interface{}{}
	conn.Data.Columns = columns
	conn.Data.NoDebug = !strings.Contains(query, noDebugKey)

	g.Trace("query responded in %f secs", conn.Data.Duration)

	var timetzCols []int
	if conn.Type == dbio.TypeDbPostgres {
		for i, ct := range colTypes {
			if ct.DatabaseTypeName == "TIMETZ" {
				timetzCols = append(timetzCols, i)
			}
		}
	}

	nextFunc := func(it *iop.Iterator) bool {
		atLimit := Limit > 0 && it.Counter >= Limit
		if result == nil {
			return false
		} else if iterErr := result.Err(); iterErr != nil {
			// if any error occurs during iteration
			it.Context.CaptureErr(g.Error(iterErr, "error during row iteration"))
			result.Close()
			return false
		} else if atLimit && !readAll {
			result.Next()
			result.Close()
			return false
		}

		next := !atLimit && result.Next()
		if next {
			var scanErr error
			// add row
			if conn.Type == dbio.TypeDbHana {
				it.Row, scanErr = scanHanaRow(result, colTypes)
			} else {
				it.Row, scanErr = result.SliceScan()
				for _, i := range timetzCols {
					if val, ok := it.Row[i].(string); ok {
						it.Row[i] = formatTimetz(val)
					}
				}
			}
			if scanErr != nil {
				it.Context.CaptureErr(g.Error(scanErr, "failed to scan"))
			} else {
				return true
			}
		}

		for more := readAll; more; more = result.NextResultSet() {
			for result.Next() {
			}
		}

		// Check for context cancellation when Next() returns false
		if ctxErr := queryContext.Ctx.Err(); ctxErr != nil {
			it.Context.CaptureErr(g.Error(ctxErr, "query context canceled"))
		} else if iterErr := result.Err(); iterErr != nil {
			// Double check result.Err() in case error occurred between previous check
			it.Context.CaptureErr(g.Error(iterErr, "error after row iteration"))
		}

		result.Close()
		return false
	}

	ds = iop.NewDatastreamIt(queryContext.Ctx, columns, nextFunc)
	ds.NoDebug = strings.Contains(query, noDebugKey)
	ds.Inferred = !InferDBStream && ds.Columns.Sourced()
	if !ds.NoDebug {
		// don't set metadata for internal queries
		ds.SetMetadata(conn.GetProp("METADATA"))
		conn.setTransforms(ds.Columns)
		ds.SetConfig(conn.Props())
	}

	err = ds.Start()
	if err != nil {
		queryContext.Cancel()
		return ds, g.Error(err, "could start datastream")
	}
	return
}

func (conn *BaseConn) setTransforms(columns iop.Columns) {
	// parse existing in the same staged form it was written as
	var existing []map[string]string
	if transforms := conn.GetProp("transforms"); transforms != "" {
		var payload any
		if err := g.Unmarshal(transforms, &payload); err != nil {
			g.Warn("could not unmarshal column transforms for database stream: %s", err.Error())
			return // keep what the user set, do not drop it
		}

		parsed, err := iop.ParseStageTransforms(payload)
		if err != nil {
			g.Warn("could not parse column transforms for database stream: %s", err.Error())
			return // keep what the user set, do not drop it
		}
		existing = parsed
	}

	// columns already handled by an existing transform
	decoded := map[string]bool{}
	for _, stage := range existing {
		for key, expr := range stage {
			expr = strings.TrimSpace(expr)
			for _, name := range []string{"parse_uuid", "parse_ms_uuid", "binary_to_hex", "binary_to_decimal"} {
				if strings.HasPrefix(expr, name+"(") {
					decoded[strings.ToLower(key)] = true
				}
			}
		}
	}

	// add new
	auto := map[string]string{}
	for _, col := range columns {
		key := strings.ToLower(col.Name)
		if decoded[key] {
			continue
		}
		switch conn.Type {
		case dbio.TypeDbAzure, dbio.TypeDbSQLServer, dbio.TypeDbAzureDWH, dbio.TypeDbFabric:
			if strings.ToLower(col.DbType) == "uniqueidentifier" {
				g.Debug(`setting transform "parse_ms_uuid" for column "%s"`, col.Name)
				auto[key] = "parse_ms_uuid(value)"
			}
		case dbio.TypeDbMySQL, dbio.TypeDbMariaDB, dbio.TypeDbStarRocks:
			if strings.ToLower(col.DbType) == "bit" {
				g.Debug(`setting transform "parse_bit" for column "%s"`, col.Name)
				auto[key] = "parse_bit(value)"
			}
		}
	}

	if len(auto) == 0 {
		return // nothing to add, leave the prop untouched
	}

	// the automatic decode runs first, so user transforms see the decoded value
	conn.SetProp("transforms", g.Marshal(append([]map[string]string{auto}, existing...)))
}

// NewTransaction creates a new transaction
func (conn *BaseConn) NewTransaction(ctx context.Context, options ...*sql.TxOptions) (Transaction, error) {
	context := g.NewContext(ctx)

	if len(options) == 0 {
		options = []*sql.TxOptions{&sql.TxOptions{}}
	}

	if conn.Db() == nil {
		return &BlankTransaction{}, nil
	}

	tx, err := conn.Db().BeginTxx(context.Ctx, options[0])
	if err != nil {
		return nil, g.Error(err, "could not begin Tx")
	}

	// a cloned connection object
	// this will enable to use transaction across all sub functions
	// URL := conn.GetProp("orig_url")
	// c, err := NewConnContext(context.Ctx, URL, conn.PropArr()...)
	// if err != nil {
	// 	return nil, g.Error(err, "could not clone conn object")
	// }

	// Tx := &BaseTransaction{Tx: tx, Conn: c, context: &context}
	// conn.tx = Tx

	// err = c.Connect()
	// if err != nil {
	// 	return nil, g.Error(err, "could not connect cloned conn object")
	// }

	Tx := &BaseTransaction{Tx: tx, Conn: conn.Self(), context: context}
	conn.tx = Tx

	return Tx, nil
}

// Begin starts a connection wide transaction
func (conn *BaseConn) Begin(options ...*sql.TxOptions) (err error) {
	return conn.BeginContext(conn.Context().Ctx, options...)
}

// BeginContext starts a connection wide transaction
func (conn *BaseConn) BeginContext(ctx context.Context, options ...*sql.TxOptions) (err error) {
	if conn.Db() == nil {
		return
	}

	g.Trace("begin")
	tx, err := conn.Self().NewTransaction(ctx, options...)
	if err != nil {
		return g.Error(err, "could not create transaction")
	}
	if tx != nil {
		conn.tx = tx
	}
	return
}

// Commit commits a connection wide transaction
func (conn *BaseConn) Commit() (err error) {
	if conn.tx == nil {
		return
	}

	tx := conn.tx
	select {
	case <-conn.tx.Context().Ctx.Done():
		err = conn.tx.Context().Err()
		conn.Rollback()
		return
	default:
		conn.tx = nil
		err = tx.Commit()
		// conn.tx.Connection().Close()
		if err != nil {
			return g.Error(err, "Could not commit")
		}
	}

	return nil
}

// Rollback rolls back a connection wide transaction
func (conn *BaseConn) Rollback() (err error) {
	if tx := conn.tx; tx != nil {
		conn.tx = nil
		err = tx.Rollback()
		// conn.tx.Connection().Close()
	}
	if err != nil {
		return g.Error(err, "Could not rollback")
	}
	return nil
}

// Prepare prepares the statement
func (conn *BaseConn) Prepare(query string) (stmt *sql.Stmt, err error) {
	if conn.tx != nil {
		stmt, err = conn.tx.Prepare(query)
	} else if conn.db != nil {
		stmt, err = conn.db.PrepareContext(conn.Context().Ctx, query)
	} else {
		err = g.Error("no connection instance")
	}
	if err != nil {
		err = g.Error(err, "could not prepare statement")
	}
	return
}

// Exec runs a sql query, returns `error`
func (conn *BaseConn) Exec(sql string, args ...interface{}) (result sql.Result, err error) {
	err = reconnectIfClosed(conn)
	if err != nil {
		err = g.Error(err, "Could not reconnect")
		return
	}

	result, err = conn.Self().ExecContext(conn.Context().Ctx, sql, args...)
	if err != nil {
		err = g.Error(err, "Could not execute SQL")
	}
	return
}

// ExecMulti runs mutiple sql queries, returns `error`
func (conn *BaseConn) ExecMulti(sqls ...string) (result sql.Result, err error) {
	err = reconnectIfClosed(conn)
	if err != nil {
		err = g.Error(err, "Could not reconnect")
		return
	}

	result, err = conn.Self().ExecMultiContext(conn.Context().Ctx, sqls...)
	if err != nil {
		err = g.Error(err, "Could not execute SQL")
	}
	return
}

// ExecContext runs a sql query with context, returns `error`
func (conn *BaseConn) ExecContext(ctx context.Context, q string, args ...interface{}) (result sql.Result, err error) {
	err = reconnectIfClosed(conn)
	if err != nil {
		err = g.Error(err, "Could not reconnect")
		return
	}

	if strings.TrimSpace(q) == "" {
		g.Warn("Empty Query")
		return
	}

	if conn.tx != nil {
		result, err = conn.tx.ExecContext(ctx, q, args...)
		q = q + noDebugKey // just to not show twice the sql in error since tx does
	} else if conn.db != nil {
		conn.LogSQL(q, args...)
		result, err = conn.handle(ctx).ExecContext(ctx, q, args...)
	} else {
		err = g.Error("no connection instance")
	}
	if err != nil {
		if strings.Contains(q, noDebugKey) {
			err = g.Error(err, "Error executing query [tx: %t]", conn.tx != nil)
		} else {
			err = g.Error(err, "Error executing [tx: %t] %s", conn.tx != nil, env.Clean(conn.Props(), q))
		}
	}
	return
}

// ExecMultiContext runs multiple sql queries with context, stops at the first error
func (conn *BaseConn) ExecMultiContext(ctx context.Context, qs ...string) (result sql.Result, err error) {
	stmts := []string{}
	for _, q := range qs {
		hasNoDebugKey := strings.HasSuffix(strings.TrimSpace(q), env.NoDebugKey)
		for _, sql := range ParseSQLMultiStatements(q, conn.GetType()) {
			if hasNoDebugKey && !strings.HasSuffix(strings.TrimSpace(sql), env.NoDebugKey) {
				sql = sql + env.NoDebugKey
			}
			stmts = append(stmts, sql)
		}
	}

	if len(stmts) > 1 {
		pinned, release, err := conn.PinSession(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		ctx = pinned
	}

	delay := cast.ToInt64(conn.GetTemplateValue("variable.multi_exec_delay"))
	runner := statementRunner{
		exec: func(ctx context.Context, q string) (sql.Result, error) {
			return conn.Self().ExecContext(ctx, q)
		},
		delay: time.Duration(delay) * time.Second,
	}
	return runner.run(ctx, stmts)
}

// MustExec execs the query using e and panics if there was an error.
// Any placeholder parameters are replaced with supplied args.
func (conn *BaseConn) MustExec(sql string, args ...interface{}) (result sql.Result) {
	res, err := conn.Self().Exec(sql, args...)
	if err != nil {
		g.LogFatal(err, "fatal query error")
	}
	return res
}

// Query runs a sql query, returns `result`, `error`
func (conn *BaseConn) Query(sql string, options ...map[string]interface{}) (data iop.Dataset, err error) {
	return conn.Self().QueryContext(conn.Context().Ctx, sql, options...)
}

// QueryContext runs a sql query with ctx, returns `result`, `error`
func (conn *BaseConn) QueryContext(ctx context.Context, sql string, options ...map[string]interface{}) (data iop.Dataset, err error) {
	err = reconnectIfClosed(conn)
	if err != nil {
		err = g.Error(err, "Could not reconnect")
		return
	}

	stmts := ParseSQLMultiStatements(sql, conn.GetType())
	if len(stmts) > 1 {
		pinned, release, err := conn.PinSession(ctx)
		if err != nil {
			return data, err
		}
		defer release()
		ctx = pinned
	}

	// cancel the query contexts after Collect, so a long-lived conn does not keep them.
	// This runs before the release, which waits for open rows.
	qctx := g.NewContext(ctx)
	defer qctx.Cancel()

	for i, sql := range stmts {
		opts := getQueryOptions(options)
		if conn.GetType().IsSQLServer() && (&Table{Raw: sql, Dialect: conn.GetType()}).StatementKind() != StatementSelect {
			opts = lo.Assign(opts, g.M("read_all", true))
		}

		ds, err := conn.Self().StreamRowsContext(qctx.Ctx, sql, opts)
		if err != nil {
			err = g.Error(err, "Error with StreamRows")
			return iop.Dataset{SQL: sql}, statementError(err, i, len(stmts))
		}

		dataNew, err := ds.Collect(0)
		if err != nil {
			return iop.Dataset{SQL: sql}, statementError(err, i, len(stmts))
		}

		// a result with no rows (such as the "Result" column of a Databricks DDL) does not block other columns
		switch {
		case len(data.Columns) == 0 || (len(data.Rows) == 0 && len(dataNew.Columns) > 0):
			data = dataNew
		case len(data.Columns) == len(dataNew.Columns):
			data.Append(dataNew.Rows...)
		case len(dataNew.Rows) == 0:
		default:
			return iop.Dataset{SQL: sql}, g.Error("Multi-statement queries returned different number of columns")
		}

	}

	data.SQL = sql
	data.Duration = conn.Data.Duration // Collect does not time duration
	g.Trace("query returned %d rows", len(data.Rows))
	return data, err
}

// SplitTableFullName retrusn the schema / table name
func SplitTableFullName(tableName string) (string, string) {
	var (
		schema string
		table  string
	)

	a := strings.Split(tableName, ".")
	if len(a) == 2 {
		schema = a[0]
		table = a[1]
	} else if len(a) == 1 {
		schema = ""
		table = a[0]
	}
	return schema, table
}

func (conn *BaseConn) SubmitTemplate(level string, templateMap map[string]string, name string, values map[string]interface{}) (data iop.Dataset, err error) {
	template, ok := templateMap[name]
	if !ok {
		err = g.Error("Could not find template %s", name)
		return
	}

	template = strings.TrimSpace(template) + noDebugKey
	sql, err := conn.ProcessTemplate(level, template, values)
	if err != nil {
		err = g.Error(err, "error processing template")
		return
	}
	return conn.Self().Query(sql)
}

// GetCount returns count of records
func (conn *BaseConn) GetCount(tableFName string) (int64, error) {
	sql := fmt.Sprintf(`select count(*) cnt from %s`, tableFName)
	data, err := conn.Self().Query(sql)
	if err != nil {
		return 0, err
	} else if len(data.Rows) == 0 || len(data.Rows[0]) == 0 {
		return 0, nil
	}
	return cast.ToInt64(data.Rows[0][0]), nil
}

// GetSchemas returns schemas
func (conn *BaseConn) GetSchemas() (iop.Dataset, error) {
	// fields: [schema_name]
	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "schemas",
		g.M(),
	)
}

// GetObjects returns objects (tables or views) for given schema
// `objectType` can be either 'table', 'view' or 'all'
func (conn *BaseConn) GetObjects(schema string, objectType string) (iop.Dataset, error) {
	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "objects",
		g.M("schema", schema, "object_type", objectType),
	)
}

// CurrentDatabase returns the name of the current database
func (conn *BaseConn) CurrentDatabase() (dbName string, err error) {
	data, err := conn.SubmitTemplate("single", conn.template.Metadata, "current_database", g.M())
	if err != nil {
		err = g.Error(err, "could not get current database")
	} else {
		dbName = cast.ToString(data.FirstVal())
	}

	return
}

// CurrentSchema returns the name of the current schema
func (conn *BaseConn) CurrentSchema() (schemaName string, err error) {
	return conn.GetProp("schema"), nil
}

// GetDatabases returns databases for given connection
func (conn *BaseConn) GetDatabases() (iop.Dataset, error) {
	// fields: [name]
	return conn.SubmitTemplate("single", conn.template.Metadata, "databases", g.M())
}

// GetTablesAndViews returns tables/views for given schema
func (conn *BaseConn) GetTablesAndViews(schema string) (iop.Dataset, error) {
	// fields: [table_name]
	dataTables, err := conn.SubmitTemplate(
		"single", conn.template.Metadata, "tables",
		g.M("schema", schema),
	)
	if err != nil {
		return iop.Dataset{}, err
	}

	dataViews, err := conn.SubmitTemplate(
		"single", conn.template.Metadata, "views",
		g.M("schema", schema),
	)
	if err != nil {
		return iop.Dataset{}, err
	}

	// combine
	for _, row := range dataViews.Rows {
		dataTables.Append(row)
	}

	return dataTables, nil
}

// GetTables returns tables for given schema
func (conn *BaseConn) GetTables(schema string) (iop.Dataset, error) {
	// fields: [table_name]
	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "tables",
		g.M("schema", schema),
	)
}

// GetViews returns views for given schema
func (conn *BaseConn) GetViews(schema string) (iop.Dataset, error) {
	// fields: [table_name]
	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "views",
		g.M("schema", schema),
	)
}

// CommonColumns return common columns
func CommonColumns(colNames1 []string, colNames2 []string) (commCols []string) {
	commCols = []string{}
	cols2 := g.ArrMapString(colNames2, true)
	for _, col := range colNames1 {
		if _, ok := cols2[strings.ToLower(col)]; ok {
			commCols = append(commCols, col)
		}
	}
	return
}

// SQLColumns returns the columns from database ColumnType
func SQLColumns(colTypes []ColumnType, conn Connection) (columns iop.Columns) {
	columns = make(iop.Columns, len(colTypes))

	for i, colType := range colTypes {
		// For Oracle NUMBER types, construct full type name with precision/scale
		// so NativeTypeToGeneral can properly map NUMBER(p,0) to integer types
		dbTypeName := colType.DatabaseTypeName
		if conn.Self().GetType() == dbio.TypeDbOracle {
			if strings.EqualFold(dbTypeName, "NUMBER") && colType.Precision > 0 {
				if colType.Scale > 0 {
					dbTypeName = g.F("number(%d,%d)", colType.Precision, colType.Scale)
				} else {
					dbTypeName = g.F("number(%d)", colType.Precision)
				}
			}
		}

		col := iop.Column{
			Name:     strings.ReplaceAll(colType.Name, ".", "_"),
			Position: i + 1,
			Type:     NativeTypeToGeneral(colType.Name, dbTypeName, conn),
			DbType:   colType.DatabaseTypeName,
			Sourced:  colType.IsSourced(),
		}

		textAsNumeric := false

		// use pre-fetched column types for embedded databases since they rely
		// on output of external processes
		if fc := colType.FetchedColumn; fc != nil {
			if g.In(conn.Self().GetType(), dbio.TypeDbDuckDb, dbio.TypeDbMotherDuck, dbio.TypeDbSQLite, dbio.TypeDbD1) && fc.Type != "" {
				col.Type = fc.Type
				col.Sourced = fc.Sourced
			}

			// MySQL/MariaDB/StarRocks: the Go driver reports TINYINT without display
			// width, so it can't distinguish TINYINT(1) (boolean) from TINYINT (integer).
			// The metadata query uses COLUMN_TYPE which preserves this distinction.
			// Use the fetched column type when it differs from the driver-derived type.
			if g.In(conn.Self().GetType(), dbio.TypeDbMySQL, dbio.TypeDbMariaDB, dbio.TypeDbStarRocks) && fc.Type != "" && fc.Type != col.Type {
				col.Type = fc.Type
				col.Sourced = fc.Sourced
			}

			// drivers report user-defined types (e.g. geometry) as unnamed;
			// keep the fetched type so geometry stays geometry
			if fc.Type.IsGeometry() && !col.Type.IsGeometry() {
				col.Type = fc.Type
				col.Sourced = fc.Sourced
			}

			// ODBC drivers can report wide numerics (e.g. Firebird INT128) as text
			textAsNumeric = colType.useFetchedNumeric(&col, conn.Base().Type)

			col.Constraint = fc.Constraint

			// fetch decimal info
			if col.IsDecimal() && col.DbPrecision == 0 && fc.DbPrecision > 0 {
				col.DbPrecision = fc.DbPrecision
				col.DbScale = fc.DbScale
			}

			// Copy extended metadata (nullable, default_value, auto_increment, etc.)
			// for schema migration feature
			if fc.Metadata != nil && len(fc.Metadata) > 0 {
				if col.Metadata == nil {
					col.Metadata = make(map[string]string)
				}
				for k, v := range fc.Metadata {
					col.Metadata[k] = v
				}
			}
		}

		if colType.Length > 0 && !textAsNumeric {
			col.Stats.MaxLen = colType.Length
		}
		col.Stats.MaxDecLen = 0

		// if length is provided, set as string if less than 4000
		if col.Type == iop.TextType && colType.Length > 0 && colType.Length <= 4000 {
			col.Type = iop.StringType // set as string
		}

		// mark types that don't depend on length, precision or scale as sourced (inferred)
		if !g.In(col.Type, iop.DecimalType) {
			col.Sourced = true
		}

		if colType.IsSourced() || col.Sourced {
			if col.IsString() && g.In(conn.Self().GetType(), dbio.TypeDbSQLServer, dbio.TypeDbAzure, dbio.TypeDbFabric, dbio.TypeDbAzureDWH, dbio.TypeDbSnowflake, dbio.TypeDbOracle, dbio.TypeDbPostgres, dbio.TypeDbRedshift) {
				col.Sourced = true
				if colType.Length > 0 {
					col.DbPrecision = colType.Length
				}
			}
		}

		if col.IsString() {
			if col.DbPrecision == 0 && colType.Length > 0 && colType.Length < 999999 {
				col.DbPrecision = colType.Length
				col.Stats.MaxDecLen = colType.Length
				col.Sourced = true
			}
		}

		if col.IsDecimal() {
			if col.DbPrecision == 0 && colType.Precision < 99 {
				col.DbPrecision = colType.Precision
			}
			if col.DbScale == 0 && colType.Scale < 30 {
				col.DbScale = colType.Scale
				col.Stats.MaxDecLen = colType.Scale
			}

			// some instances where the precision is returned too small.
			if col.DbPrecision > env.DdlMinDecLength {
				if g.In(conn.Self().GetType(), dbio.TypeDbOracle) {
					// only mark as sourced is scale is specified
					// https://github.com/slingdata-io/sling-cli/issues/584
					col.Sourced = col.DbScale > 0
				} else {
					col.Sourced = true
				}
			} else {
				col.Sourced = false
			}
		}

		// parse length, precision, scale manually specified in mapping
		col.SetLengthPrecisionScale()

		g.Trace(`database col => "%s" native_type=%s generic_type=%s length=%d precision=%d scale=%d sourced=%v`, col.Name, col.DbType, col.Type, col.Stats.MaxLen, col.DbPrecision, col.DbScale, col.Sourced)
		// g.Trace(`   colType=%#v`, colType)

		columns[i] = col

		// g.Warn("%s -> %s (%s) (sourced: %v)", col.Name, col.Type, col.DbType, col.Sourced)
	}
	return columns
}

func NativeTypeToGeneral(name, dbType string, conn Connection) (colType iop.ColumnType) {
	return iop.NativeTypeToGeneral(name, dbType, conn.Self().GetType())
}

// GetSQLColumns return columns from a sql query result
func (conn *BaseConn) GetSQLColumns(table Table) (columns iop.Columns, err error) {
	if !table.IsQuery() {
		return conn.GetColumns(table.FullName())
	}

	limit := 1

	// we can use limit=0 for certain databases
	// ClickHouse HTTP driver doesn't return column metadata with limit 0, so exclude it
	isClickhouseHTTP := conn.GetType() == dbio.TypeDbClickhouse && conn.GetProp("http_url") != ""
	if !isClickhouseHTTP && (g.In(conn.GetType(), dbio.TypeDbPostgres, dbio.TypeDbRedshift, dbio.TypeDbClickhouse, dbio.TypeDbMySQL, dbio.TypeDbMariaDB, dbio.TypeDbBigQuery, dbio.TypeDbStarRocks, dbio.TypeDbSnowflake, dbio.TypeDbOracle) || conn.GetType().IsSQLServer()) {
		limit = 0
	}

	limitSQL := table.Select(SelectOptions{Limit: g.Ptr(limit)})
	if table.IsProcedural() {
		limitSQL = table.Raw // don't wrap in limit
	}

	// get column types
	g.Trace("GetSQLColumns: %s", limitSQL)
	limitSQL = limitSQL + " /* GetSQLColumns */ " + noDebugKey
	ds, err := conn.Self().StreamRows(limitSQL, g.M("limit", limit))
	if err != nil {
		return columns, g.Error(err, "GetSQLColumns Error")
	}

	err = ds.WaitReady()
	if err != nil {
		err = g.Error(err, "Datastream Error ")
		return columns, err
	}

	ds.Collect(0) // advance the datastream so it can close
	return ds.Columns, nil
}

// TableExists returns true if the table exists
func (conn *BaseConn) TableExists(table Table) (exists bool, err error) {

	colData, err := conn.SubmitTemplate(
		"single", conn.Template().Metadata, "columns",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)

	if err != nil && !strings.Contains(err.Error(), "does not exist") && !strings.Contains(err.Error(), "cannot be found") {
		return false, g.Error(err, "could not check table existence: "+table.FullName())
	}

	if len(colData.Rows) > 0 {
		exists = true
	}
	return exists, nil
}

// GetColumns returns columns for given table. `tableFName` should
// include schema and table, example: `schema1.table2`
// fields should be `column_name|data_type`
func (conn *BaseConn) GetTableColumns(table *Table, fields ...string) (columns iop.Columns, err error) {
	if table.IsQuery() {
		return conn.GetSQLColumns(*table)
	}

	columns = iop.Columns{}
	colData, err := conn.Self().SubmitTemplate(
		"single", conn.Template().Metadata, "columns",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)
	if err != nil {
		return columns, g.Error(err, "could not get list of columns for %s", table.FullName())
	} else if len(colData.Rows) == 0 {
		return columns, g.Error("did not find any columns for %s. Perhaps it does not exists, or user does not have read permission.", table.FullName())
	}

	// if fields provided, check if exists in table
	colMap := map[string]map[string]any{}
	for _, rec := range colData.Records() {
		colName := cast.ToString(rec["column_name"])
		colMap[strings.ToLower(colName)] = rec
	}

	var colTypes []ColumnType

	// if fields provided, filter, keep order
	if len(fields) > 0 {
		for _, field := range fields {
			rec, ok := colMap[strings.ToLower(field)]
			if !ok {
				err = g.Error(
					"provided field '%s' not found in table %s",
					strings.ToLower(field), table.FullName(),
				)
				return
			}

			if conn.GetType() == dbio.TypeDbSnowflake {
				rec["data_type"], rec["precision"], rec["scale"] = parseSnowflakeDataType(rec)
			}

			colTypes = append(colTypes, ColumnType{
				Name:             cast.ToString(rec["column_name"]),
				DatabaseTypeName: cast.ToString(rec["data_type"]),
				Precision:        cast.ToInt(rec["precision"]),
				Length:           cast.ToInt(cast.ToInt(rec["maximum_length"])),
				Scale:            cast.ToInt(rec["scale"]),
				Sourced:          true,
			})
		}
	} else {
		colTypes = lo.Map(colData.Records(), func(rec map[string]interface{}, i int) ColumnType {

			if conn.GetType() == dbio.TypeDbSnowflake {
				rec["data_type"], rec["precision"], rec["scale"] = parseSnowflakeDataType(rec)
			}

			return ColumnType{
				Name:             cast.ToString(rec["column_name"]),
				DatabaseTypeName: cast.ToString(rec["data_type"]),
				Precision:        cast.ToInt(rec["precision"]),
				Scale:            cast.ToInt(rec["scale"]),
				Length:           cast.ToInt(cast.ToInt(rec["maximum_length"])),
			}
		})

	}

	columns = SQLColumns(colTypes, conn)

	// add table info
	for i, col := range columns {
		columns[i].Database = table.Database
		columns[i].Schema = table.Schema
		columns[i].Table = table.Name

		// set extra columns as metadata
		for key, val := range colMap[strings.ToLower(col.Name)] {
			key = strings.ToLower(key)
			if !g.In(key, "column_name", "data_type", "maximum_length", "precision", "scale") {
				columns[i].SetMetadata(key, cast.ToString(val))
			}
		}
	}

	table.Columns = columns

	if len(columns) == 0 {
		err = g.Error("unable to obtain columns for " + table.FullName())
	}

	return
}

func (conn *BaseConn) GetColumns(tableFName string, fields ...string) (columns iop.Columns, err error) {
	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return columns, g.Error(err, "could not parse table name: "+tableFName)
	}

	return conn.Self().GetTableColumns(&table, fields...)
}

// GetColumnsFull returns columns for given table. `tableName` should
// include schema and table, example: `schema1.table2`
// fields should be `schema_name|table_name|table_type|column_name|data_type|column_id`
func (conn *BaseConn) GetColumnsFull(tableFName string) (iop.Dataset, error) {
	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return iop.Dataset{}, g.Error(err, "could not parse table name: "+tableFName)
	}

	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "columns_full",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)
}

// GetPrimaryKeys returns primark keys for given table.
func (conn *BaseConn) GetPrimaryKeys(tableFName string) (iop.Dataset, error) {
	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return iop.Dataset{}, g.Error(err, "could not parse table name: "+tableFName)
	}

	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "primary_keys",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)
}

// GetIndexes returns indexes for given table.
func (conn *BaseConn) GetIndexes(tableFName string) (iop.Dataset, error) {
	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return iop.Dataset{}, g.Error(err, "could not parse table name: "+tableFName)
	}

	return conn.SubmitTemplate(
		"single", conn.template.Metadata, "indexes",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)
}

// GetMaxValue get the max value of a column
func (conn *BaseConn) GetMaxValue(table Table, colName string) (value any, maxCol iop.Column, err error) {
	sql := g.F(
		"select max(%s) as max_val from %s",
		conn.Quote(colName),
		table.FDQN(),
	)

	data, err := conn.Query(sql)
	if err != nil {
		errMsg := strings.ToLower(err.Error())
		if strings.Contains(errMsg, "exist") ||
			strings.Contains(errMsg, "not found") ||
			strings.Contains(errMsg, "unknown") ||
			strings.Contains(errMsg, "no such table") ||
			strings.Contains(errMsg, "invalid object") {
			// table does not exists, will be create later
			// set val to blank for full load
			return nil, maxCol, nil
		}
		err = g.Error(err, "could not get max value for "+colName)
		return
	}

	if len(data.Rows) == 0 || len(data.Rows[0]) == 0 {
		// table is empty
		// set val to blank for full load
		return nil, maxCol, nil
	}

	maxCol = data.Columns[0]
	value = lo.Ternary(cast.ToString(data.Rows[0][0]) == "", nil, data.Rows[0][0])

	return value, maxCol, nil
}

// GetDDL returns DDL for given table.
func (conn *BaseConn) GetDDL(tableFName string) (string, error) {

	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return "", g.Error(err, "could not parse table name: "+tableFName)
	}

	ddlCol := cast.ToInt(conn.template.Variable["ddl_col"])
	ddlArr := []string{}
	data, err := conn.SubmitTemplate(
		"single", conn.template.Metadata, "ddl_view",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)

	for _, row := range data.Rows {
		ddlArr = append(ddlArr, cast.ToString(row[ddlCol]))
	}

	ddl := strings.TrimSpace(strings.Join(ddlArr, "\n"))
	if err == nil && ddl != "" {
		return ddl, err
	}

	data, err = conn.SubmitTemplate(
		"single", conn.template.Metadata, "ddl_table",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)
	if err != nil {
		return "", err
	}

	for _, row := range data.Rows {
		ddlArr = append(ddlArr, cast.ToString(row[ddlCol]))
	}

	ddl = strings.TrimSpace(strings.Join(ddlArr, "\n"))
	return ddl, nil
}

// CreateTemporaryTable creates a temp table based on provided columns
func (conn *BaseConn) CreateTemporaryTable(tableName string, cols iop.Columns) (err error) {
	table, err := ParseTableName(tableName, conn.GetType())
	if err != nil {
		return g.Error(err, "Could not parse table name: "+tableName)
	}

	// generate ddl
	tableDDL, err := conn.GenerateDDL(table, cols.Dataset(), true)
	if err != nil {
		return g.Error(err, "Could not generate DDL for "+tableName)
	}

	// execute ddl
	_, err = conn.ExecMulti(tableDDL)
	if err != nil {
		return g.Error(err, "Could not create table "+tableName)
	}

	return
}

// CreateTable creates a new table based on provided columns
// `tableName` should have 'schema.table' format
func (conn *BaseConn) CreateTable(tableName string, cols iop.Columns, tableDDL string) (err error) {

	table, err := ParseTableName(tableName, conn.GetType())
	if err != nil {
		return g.Error(err, "Could not parse table name: "+tableName)
	}

	// check table existence
	exists, err := conn.TableExists(table)
	if err != nil {
		return g.Error(err, "Error checking table "+tableName)
	} else if exists {
		return nil
	}

	// generate ddl
	if tableDDL == "" {
		tableDDL, err = conn.GenerateDDL(table, cols.Dataset(), false)
		if err != nil {
			return g.Error(err, "Could not generate DDL for "+tableName)
		}
	}

	// execute ddl
	_, err = conn.ExecMulti(tableDDL)
	if err != nil {
		return g.Error(err, "Could not create table "+tableName)
	}

	return
}

// DropTable drops given table.
func (conn *BaseConn) DropTable(tableNames ...string) (err error) {

	for _, tableName := range tableNames {
		sql := g.R(conn.template.Core["drop_table"], "table", tableName)
		_, err = conn.Self().Exec(sql)
		if err != nil {
			errMsg := strings.ToLower(err.Error())
			errIgnoreWord := strings.ToLower(conn.Template().Variable["error_ignore_drop_table"])
			if !(errIgnoreWord != "" && strings.Contains(errMsg, errIgnoreWord)) {
				return g.Error(err, "Error for "+sql)
			}
			g.Debug("table %s does not exist", tableName)
		} else {
			g.Debug("table %s dropped", tableName)
		}
	}
	return nil
}

// DropView drops given view.
func (conn *BaseConn) DropView(viewNames ...string) (err error) {

	for _, viewName := range viewNames {
		sql := g.R(conn.template.Core["drop_view"], "view", viewName)
		_, err = conn.Self().Exec(sql)
		if err != nil {
			errMsg := strings.ToLower(err.Error())
			errIgnoreWord := strings.ToLower(conn.Template().Variable["error_ignore_drop_view"])
			if !(errIgnoreWord != "" && strings.Contains(errMsg, errIgnoreWord)) {
				return g.Error(err, "Error for "+sql)
			}
			g.Debug("view %s does not exist", viewName)
		} else {
			g.Debug("view %s dropped", viewName)
		}
	}
	return nil
}

// Import imports `data` into `tableName`
func (conn *BaseConn) Import(data iop.Dataset, tableName string) error {

	return nil
}

// GetSchemata obtain full schemata info for a schema and/or table in current database
func (conn *BaseConn) GetSchemata(level SchemataLevel, schemaName string, tableNames ...string) (Schemata, error) {

	schemata := Schemata{
		Databases: map[string]Database{},
		conn:      conn,
	}

	values := g.M()
	if schemaName != "" {
		values["schema"] = schemaName
	}
	if len(tableNames) > 0 && !(tableNames[0] == "" && len(tableNames) == 1) {
		tablesQ := []string{}
		for _, tableName := range tableNames {
			if strings.TrimSpace(tableName) == "" {
				continue
			}
			tablesQ = append(tablesQ, `'`+tableName+`'`)
		}
		if len(tablesQ) > 0 {
			values["tables"] = strings.Join(tablesQ, ", ")
		}
	}

	currDatabase := conn.Self().GetType().String()
	currDbData, err := conn.SubmitTemplate("single", conn.Template().Metadata, "current_database", g.M())
	if err == nil {
		currDatabase = cast.ToString(currDbData.FirstVal())
	}

	var data iop.Dataset
	switch level {
	case SchemataLevelSchema:
		data, err = conn.Self().GetSchemas()
	case SchemataLevelTable:
		data, err = conn.Self().GetTablesAndViews(schemaName)
	case SchemataLevelColumn:
		data, err = conn.SubmitTemplate(
			"single", conn.Template().Metadata, "schemata",
			values,
		)
	}
	if err != nil {
		return schemata, g.Error(err, "Could not get schemata at %s level", level)
	}

	schemas := map[string]Schema{}
	for _, rec := range data.Records() {
		schemaName = cast.ToString(rec["schema_name"])
		tableName := cast.ToString(rec["table_name"])
		columnName := cast.ToString(rec["column_name"])
		dataType := cast.ToString(rec["data_type"])

		// if any of the names contains a period, skip. This messes with the keys
		if strings.Contains(tableName, ".") ||
			strings.Contains(schemaName, ".") ||
			strings.Contains(columnName, ".") {
			continue
		}

		switch rec["is_view"].(type) {
		case int64, float64:
			if cast.ToInt64(rec["is_view"]) == 0 {
				rec["is_view"] = false
			} else {
				rec["is_view"] = true
			}
		default:
			rec["is_view"] = cast.ToBool(rec["is_view"])
		}

		schema := Schema{
			Name:     schemaName,
			Database: currDatabase,
			Tables:   map[string]Table{},
		}

		if _, ok := schemas[strings.ToLower(schema.Name)]; ok {
			schema = schemas[strings.ToLower(schema.Name)]
		}

		var table Table
		if g.In(level, SchemataLevelTable, SchemataLevelColumn) {
			table = Table{
				Name:     tableName,
				Schema:   schemaName,
				Database: currDatabase,
				IsView:   cast.ToBool(rec["is_view"]),
				Columns:  iop.Columns{},
				Dialect:  conn.GetType(),
			}

			if _, ok := schemas[strings.ToLower(schema.Name)].Tables[strings.ToLower(tableName)]; ok {
				table = schemas[strings.ToLower(schema.Name)].Tables[strings.ToLower(tableName)]
			}
		}

		if level == SchemataLevelColumn {
			column := iop.Column{
				Name:     columnName,
				Type:     NativeTypeToGeneral(columnName, dataType, conn),
				Table:    tableName,
				Schema:   schemaName,
				Database: currDatabase,
				Position: cast.ToInt(data.Sp.ProcessVal(rec["position"])),
				DbType:   dataType,
			}

			table.Columns = append(table.Columns, column)
		}

		if g.In(level, SchemataLevelTable, SchemataLevelColumn) {
			schema.Tables[strings.ToLower(tableName)] = table
		}

		schemas[strings.ToLower(schema.Name)] = schema
	}

	schemata.Databases[strings.ToLower(currDatabase)] = Database{
		Name:    currDatabase,
		Schemas: schemas,
	}

	return schemata, nil
}

// RunAnalysis runs an analysis
func (conn *BaseConn) RunAnalysis(analysisName string, values map[string]interface{}) (data iop.Dataset, err error) {
	sql, err := conn.Self().GetAnalysis(analysisName, values)
	if err != nil {
		err = g.Error(err, "could not run analysis %s", analysisName)
		return
	}
	return conn.Self().Query(sql)
}

// ProcessTemplate processes a template SQL text at a given level
func (conn *BaseConn) ProcessTemplate(level, text string, values map[string]interface{}) (sql string, err error) {

	sqls := []string{}

	getColumns := func(columns []string) (cols iop.Columns) {
		cols = iop.NewColumnsFromFields(columns...)
		if len(cols) == 0 {
			// get all columns then
			var table Table
			tableFName := g.F("%s.%s", values["schema"], values["table"])
			table, err = ParseTableName(tableFName, conn.GetType())
			if err != nil {
				err = g.Error(err, "could not parse table name")
				return
			}

			cols, err = conn.GetColumns(table.FullName())
			if err != nil {
				err = g.Error(err, "could not obtain table columns")
			}
		}
		return
	}

	text, err = g.ExecuteTemplate(text, values)
	if err != nil {
		err = g.Error(err, "error execute template")
		return
	}

	switch level {
	case "single":
		sql = g.Rm(text, values)
	case "schema-union":
		schemas, ok := values["schemas"]
		if !ok {
			err = g.Error("missing 'schemas' key")
		} else {
			for _, schema := range cast.ToSlice(schemas) {
				values["schema"] = schema
				sqls = append(sqls, g.Rm(text, values))
			}
			sql = strings.Join(sqls, "\nUNION ALL\n")
		}
	case "table-union":
		tableFNames, ok := values["tables"]
		if !ok {
			err = g.Error("missing 'tables' key")
		} else {
			for _, tableFName := range cast.ToStringSlice(tableFNames) {
				table, err := ParseTableName(tableFName, conn.GetType())
				if err != nil {
					return "", g.Error(err, "could not parse table name: "+tableFName)
				}
				values["schema"] = table.Schema
				values["table"] = table.Name
				sqls = append(sqls, g.Rm(text, values))
			}
			sql = strings.Join(sqls, "\nUNION ALL\n")
		}
	case "column-union":
		columns, ok := values["columns"]
		if !ok {
			err = g.Error("missing 'columns' key")
		} else {
			for _, col := range getColumns(cast.ToStringSlice(columns)) {
				values["column"] = col.Name
				values["field"] = col.Name
				values["type"] = col.Type
				sqls = append(sqls, g.Rm(text, values))
			}
			sql = strings.Join(sqls, "\nUNION ALL\n")
		}
	case "column-expres":
		columns, ok1 := values["columns"]
		expr, ok2 := values["expr"]
		if !ok1 || !ok2 {
			err = g.Error("missing 'columns' or 'expr' key")
		} else {
			if !strings.Contains(cast.ToString(expr), "{column}") {
				err = g.Error("\"expr\" value must contain '{column}'")
				return
			}
			exprs := []string{}
			for _, col := range getColumns(cast.ToStringSlice(columns)) {
				values["column"] = col.Name
				values["field"] = col.Name
				values["type"] = col.Type
				exprVal := g.Rm(cast.ToString(expr), values)
				exprs = append(exprs, exprVal)
			}
			values["columns_sql"] = strings.Join(exprs, ", ")
			sql = g.Rm(text, values)
		}
	}

	return
}

// GetAnalysis runs an analysis
func (conn *BaseConn) GetAnalysis(analysisName string, values map[string]interface{}) (sql string, err error) {
	template, ok := conn.template.Analysis[analysisName]
	if !ok {
		err = g.Error("did not find Analysis: " + analysisName)
		return
	}

	switch analysisName {
	case "table_count":
		sql, err = conn.ProcessTemplate("table-union", template, values)
	case "field_chars", "field_stat", "field_stat_group", "field_stat_deep":
		if _, ok := values["columns"]; !ok {
			values["columns"] = values["fields"]
		}
		sql, err = conn.ProcessTemplate("column-union", template, values)
	case "distro_field_date_wide", "fill_cnt_group_field":
		sql, err = conn.ProcessTemplate("column-expres", template, values)
	default:
		sql, err = conn.ProcessTemplate("single", template, values)
	}

	if err != nil {
		err = g.Error(err, "could not get analysis %s", analysisName)
		return
	}

	return
}

// CastColumnForSelect casts to the correct target column type
func (conn *BaseConn) CastColumnForSelect(srcCol iop.Column, tgtCol iop.Column) string {
	return conn.Template().Quote(srcCol.Name)
}

// CastColumnsForSelect cast the source columns into the target Column types
func (conn *BaseConn) CastColumnsForSelect(srcColumns iop.Columns, tgtColumns iop.Columns) []string {
	selectExprs := []string{}

	tgtFields := map[string]iop.Column{}
	// compare type, length/precision, scale
	for _, tgtCol := range tgtColumns {
		tgtFields[strings.ToLower(tgtCol.Name)] = tgtCol
	}

	for _, srcCol := range srcColumns {
		tgtCol, ok := tgtFields[strings.ToLower(srcCol.Name)]
		if !ok {
			continue
		}

		// don't normalize name, leave as is
		selectExpr := conn.Template().Quote(srcCol.Name)

		if !strings.EqualFold(srcCol.DbType, tgtCol.DbType) {
			g.Debug(
				"inserting %s [%s] into %s [%s]",
				srcCol.Name, srcCol.DbType, tgtCol.Name, tgtCol.DbType,
			)
			castedSelectExpr := conn.Self().CastColumnForSelect(srcCol, tgtCol)

			// if expression is same, let's cast if types differ for boolean values
			if strings.EqualFold(selectExpr, castedSelectExpr) {
				castedSelectExpr = conn.castBoolForSelect(srcCol, tgtCol)
			}
			selectExpr = castedSelectExpr
		} else if srcCol.DbPrecision > tgtCol.DbPrecision {
			g.Debug(
				"target precision / length is smaller when inserting %s [%s(%d)] into %s [%s(%d)]",
				srcCol.Name, srcCol.DbType, srcCol.DbPrecision,
				tgtCol.Name, tgtCol.DbType, tgtCol.DbPrecision,
			)
			selectExpr = conn.Self().CastColumnForSelect(srcCol, tgtCol)
		}

		// add alias
		qName := conn.Template().Quote(srcCol.Name)
		selectExprs = append(selectExprs, g.F("%s as %s", selectExpr, qName))
	}

	return selectExprs
}

func (conn *BaseConn) castBoolForSelect(srcCol iop.Column, tgtCol iop.Column) (selectStr string) {

	qName := conn.Template().Quote(srcCol.Name)

	castFunc := conn.GetType().GetTemplateValue("function.cast_as")

	switch {
	case srcCol.IsString() && tgtCol.IsInteger():
		// assume bool, convert from true/false to 1/0
		castFuncInt := conn.GetType().GetTemplateValue("function.cast_to_integer")
		if castFuncInt == "" {
			castFuncInt = castFunc
		}
		intType := conn.GetType().GetTemplateValue("general_type_map.integer")
		castExpr := g.R(castFuncInt, "field", qName, "type", intType)
		sql := `case when {col} = 'true' then 1 when {col} = 'false' then 0 else {col_as_int} end`
		selectStr = g.R(sql, "col", qName, "col_as_int", castExpr)
	case srcCol.IsInteger() && tgtCol.IsString():
		// plain cast, keep the numeric value (1 stays '1', not 'true')
		stringType := conn.GetType().GetTemplateValue("general_type_map.string")
		if g.In(conn.GetType(), dbio.TypeDbMySQL, dbio.TypeDbMariaDB) {
			// MySQL/MariaDB needs `CAST(column AS CHAR(length))`
			stringType = strings.ReplaceAll(stringType, "varchar()", "char()")
		}

		stringType = strings.ReplaceAll(stringType, "()", "(100)")
		selectStr = g.R(castFunc, "field", qName, "type", stringType)
	case srcCol.IsBool() && tgtCol.IsString():
		// Genuine boolean: PG-family rejects `boolean = integer`, and Redshift
		// rejects `CAST(boolean AS varchar)`. Use truthiness (no = 1 / no cast).
		sql := `case when {col} is null then null when {col} then 'true' else 'false' end`
		selectStr = g.R(sql, "col", qName)
	default:
		selectStr = qName
	}

	return selectStr
}

// ValidateColumnNames verifies that source fields are present in the target table
// It will return quoted field names as `newColNames`, the same length as `colNames`
func (conn *BaseConn) ValidateColumnNames(tgtCols iop.Columns, colNames []string) (newCols iop.Columns, err error) {

	mismatches := []string{}
	for _, colName := range colNames {
		newCol := tgtCols.GetColumn(colName)
		if newCol == nil || newCol.Name == "" {
			// src field is missing in tgt field
			mismatches = append(mismatches, g.F("source field '%s' is missing in target table", colName))
			continue
		}
		newCols = append(newCols, *newCol)
	}

	if len(mismatches) > 0 {
		if val := conn.GetProp("add_new_columns"); val != "" && !cast.ToBool(val) {
			// if we've explicitly configured to not columns, don't error, just warn
			g.Warn("column names mismatch: %s. Current target columns are: %s", strings.Join(mismatches, "\n"), g.Marshal(newCols.Names()))
		} else {
			err = g.Error("column names mismatch: %s", strings.Join(mismatches, "\n"))
		}
	}

	g.Trace("insert target fields: " + strings.Join(newCols.Names(), ", "))

	return
}

// InsertStream inserts a stream into a table
func (conn *BaseConn) InsertStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	count, err = InsertStream(conn.Self(), nil, tableFName, ds)
	if err != nil {
		err = g.Error(err, "Could not insert into %s", tableFName)
	}
	return
}

// InsertBatchStream inserts a stream into a table in batch
func (conn *BaseConn) InsertBatchStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	count, err = InsertBatchStream(conn.Self(), conn.tx, tableFName, ds)
	if err != nil {
		err = g.Error(err, "Could not batch insert into %s", tableFName)
	}
	return
}

// bindVar return proper bind var according to https://jmoiron.github.io/sqlx/#bindvars
func (conn *BaseConn) bindVar(i int, field string, n int, c int) string {
	return g.R(
		conn.template.Variable["bind_string"],
		"i", cast.ToString(i),
		"field", field,
		"n", cast.ToString(n),
		"c", cast.ToString(c),
	)
}

// Unquote removes quotes to the field name
func (conn *BaseConn) Unquote(field string) string {
	return conn.Template().Unquote(field)
}

// Quote adds quotes to the field name
func (conn *BaseConn) Quote(field string) string {
	return conn.Template().Quote(field)
}

// GenerateInsertStatement returns the proper INSERT statement
func (conn *BaseConn) GenerateInsertStatement(tableName string, cols iop.Columns, numRows int) string {

	fields := cols.Names()
	values := make([]string, len(fields))
	qFields := make([]string, len(fields)) // quoted fields

	valuesStr := ""
	c := 0
	for n := 0; n < numRows; n++ {
		for i, field := range fields {
			c++
			values[i] = conn.bindVar(i+1, field, n, c)
			qFields[i] = conn.Template().Quote(field)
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

// GetNativeType returns the native column type from generic
func (conn *BaseConn) GetNativeType(col iop.Column) (nativeType string, err error) {
	var ct iop.ColumnTyping
	if val := conn.GetProp("column_typing"); val != "" {
		g.Unmarshal(val, &ct)
	}
	return col.GetNativeType(conn.Self().GetType(), ct)
}

// GenerateDDL generate a DDL based on a dataset
func (conn *BaseConn) GenerateDDL(table Table, data iop.Dataset, temporary bool) (ddl string, err error) {

	if !data.Inferred || data.SafeInference {
		if len(data.Columns) > 0 && data.Columns[0].Stats.TotalCnt == 0 && data.Columns[0].Type == "" {
			g.Warn("Generating DDL from 0 rows. Will use string for unknown types.")
		}
		data.InferColumnTypes()
	}
	columnsDDL := []string{}
	columns := data.Columns

	// re-order columns for starrocks (keys first)
	if g.In(conn.Self().GetType(), dbio.TypeDbStarRocks) {
		orderedColumns := iop.Columns{}

		for _, col := range columns {
			if col.IsKeyType(iop.PrimaryKey) || col.IsKeyType(iop.DuplicateKey) || col.IsKeyType(iop.HashKey) || col.IsKeyType(iop.AggregateKey) || col.IsKeyType(iop.UniqueKey) {
				orderedColumns = append(orderedColumns, col)
			}
		}

		for _, col := range columns {
			if !g.In(col.Name, orderedColumns.Names()...) {
				orderedColumns = append(orderedColumns, col)
			}
		}

		columns = orderedColumns
	}

	// if temporary, and SQL Server, set factor for nvarchar
	if temporary && conn.Self().GetType().IsSQLServer() {
		// modify column typing to increase factor for temp table
		// see https://github.com/slingdata-io/sling-cli/issues/554
		origColTyping := conn.GetProp("column_typing")
		defer func() {
			conn.SetProp("column_typing", origColTyping) // set back after DDL generation
		}()

		var ct iop.ColumnTyping
		if origColTyping != "" {
			g.Unmarshal(origColTyping, &ct)
		}

		cts := ct.String
		if cts == nil {
			cts = &iop.StringColumnTyping{}
		}
		if cts.LengthFactor < 2 {
			cts.LengthFactor = 2 // set to allow buffer for replacement
			cts.MinLength = 50   // set to allow buffer for replacement
			cts.Note = "for temporary table buffer"
		}
		ct.String = cts

		// marshal for DDL generation
		conn.SetProp("column_typing", g.Marshal(ct))
	}

	sm := NewSchemaMigrator(nil)

	for _, col := range columns {
		// Databricks accepts identity only on BIGINT. Keys also become BIGINT,
		// because a foreign key needs the same type as the referenced column.
		if conn.Self().GetType() == dbio.TypeDbDatabricks && !temporary && col.Type.IsInteger() &&
			sm.IsEnabled() && sm.HasAutoIncrementEnabled() &&
			(col.IsAutoIncrement() || col.IsPrimaryKey() || col.Metadata[iop.ColMetaForeignKey.String()] != "") {
			col.Type = iop.BigIntType
		}

		// convert from general type to native type
		nativeType, err := conn.Self().GetNativeType(col)
		if err != nil {
			return "", g.Error(err, "no native mapping")
		}

		if !data.NoDebug {
			g.Trace("%s - %s %s", col.Name, col.Type, g.Marshal(col.Stats))
		}

		columnDDL := conn.Template().Quote(col.Name) + " " + nativeType

		// explicit DDL declared via the columns: modifier DSL applies at CREATE
		// time regardless of schema-migration
		colExplicit := col.IsDDLExplicit() && !temporary

		// NOT NULL for non-nullable columns (schema-migration nullable gate OR explicit modifier).
		dialectNoNotNull := g.In(conn.Self().GetType(), dbio.TypeDbClickhouse, dbio.TypeDbProton)
		notNull := !temporary && !col.IsNullable() && !dialectNoNotNull && (sm.HasNullableEnabled() || colExplicit)

		// StarRocks requires NOT NULL before AUTO_INCREMENT and DEFAULT
		notNullFirst := conn.Self().GetType() == dbio.TypeDbStarRocks
		if notNull && notNullFirst {
			columnDDL += " NOT NULL"
		}

		// Add schema migration attributes when enabled and not temporary
		if sm.IsEnabled() && !temporary {
			// Auto-increment (before NOT NULL)
			if sm.HasAutoIncrementEnabled() && col.IsAutoIncrement() {
				autoIncSyntax := sm.GetAutoIncrementSyntax(conn.Self(), col)
				if autoIncSyntax != "" {
					columnDDL += " " + autoIncSyntax
				}
			}

			// DEFAULT value (skip for auto-increment columns)
			if sm.HasDefaultValueEnabled() && !col.IsAutoIncrement() {
				if defaultVal := col.GetDefaultValue(); defaultVal != "" {
					// Translate from general to native form (pass column type for context-aware translation)
					nativeDefault := sm.TranslateDefaultFromGeneral(conn.Self(), defaultVal, col.Type)
					if nativeDefault != "" {
						columnDDL += " DEFAULT " + nativeDefault
					}
				}
			}
		}

		if notNull && !notNullFirst {
			columnDDL += " NOT NULL"
		}

		// UNIQUE column constraint (explicit modifier, or schema-migration unique gate)
		dialectNoUnique := g.In(conn.Self().GetType(), dbio.TypeDbStarRocks)
		if !temporary && col.HasUniqueConstraint() && !dialectNoUnique && (colExplicit || sm.HasUniqueEnabled()) {
			columnDDL += " UNIQUE"
		}

		columnsDDL = append(columnsDDL, columnDDL)
	}

	// Add PRIMARY KEY constraint for columns marked as primary key (when not temporary)
	if !temporary {
		var pkCols []string
		// explicit PK via columns: DSL applies regardless of schema-migration
		hasExplicitPK := false
		for _, col := range columns {
			if col.IsPrimaryKey() && col.IsDDLExplicit() {
				hasExplicitPK = true
				break
			}
		}

		if sm.HasPrimaryKeyEnabled() || sm.HasForeignKeyEnabled() || hasExplicitPK {
			isMySQLLike := conn.Self().GetType().IsMySQLLike()
			for _, col := range columns {
				if col.IsPrimaryKey() {
					// MySQL/MariaDB cannot use BLOB/TEXT columns in a key specification without
					// a key length prefix, which would cause:
					//   Error 1170: BLOB/TEXT column used in key specification without a key length
					// This happens when the source PK column maps to 'text' type with no precision
					// (e.g., PostgreSQL TEXT, MSSQL NVARCHAR(MAX)) -> MySQL mediumtext.
					if isMySQLLike && col.Type == iop.TextType {
						if nativeType, err := conn.Self().GetNativeType(col); err == nil {
							lowerNative := strings.ToLower(nativeType)
							if strings.Contains(lowerNative, "text") || strings.Contains(lowerNative, "blob") {
								return "", g.Error("cannot add PRIMARY KEY on column %q: MySQL/MariaDB cannot index a TEXT/BLOB column (%s) without a key length prefix. Consider using a VARCHAR column on the source for primary key columns.", col.Name, nativeType)
							}
						}
					}
					pkCols = append(pkCols, conn.Template().Quote(col.Name))
				}
			}
		}

		// MySQL/MariaDB require AUTO_INCREMENT columns to be a key.
		// If no PK was found from source metadata, synthesize one from the AUTO_INCREMENT
		// column to avoid:
		//   Error 1075: there can be only one auto column and it must be defined as a key
		if len(pkCols) == 0 && sm.HasAutoIncrementEnabled() &&
			conn.Self().GetType().IsMySQLLike() {
			for _, col := range columns {
				if col.IsAutoIncrement() {
					pkCols = append(pkCols, conn.Template().Quote(col.Name))
					break // only one AUTO_INCREMENT column is allowed in MySQL
				}
			}
		}

		// StarRocks declares keys after the column list (see StarRocksConn.GenerateDDL)
		if len(pkCols) > 0 && conn.Self().GetType() != dbio.TypeDbStarRocks {
			pkConstraint := g.F("PRIMARY KEY (%s)", strings.Join(pkCols, ", "))
			// BigQuery requires NOT ENFORCED for primary keys
			if conn.Self().GetType() == dbio.TypeDbBigQuery {
				pkConstraint += " NOT ENFORCED"
			}
			columnsDDL = append(columnsDDL, pkConstraint)
		}
	}

	createTemplate := conn.template.Core["create_table"]
	if ctt := conn.template.Core["create_temporary_table"]; ctt != "" && temporary {
		createTemplate = ctt
	}

	if table.DDL != "" {
		createTemplate = table.DDL
	}

	// For Oracle, the create_table template uses EXECUTE IMMEDIATE '...',
	// so single quotes in column definitions need to be escaped as ''
	colTypesStr := strings.Join(columnsDDL, ",\n  ")
	if conn.Self().GetType() == dbio.TypeDbOracle && strings.Contains(createTemplate, "EXECUTE IMMEDIATE") {
		colTypesStr = strings.ReplaceAll(colTypesStr, "'", "''")
	}

	ddl = g.R(
		createTemplate,
		"table", table.FullName(),
		"col_types", colTypesStr,
	)

	partitionBy := ""
	if keys, ok := table.Keys[iop.PartitionKey]; ok {
		// allow custom SQL expression for partitioning
		partitionBy = g.F("partition by %s", strings.Join(keys, ", "))
	} else if keyCols := data.Columns.GetKeys(iop.PartitionKey); len(keyCols) > 0 {
		colNames := conn.Template().QuoteNames(keyCols.Names()...)
		partitionBy = g.F("partition by %s", strings.Join(colNames, ", "))
	}
	ddl = strings.ReplaceAll(ddl, "{partition_by}", partitionBy)

	clusterBy := ""
	if keyCols := data.Columns.GetKeys(iop.ClusterKey); len(keyCols) > 0 {
		colNames := conn.Template().QuoteNames(keyCols.Names()...)
		clusterBy = g.F("cluster by %s", strings.Join(colNames, ", "))
	}
	ddl = strings.ReplaceAll(ddl, "{cluster_by}", clusterBy)

	distKey := ""
	if keyCols := data.Columns.GetKeys(iop.DistributionKey); len(keyCols) > 0 {
		colNames := conn.Template().QuoteNames(keyCols.Names()...)
		distKey = g.F("distkey(%s)", strings.Join(colNames, ", "))
	}
	ddl = strings.ReplaceAll(ddl, "{dist_key}", distKey)

	sortKey := ""
	if keyCols := data.Columns.GetKeys(iop.SortKey); len(keyCols) > 0 {
		colNames := conn.Template().QuoteNames(keyCols.Names()...)
		sortKey = g.F("compound sortkey(%s)", strings.Join(colNames, ", "))
	}
	ddl = strings.ReplaceAll(ddl, "{sort_key}", sortKey)

	return ddl, nil
}

// BulkImportFlow imports the streams rows in bulk concurrently using channels
func (conn *BaseConn) BulkImportFlow(tableFName string, df *iop.Dataflow) (count uint64, err error) {
	defer df.CleanUp()

	// g.Trace("BulkImportFlow not implemented for %s", conn.GetType())
	df.Context.SetConcurrencyLimit(conn.Context().Wg.Limit)
	// df.Context.SetConcurrencyLimit(1) // safer for now, fails with too many files

	doImport := func(tableFName string, ds *iop.Datastream) {
		defer df.Context.Wg.Write.Done()

		// cast bool columns (mysql, sqlite)
		// ds = conn.castDsBoolColumns(ds)

		var cnt uint64
		if conn.GetProp("use_bulk") == "false" {
			cnt, err = conn.Self().InsertBatchStream(tableFName, ds)
		} else if conn.UseADBC() {
			cnt, err = conn.BulkImportStream(tableFName, ds)
		} else {
			cnt, err = conn.Self().BulkImportStream(tableFName, ds)
		}
		count += cnt
		if err != nil {
			df.Context.CaptureErr(g.Error(err, "could not bulk import"))
		} else if err = ds.Err(); err != nil {
			df.Context.CaptureErr(g.Error(err, "could not bulk import"))
		} else if unread := ds.UnreadRows(); unread > 0 {
			err = g.Error("the load into %s read %d of the %d rows of the stream", tableFName, ds.Count, ds.Count+unread)
			df.Context.CaptureErr(err)
		}
	}

	// concurrent imports does not work very well
	for ds := range df.StreamCh {
		df.Context.Wg.Write.Add()
		doImport(tableFName, ds)
	}

	// safer for now, fails with too many files
	// df.Context.Wg.Write.Add()
	// doImport(tableFName, iop.MergeDataflow(df))

	df.Context.Wg.Write.Wait()

	return count, df.Err()
}

// BulkExportFlow creates a dataflow from a sql query
func (conn *BaseConn) BulkExportFlow(table Table) (df *iop.Dataflow, err error) {

	g.Trace("BulkExportFlow not implemented for %s", conn.GetType())
	if UseBulkExportFlowCSV {
		return conn.BulkExportFlowCSV(table)
	}

	df = iop.NewDataflowContext(conn.Context().Ctx)

	dsCh := make(chan *iop.Datastream)

	go func() {
		defer close(dsCh)
		dss := []*iop.Datastream{}
		for _, table := range []Table{table} {
			ds, err := conn.Self().BulkExportStream(table)
			if err != nil {
				df.Context.CaptureErr(g.Error(err, "Error running query"))
				return
			}
			// split the ds into multiple streams (output will not be in order)
			dss = append(dss, ds.Split()...)
		}

		for _, ds := range dss {
			dsCh <- ds
		}

	}()

	go df.PushStreamChan(dsCh)

	// wait for first ds to start streaming.
	// columns need to be populated
	err = df.WaitReady()
	if err != nil {
		return df, g.Error(err)
	}

	return df, nil
}

// BulkExportFlowCSV creates a dataflow from a sql query, using CSVs
func (conn *BaseConn) BulkExportFlowCSV(table Table) (df *iop.Dataflow, err error) {

	columns, err := conn.Self().GetSQLColumns(table)
	if err != nil {
		err = g.Error(err, "Could not get columns.")
		return
	}

	exportCtx := g.NewContext(conn.Context().Ctx)
	df = iop.NewDataflowContext(exportCtx.Ctx)
	dsCh := make(chan *iop.Datastream)

	unload := func(table Table, pathPart string) {
		defer df.Context.Wg.Read.Done()
		defer close(dsCh)
		fileReadyChn := make(chan filesys.FileReady, 10000)
		ds, err := conn.Self().BulkExportStream(table)
		if err != nil {
			df.Context.CaptureErr(g.Error(err, "Error running query"))
			df.Context.Cancel()
			return
		}

		fs, err := filesys.NewFileSysClient(dbio.TypeFileLocal, conn.PropArr()...)
		if err != nil {
			exportCtx.CaptureErr(g.Error(err, "Unable to create Local file sys Client"))
			ds.Context.Cancel()
			return
		}

		sqlDf, err := iop.MakeDataFlow(ds)
		if err != nil {
			exportCtx.CaptureErr(g.Error(err, "Unable to create data flow"))
			ds.Context.Cancel()
			return
		}

		go func() {
			_, err := fs.Self().WriteDataflowReady(sqlDf, pathPart, fileReadyChn, iop.DefaultStreamConfig())
			if err != nil {
				exportCtx.CaptureErr(g.Error(err, "Unable to write to file: "+pathPart))
				ds.Context.Cancel()
				return
			}
		}()

		for file := range fileReadyChn {
			// when the file is ready, push to dataflow
			nDs, err := iop.ReadCsvStream(file.Node.Path())
			if err != nil {
				exportCtx.CaptureErr(g.Error(err, "Unable to read stream: "+file.Node.Path()))
				ds.Context.Cancel()
				df.Context.Cancel()
				return
			}
			nDs.Defer(func() { env.RemoveAllLocalTempFile(file.Node.Path()) })
			dsCh <- nDs
		}
	}

	folderPath := path.Join(env.GetTempFolder(), "sling", "stream", string(conn.GetType()), g.NowFileStr())

	go func() {
		defer df.Close()
		for i, table := range []Table{table} {
			pathPart := fmt.Sprintf("%s/sql%02d", folderPath, i+1)
			df.Context.Wg.Read.Add()
			go unload(table, pathPart)
		}

		// wait until all nDs are pushed to close
		df.Context.Wg.Read.Wait()
	}()

	go df.PushStreamChan(dsCh)

	// wait for first ds to start streaming.
	err = df.WaitReady()
	if err != nil {
		return df, g.Error(err)
	}

	df.AddColumns(columns, true) // overwrite types so we don't need to infer
	df.Inferred = true

	return
}

// MergeStrategy is for incremental loading
type MergeStrategy string

const (
	MergeStrategyNone              MergeStrategy = ""
	MergeStrategyInsert            MergeStrategy = "insert"
	MergeStrategyUpdate            MergeStrategy = "update"
	MergeStrategyUpdateInsert      MergeStrategy = "update_insert"
	MergeStrategyDeleteInsert      MergeStrategy = "delete_insert"
	MergeStrategyHistoryInsert     MergeStrategy = "history_insert"
	MergeStrategyChangeCapture     MergeStrategy = "change_capture"
	MergeStrategyChangeCaptureSoft MergeStrategy = "change_capture_soft"
)

// Merge inserts / updates from a srcTable into a target table.
// Assuming the srcTable has some or all of the tgtTable fields with matching types
// This is a backward-compatible wrapper that calls MergeWithStrategy with nil strategy
func (conn *BaseConn) Merge(srcTable string, tgtTable string, primKeys []string) (rowAffCnt int64, err error) {
	return conn.MergeWithStrategy(srcTable, tgtTable, primKeys, nil)
}

// MergeWithStrategy inserts / updates from a srcTable into a target table using the specified strategy.
// If strategy is nil, uses the database's default merge strategy from templates.
func (conn *BaseConn) MergeWithStrategy(srcTable string, tgtTable string, primKeys []string, strategy *MergeStrategy) (rowAffCnt int64, err error) {
	var cnt int64
	if conn.tx != nil {
		cnt, err = MergeWithStrategy(conn.Self(), conn.tx, srcTable, tgtTable, primKeys, strategy)
	} else {
		cnt, err = MergeWithStrategy(conn.Self(), nil, srcTable, tgtTable, primKeys, strategy)
	}
	if err != nil {
		err = g.Error(err, "could not merge")
	}
	return cast.ToInt64(cnt), err
}

// SwapTable swaps two table
func (conn *BaseConn) SwapTable(srcTable string, tgtTable string) (err error) {

	tgtTableTemp := tgtTable + "_tmp" + g.RandString(g.AlphaRunesLower, 2)
	conn.DropTable(tgtTableTemp)

	sql := g.R(
		conn.GetTemplateValue("core.rename_table"),
		"table", tgtTable,
		"new_table", tgtTableTemp,
	)
	_, err = conn.Exec(sql)
	if err != nil {
		return g.Error(err, "could not rename table "+tgtTable)
	}

	sql = g.R(
		conn.GetTemplateValue("core.rename_table"),
		"table", srcTable,
		"new_table", tgtTable,
	)
	_, err = conn.Exec(sql)
	if err != nil {
		return g.Error(err, "could not rename table "+srcTable)
	}

	sql = g.R(
		conn.GetTemplateValue("core.rename_table"),
		"table", tgtTableTemp,
		"new_table", srcTable,
	)
	_, err = conn.Exec(sql)
	if err != nil {
		return g.Error(err, "could not rename table "+tgtTableTemp)
	}

	return
}

// GenerateMergeSQL returns a sql for upsert using the database's default strategy.
// This is a backward-compatible wrapper that calls GenerateMergeSQLWithStrategy with nil strategy.
func (conn *BaseConn) GenerateMergeSQL(srcTable string, tgtTable string, pkFields []string) (sql string, err error) {
	return conn.Self().GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, nil)
}

// GenerateMergeSQLWithStrategy returns a sql for merge using the specified strategy.
// If strategy is nil, uses the database's default merge strategy from templates.
func (conn *BaseConn) GenerateMergeSQLWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (sql string, err error) {

	mc, err := conn.Self().GenerateMergeConfigWithStrategy(srcTable, tgtTable, pkFields, strategy)
	if err != nil {
		err = g.Error(err, "could not generate merge variables")
		return
	}

	sql = g.R(
		mc.Template,
		"src_table", srcTable,
		"tgt_table", tgtTable,
		"src_tgt_pk_equal", mc.Map["src_tgt_pk_equal"],
		"src_tgt_pk_equal_tbl", mc.Map["src_tgt_pk_equal_tbl"],
		"src_upd_pk_equal", strings.ReplaceAll(mc.Map["src_tgt_pk_equal"], "tgt.", "upd."),
		"src_del_pk_equal", strings.ReplaceAll(mc.Map["src_tgt_pk_equal"], "tgt.", "del."),
		"pk_fields", mc.Map["pk_fields"],
		"src_pk_fields", mc.Map["src_pk_fields"],
		"src_pk_fields_casted", mc.Map["src_pk_fields_casted"],
		"tgt_pk_fields", mc.Map["tgt_pk_fields"],
		"set_fields", mc.Map["set_fields"],
		"set_fields_casted", mc.Map["set_fields_casted"],
		"set_fields_excluded", mc.Map["set_fields_excluded"],
		"set_fields_values", mc.Map["set_fields_values"],
		"insert_fields", mc.Map["insert_fields"],
		"src_insert_fields", mc.Map["src_insert_fields"],
		"src_insert_fields_casted", mc.Map["src_insert_fields_casted"],
		"src_fields", mc.Map["src_fields"],
		"tgt_fields", mc.Map["tgt_fields"],
		"placeholder_fields", mc.Map["placeholder_fields"],
	)

	return
}

type MergeConfig struct {
	Strategy MergeStrategy
	Template string
	Map      map[string]string
}

func (mc MergeConfig) TemplatePath() string {
	return g.F("core.merge_%s", mc.Strategy)
}

// GenerateMergeConfig returns the merge config using the database's default strategy.
// This is a backward-compatible wrapper that calls GenerateMergeConfigWithStrategy with nil strategy.
func (conn *BaseConn) GenerateMergeConfig(srcTable string, tgtTable string, pkFields []string) (mc MergeConfig, err error) {
	return conn.Self().GenerateMergeConfigWithStrategy(srcTable, tgtTable, pkFields, nil)
}

// GenerateMergeConfigWithStrategy returns the merge config using the specified strategy.
// If strategy is nil, uses the database's default merge strategy from templates.
func (conn *BaseConn) GenerateMergeConfigWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (mc MergeConfig, err error) {

	srcColumns, err := conn.GetColumns(srcTable)
	if err != nil {
		err = g.Error(err, "could not get columns for "+srcTable)
		return
	}
	tgtColumns, err := conn.GetColumns(tgtTable)
	if err != nil {
		err = g.Error(err, "could not get column list")
		return
	}

	pkCols, err := conn.ValidateColumnNames(tgtColumns, pkFields)
	if err != nil {
		err = g.Error(err, "PK columns mismatch")
		return
	}

	var pkEqualFields, srcPkFields, srcPkFieldsCasted, tgtPkFields []string
	pkFields = conn.Template().QuoteNames(pkCols.Names()...)
	pkFieldMap := map[string]string{}
	for _, pkField := range pkCols.Names() {
		// don't normalize, use raw name
		srcCol := srcColumns.GetColumn(pkField)
		tgtCol := tgtColumns.GetColumn(pkField)
		if srcCol == nil {
			return mc, g.Error("did not find source PK column: %s (has %s)", pkField, g.Marshal(srcColumns.Names()))
		}
		if tgtCol == nil {
			return mc, g.Error("did not find target PK column: %s (has %s)", pkField, g.Marshal(tgtColumns.Names()))
		}
		srcField := conn.Quote(srcCol.Name)
		tgtField := conn.Quote(tgtCol.Name)

		srcPkFields = append(srcPkFields, srcField)
		tgtPkFields = append(tgtPkFields, tgtField)

		// cast src PK to target type when types differ (e.g. CDC staging writes text, target has bigint)
		srcPkExpr := g.F("src.%s", srcField)
		srcPkFieldCasted := srcField
		if !strings.EqualFold(srcCol.DbType, tgtCol.DbType) {
			castedExpr := conn.Self().CastColumnForSelect(*srcCol, *tgtCol)
			quotedName := conn.Template().Quote(srcCol.Name)
			if !strings.EqualFold(castedExpr, quotedName) {
				srcPkExpr = strings.ReplaceAll(castedExpr, quotedName, g.F("src.%s", srcField))
				// unaliased form, for a subquery that selects straight from {src_table}
				srcPkFieldCasted = castedExpr
			}
		}
		srcPkFieldsCasted = append(srcPkFieldsCasted, srcPkFieldCasted)
		pkEqualField := g.F("%s = tgt.%s", srcPkExpr, tgtField)
		pkEqualFields = append(pkEqualFields, pkEqualField)
		pkFieldMap[pkField] = ""
	}

	tgtCols, err := conn.ValidateColumnNames(tgtColumns, srcColumns.Names())
	if err != nil {
		err = g.Error(err, "columns mismatch")
		return
	}

	tgtFields := conn.Template().QuoteNames(tgtCols.Names()...)
	setFields := []string{}
	setFieldsAll := []string{}
	setFieldsValues := []string{} // VALUES() style for MySQL ON DUPLICATE KEY UPDATE
	insertFields := []string{}
	placeholderFields := []string{}
	srcInsertFields := []string{}
	// used when `src` is a derived table already projecting {src_fields} (cast applied there).
	// re-casting those columns would apply the cast twice.
	setFieldsCasted := []string{}
	setFieldsAllCasted := []string{}
	srcInsertFieldsCasted := []string{}
	for _, tgtColName := range tgtCols.Names() {
		srcCol := g.PtrVal(srcColumns.GetColumn(tgtColName)) // should be found
		tgtCol := tgtColumns.GetColumn(tgtColName)
		if tgtCol == nil {
			return mc, g.Error("did not find target column: %s (has %s)", tgtColName, g.Marshal(tgtColumns.Names()))
		}

		// don't normalize, use raw name
		srcColNameQ := conn.Quote(srcCol.Name)
		tgtColNameQ := conn.Quote(tgtCol.Name)

		colExpr := conn.Self().CastColumnForSelect(srcCol, *tgtCol)

		insertFields = append(insertFields, tgtColNameQ)

		phExpr := strings.ReplaceAll(colExpr, srcColNameQ, g.F("ph.%s", srcColNameQ))
		placeholderFields = append(placeholderFields, phExpr)

		srcExpr := strings.ReplaceAll(colExpr, srcColNameQ, g.F("src.%s", srcColNameQ))
		srcInsertFields = append(srcInsertFields, srcExpr)

		// derived-table variant: column is already cast by {src_fields}
		srcColRef := g.F("src.%s", srcColNameQ)
		srcInsertFieldsCasted = append(srcInsertFieldsCasted, srcColRef)

		setSrcExpr := strings.ReplaceAll(colExpr, srcColNameQ, g.F("src.%s", srcColNameQ))

		setSrcExprCasted := srcColRef

		// set sync operation to `U` for update, except for CDC which preserves the original op
		if strings.EqualFold(tgtCol.Name, env.ReservedFields.SyncedOp) {
			if !g.In(g.PtrVal(strategy), MergeStrategyChangeCapture, MergeStrategyChangeCaptureSoft) {
				setSrcExpr = "'U'"
				setSrcExprCasted = "'U'"
			}
		}

		setField := g.F("%s = %s", tgtColNameQ, setSrcExpr)
		setFieldCasted := g.F("%s = %s", tgtColNameQ, setSrcExprCasted)
		setFieldsAll = append(setFieldsAll, setField)
		setFieldsAllCasted = append(setFieldsAllCasted, setFieldCasted)
		if _, ok := pkFieldMap[tgtCol.Name]; !ok {
			// is not a pk field
			setFields = append(setFields, setField)
			setFieldsCasted = append(setFieldsCasted, setFieldCasted)
			setFieldsValues = append(setFieldsValues, g.F("%s = VALUES(%s)", tgtColNameQ, tgtColNameQ))
		}
	}

	// if PK is all the available columns
	if len(setFields) == 0 && len(setFieldsAll) > 0 {
		setFields = setFieldsAll
		setFieldsCasted = setFieldsAllCasted
		// rebuild VALUES-style fields for all columns
		setFieldsValues = setFieldsValues[:0]
		for _, tgtColName := range tgtCols.Names() {
			tgtColNameQ := conn.Quote(tgtColName)
			setFieldsValues = append(setFieldsValues, g.F("%s = VALUES(%s)", tgtColNameQ, tgtColNameQ))
		}
	}

	// cast into the correct type
	srcFields := conn.Self().CastColumnsForSelect(srcColumns, tgtColumns)

	// a row from the source is not deleted: clear a soft-delete mark (delete_missing: soft).
	// Use a literal NULL, not src.col: some databases type a NULL in a derived table as text.
	deletedAt := env.ReservedFields.DeletedAt
	if deletedAt != env.ReservedFields.SyncedAt && srcColumns.GetColumn(deletedAt) == nil {
		if col := tgtColumns.GetColumn(deletedAt); col != nil {
			colQ := conn.Quote(col.Name)
			tgtFields = append(tgtFields, colQ)
			insertFields = append(insertFields, colQ)
			srcFields = append(srcFields, "NULL as "+colQ)
			srcInsertFields = append(srcInsertFields, "NULL")
			srcInsertFieldsCasted = append(srcInsertFieldsCasted, "NULL")
			placeholderFields = append(placeholderFields, "NULL")
			setFields = append(setFields, colQ+" = NULL")
			setFieldsCasted = append(setFieldsCasted, colQ+" = NULL")
			setFieldsValues = append(setFieldsValues, colQ+" = NULL")
		}
	}

	// Determine the merge strategy: use provided strategy if not nil, otherwise use database default
	var mergeStrategy MergeStrategy
	if strategy != nil {
		mergeStrategy = *strategy
	} else {
		mergeStrategy = MergeStrategy(conn.GetTemplateValue("variable.default_merge_strategy"))
	}

	// For SQLite ON CONFLICT syntax, we need "excluded." prefix instead of "src."
	setFieldsExcluded := strings.ReplaceAll(strings.Join(setFields, ", "), "src.", "excluded.")

	mc = MergeConfig{
		Strategy: mergeStrategy,
		Template: "",
		Map: map[string]string{
			"src_tgt_pk_equal":     strings.Join(pkEqualFields, " and "),
			"src_upd_pk_equal":     strings.ReplaceAll(strings.Join(pkEqualFields, ", "), "tgt.", "upd."),
			"src_del_pk_equal":     strings.ReplaceAll(strings.Join(pkEqualFields, ", "), "tgt.", "del."),
			"src_tgt_pk_equal_tbl": strings.ReplaceAll(strings.Join(pkEqualFields, " and "), "tgt.", tgtTable+"."),
			"src_fields":           strings.Join(srcFields, ", "),
			"tgt_fields":           strings.Join(tgtFields, ", "),
			"insert_fields":        strings.Join(insertFields, ", "),
			"src_insert_fields":    strings.Join(srcInsertFields, ", "),
			"pk_fields":            strings.Join(pkFields, ", "),
			"src_pk_fields":        strings.Join(srcPkFields, ", "),
			"src_pk_fields_casted": strings.Join(srcPkFieldsCasted, ", "),
			"tgt_pk_fields":        strings.Join(tgtPkFields, ", "),
			"set_fields":           strings.Join(setFields, ", "),
			// for templates where `src` is a derived table already projecting {src_fields}
			"set_fields_casted":        strings.Join(setFieldsCasted, ", "),
			"src_insert_fields_casted": strings.Join(srcInsertFieldsCasted, ", "),
			"set_fields_excluded":      setFieldsExcluded,
			"set_fields_values":        strings.Join(setFieldsValues, ", "),
			"placeholder_fields":       strings.Join(placeholderFields, ", "),
		},
	}

	switch mc.Strategy {
	case MergeStrategyInsert, MergeStrategyUpdate, MergeStrategyUpdateInsert, MergeStrategyDeleteInsert, MergeStrategyChangeCapture, MergeStrategyChangeCaptureSoft:
	case MergeStrategyNone:
		return mc, g.Error("no default merge strategy specified for %s", conn.GetType())
	default:
		return mc, g.Error("invalid merge strategy %s", mc.Strategy)
	}

	mc.Template = conn.GetTemplateValue(mc.TemplatePath())

	if mc.Template == "" {
		supported := getSupportedMergeStrategiesFromTemplates(conn)
		return mc, g.Error("merge strategy `%s` not supported for %s (supported: %s)", mc.Strategy, conn.GetType(), strings.Join(supported, ", "))
	}

	return
}

// GenerateMergeExpressions returns a map with needed expressions
func (conn *BaseConn) GenerateMergeExpressions(srcTable string, tgtTable string, pkFields []string) (upsertMap map[string]string, err error) {
	mc, err := conn.GenerateMergeConfig(srcTable, tgtTable, pkFields)
	if err != nil {
		return nil, err
	}
	return mc.Map, nil
}

// getSupportedMergeStrategiesFromTemplates returns the list of merge strategies supported by a database
// by checking which core.merge_* templates are defined (non-empty).
// YAML `null` values become empty strings, so empty template = not supported.
func getSupportedMergeStrategiesFromTemplates(conn Connection) []string {
	strategies := []string{}

	allStrategies := []MergeStrategy{
		MergeStrategyInsert,
		MergeStrategyUpdate,
		MergeStrategyUpdateInsert,
		MergeStrategyDeleteInsert,
		MergeStrategyChangeCapture,
		MergeStrategyChangeCaptureSoft,
	}

	for _, s := range allStrategies {
		templatePath := g.F("core.merge_%s", s)
		if template := conn.GetTemplateValue(templatePath); template != "" {
			strategies = append(strategies, string(s))
		}
	}

	return strategies
}

// GetColumnStats analyzes the table and returns the column statistics
func (conn *BaseConn) GetColumnStats(tableName string, fields ...string) (columns iop.Columns, err error) {

	table, err := ParseTableName(tableName, conn.GetType())
	if err != nil {
		return columns, g.Error(err, "could not parse table name")
	}

	tableColumns, err := conn.Self().GetColumns(table.FullName())
	if err != nil {
		err = g.Error(err, "could not obtain columns data")
		return
	}

	generalTypes := map[string]string{}
	statFields := []string{}
	for _, col := range tableColumns {
		generalTypes[strings.ToLower(col.Name)] = string(col.Type)
		statFields = append(statFields, col.Name)
	}

	if len(fields) == 0 {
		fields = statFields
	}

	// run analysis field_stat_len
	m := g.M("table", table.FullName(), "fields", fields)
	data, err := conn.Self().RunAnalysis("field_stat_len", m)
	if err != nil {
		err = g.Error(err, "could not analyze table")
		return
	}

	columns = iop.Columns{}
	for _, rec := range data.Records() {
		colName := cast.ToString(rec["field"])
		column := iop.Column{
			Name: colName,
			Type: iop.ColumnType(generalTypes[strings.ToLower(colName)]),
			Stats: iop.ColumnStats{
				Min:       cast.ToInt64(rec["f_min"]),
				Max:       cast.ToInt64(rec["f_max"]),
				MaxDecLen: cast.ToInt(rec["f_max_dec_len"]),
				MinLen:    cast.ToInt(rec["f_min_len"]),
				MaxLen:    cast.ToInt(rec["f_max_len"]),
				NullCnt:   cast.ToInt64(rec["f_null_cnt"]),
				TotalCnt:  cast.ToInt64(rec["tot_cnt"]),
			},
		}

		if column.Stats.MaxDecLen == 0 {
			column.Stats.MaxDecLen = ddlMinDecScale
		}
		columns = append(columns, column)
	}

	return

}

// GetOptimizeTableStatements analyzes the table and alters the table with
// the columns data type based on its analysis result
// if table is missing, it is created with a new DDl
// Hole in this: will truncate data points, since it is based
// only on new data being inserted... would need a complete
// stats of the target table to properly optimize.
func GetOptimizeTableStatements(conn Connection, table *Table, newColumns iop.Columns, isTemp bool) (ok bool, ddlParts []string, err error) {
	if missing := table.Columns.GetMissing(newColumns...); len(missing) > 0 {
		return false, ddlParts, g.Error("missing columns: %#v\ntable.Columns: %#v\nnewColumns: %#v", missing.Names(), table.Columns.Names(), newColumns.Names())
	} else if g.In(conn.Self().GetType(), dbio.TypeDbSQLite, dbio.TypeDbD1) {
		return false, ddlParts, nil
	}

	newColumnsMap := lo.KeyBy(newColumns, func(c iop.Column) string {
		return strings.ToLower(c.Name)
	})

	var oldCols, colsChanging iop.Columns
	for i, col := range table.Columns {
		newCol, ok := newColumnsMap[strings.ToLower(col.Name)]
		if !ok {
			continue
		}

		needTypeExpansion := false
		if col.Type == newCol.Type {
			// Same general type — check if precision/length needs expanding
			switch {
			case col.IsString() && col.Sourced && newCol.Sourced && col.DbPrecision > 0 && newCol.DbPrecision > 0:
				if newCol.DbPrecision > col.DbPrecision {
					needTypeExpansion = true // source varchar grew, need to expand target
				}
			case col.IsDecimal() && col.Sourced && newCol.Sourced:
				if newCol.DbPrecision > col.DbPrecision || newCol.DbScale > col.DbScale {
					// use max of both for safety
					newCol.DbPrecision = max(col.DbPrecision, newCol.DbPrecision)
					newCol.DbScale = max(col.DbScale, newCol.DbScale)
					needTypeExpansion = true
				}
			}
			if !needTypeExpansion {
				continue
			}
		}

		if !needTypeExpansion {
			switch {
			case col.Type.IsDecimal() && newCol.Type.IsDecimal():
				continue
			case col.Type.IsDatetime() && newCol.Type.IsDatetime():
				newCol.Type = iop.TimestampType
			case col.Type.IsDatetime() && newCol.Type.IsDate():
				newCol.Type = iop.TimestampType
			case col.Type.IsInteger() && newCol.Type.IsDecimal():
				newCol.Type = iop.DecimalType
			case col.Type.IsInteger() && newCol.Type.IsFloat():
				newCol.Type = iop.FloatType
			case col.Type.IsDecimal() && newCol.Type.IsInteger():
				newCol.Type = iop.DecimalType
			case col.Type.IsInteger() && newCol.Type == iop.BigIntType:
				newCol.Type = iop.BigIntType
			case col.Type == iop.BigIntType && newCol.Type.IsInteger():
				newCol.Type = iop.BigIntType
			case col.Type == iop.SmallIntType && newCol.Type == iop.IntegerType:
				newCol.Type = iop.IntegerType
			case col.Type == iop.IntegerType && newCol.Type == iop.SmallIntType:
				newCol.Type = iop.IntegerType
			case col.Type.IsInteger() && newCol.Type.IsBool():
				// integer and bool are compatible when bool_as is integer
				// check if the database stores bools as integers
				if conn.GetTemplateValue("variable.bool_as") == "integer" {
					continue // no change needed, keep integer type
				}
				newCol.Type = iop.StringType // otherwise convert to string
			case col.Type.IsBool() && newCol.Type.IsInteger():
				// bool and integer are compatible when bool_as is integer
				if conn.GetTemplateValue("variable.bool_as") == "integer" {
					continue // no change needed, keep bool type
				}
				newCol.Type = iop.StringType // otherwise convert to string
			case isTemp && col.IsString() && newCol.HasNulls() && (newCol.IsDatetime() || newCol.IsDate() || newCol.IsNumber() || newCol.IsBool()):
				// use new type
			case col.Type == iop.TextType || newCol.Type == iop.TextType:
				newCol.Type = iop.TextType
			default:
				newCol.Type = iop.StringType
			}

			if col.Type == newCol.Type {
				continue
			}
		}

		oldNativeType, err := conn.GetNativeType(col)
		if err != nil {
			return false, ddlParts, g.Error(err, "no native mapping for `%s`", newCol.Type)
		}

		newNativeType, err := conn.GetNativeType(newCol)
		if err != nil {
			return false, ddlParts, g.Error(err, "no native mapping for `%s`", newCol.Type)
		}

		if oldNativeType == newNativeType {
			continue
		}

		g.Debug("optimizing existing '%s' (%s) vs new '%s' (%s) => %s", col.Name, col.Type, newCol.Name, newCol.Type, newNativeType)

		table.Columns[i].Type = newCol.Type
		table.Columns[i].DbPrecision = newCol.DbPrecision
		table.Columns[i].DbScale = newCol.DbScale
		table.Columns[i].DbType = newNativeType
		colsChanging = append(colsChanging, table.Columns[i])
		oldCols = append(oldCols, col)
	}

	if len(colsChanging) == 0 {
		return false, ddlParts, nil
	}

	// if column is part of index, drop it
	for _, index := range table.Indexes(colsChanging) {
		ddlParts = append(ddlParts, index.DropDDL())
	}

	for index, col := range colsChanging {
		// to safely modify the column type
		colNameTemp := g.RandSuffix(col.Name+"_", 3)

		// for starrocks update
		pKey := table.Columns.GetKeys(iop.PrimaryKey).Names()
		if len(pKey) == 0 {
			pKey = table.Columns.GetKeys(iop.UniqueKey).Names()
		}
		if len(pKey) == 0 && g.In(conn.Self().GetType(), dbio.TypeDbStarRocks) {
			err = g.Error("unable to modify starrocks schema without primary key or unique key")
			return
		}
		for i, key := range pKey {
			pKey[i] = conn.Template().Quote(key)
		}

		// add new column with new type
		ddlParts = append(ddlParts, g.R(
			conn.GetTemplateValue("core.add_column"),
			"table", table.FullName(),
			"column", conn.Template().Quote(colNameTemp),
			"type", col.DbType,
		))

		// update set to cast old values
		oldColCasted := conn.Self().CastColumnForSelect(oldCols[index], col)
		if oldColCasted == conn.Template().Quote(col.Name) {
			oldColCasted = g.R(
				conn.GetTemplateValue("function.cast_as"),
				"field", conn.Template().Quote(col.Name),
				"type", col.DbType,
			)
		}

		// for starrocks
		fields := append(table.Columns.Names(), colNameTemp)
		fields = conn.Template().QuoteNames(fields...) // add quotes
		updatedFields := append(
			conn.Template().QuoteNames(table.Columns.Names()...), // add quotes
			oldColCasted)

		ddlParts = append(ddlParts, g.R(
			conn.GetTemplateValue("core.update"),
			"table", table.FullName(),
			"set_fields", g.R(
				"{temp_column} = {old_column_casted}",
				"temp_column", conn.Template().Quote(colNameTemp),
				"old_column_casted", oldColCasted,
			),
			"fields", strings.Join(fields, ", "),
			"updated_fields", strings.Join(updatedFields, ", "),
			"pk_fields_equal", "1=1",
		))

		// drop old column
		ddlParts = append(ddlParts, g.R(
			conn.GetTemplateValue("core.drop_column"),
			"table", table.FullName(),
			"column", conn.Template().Quote(col.Name),
		))

		// rename new column to old name
		tableName := table.FullName()
		oldColName := conn.Template().Quote(colNameTemp)
		newColName := conn.Template().Quote(col.Name)

		if conn.Self().GetType().IsSQLServer() {
			tableName = conn.Unquote(table.FullName())
			oldColName = colNameTemp
			newColName = col.Name
		}

		// for starrocks
		otherNames := lo.Filter(table.Columns.Names(), func(name string, i int) bool {
			return !strings.EqualFold(name, col.Name)
		})
		fields = append(otherNames, col.Name)
		fields = conn.Template().QuoteNames(fields...) // add quotes
		updatedFields = append(otherNames, colNameTemp)
		updatedFields = conn.Template().QuoteNames(updatedFields...) // add quotes

		ddlParts = append(ddlParts, g.R(
			conn.GetTemplateValue("core.rename_column"),
			"table", tableName,
			"column", oldColName,
			"new_column", newColName,
			"new_type", col.DbType,
			"fields", strings.Join(fields, ", "),
			"updated_fields", strings.Join(updatedFields, ", "),
		))
	}

	// re-create index
	for _, index := range table.Indexes(colsChanging) {
		ddlParts = append(ddlParts, index.CreateDDL())
	}

	return true, ddlParts, nil
}

func (conn *BaseConn) OptimizeTable(table *Table, newColumns iop.Columns, isTemp ...bool) (ok bool, err error) {
	IsTemp := false
	if len(isTemp) > 0 {
		IsTemp = isTemp[0]
	}
	ok, ddlParts, err := GetOptimizeTableStatements(conn, table, newColumns, IsTemp)
	if err != nil {
		return ok, err
	}

	_, err = conn.ExecMulti(ddlParts...)
	if err != nil {
		return false, g.Error(err, "could not alter columns on table "+table.FullName())
	}

	return ok, nil
}

// CompareChecksums compares the checksum values from the database side
// to the checkum values from the StreamProcessor
func (conn *BaseConn) CompareChecksums(tableName string, columns iop.Columns) (err error) {

	// recover from panic
	defer func() {
		if r := recover(); r != nil {
			err = g.Error(g.F("panic occurred! %#v\n%s", r, string(debug.Stack())))
		}
	}()

	if g.In(conn.Type, dbio.TypeDbIceberg) {
		g.Warn("cannot compare checksums for %s", conn.GetType())
		return nil
	}

	table, err := ParseTableName(tableName, conn.GetType())
	if err != nil {
		return g.Error(err, "could not parse table name")
	}

	tColumns, err := conn.GetColumns(table.FullName())
	if err != nil {
		err = g.Error(err, "could not get column list")
		return
	}

	// make sure columns exist in table, get common columns into cols
	cols, err := conn.ValidateColumnNames(tColumns, columns.Names())
	if err != nil {
		err = g.Error(err, "columns mismatch")
		return
	}
	fieldsMap := g.ArrMapString(cols.Names(), true)
	g.Debug("comparing checksums %s", g.Marshal(tColumns.Types()))

	exprs := []string{}
	colMap := lo.KeyBy(columns, func(c iop.Column) string { return strings.ToLower(c.Name) })
	colChecksum := map[string]uint64{}
	exprMap := map[string]string{}
	for _, col := range columns {
		colChecksum[strings.ToLower(col.Name)] = col.Stats.Checksum
		if _, ok := fieldsMap[strings.ToLower(col.Name)]; !ok {
			continue // making sure it is a common column
		}

		expr := ""
		switch {
		case col.Type == iop.JsonType:
			expr = conn.GetTemplateValue("function.checksum_json")
		case col.IsString():
			expr = conn.GetTemplateValue("function.checksum_string")
		case col.IsInteger():
			expr = conn.GetTemplateValue("function.checksum_integer")
		case col.IsFloat():
			expr = conn.GetTemplateValue("function.checksum_decimal")
		case col.IsDecimal():
			expr = conn.GetTemplateValue("function.checksum_decimal")
		case col.IsDate():
			expr = conn.GetTemplateValue("function.checksum_date")
			if expr == "" {
				expr = conn.GetTemplateValue("function.checksum_datetime")
			}
		case col.IsDatetime():
			expr = conn.GetTemplateValue("function.checksum_datetime")
		case col.IsBool():
			expr = conn.GetTemplateValue("function.checksum_boolean")
		default:
			expr = "0"
		}
		colName := fieldsMap[strings.ToLower(col.Name)]
		expr = g.R(expr, "field", conn.Template().Quote(cast.ToString(colName)))
		exprs = append(exprs, g.F("sum(%s) as %s", expr, conn.Template().Quote(cast.ToString(colName))))
		exprMap[strings.ToLower(col.Name)] = g.F("sum(%s)", expr)
	}

	sql := g.F(
		"select %s from %s ",
		strings.Join(exprs, ", "),
		tableName,
	)

	data, err := conn.Self().Query(sql)
	if err != nil {
		return g.Error(err, "error running CompareChecksums query")
	} else if len(data.Rows) == 0 {
		return g.Error("error running CompareChecksums query. No Rows returns")
	} else if len(data.Rows[0]) != len(data.Columns) {
		return g.Error("error running CompareChecksums query. Row vs Column size mismatch (%d != %d)", len(data.Rows[0]), len(data.Columns))
	}

	eg := g.ErrorGroup{}
	for i, col := range data.Columns {
		refCol := colMap[strings.ToLower(col.Name)]
		checksum1 := colChecksum[strings.ToLower(col.Name)]
		checksum2, err2 := cast.ToUint64E(data.Rows[0][i])
		if refCol.Stats.TotalCnt == 0 || err2 != nil {
			// skip
		} else if checksum1 != checksum2 {
			if refCol.Type != col.Type {
				// don't compare
			} else if refCol.IsString() && conn.GetType().IsSQLServer() && checksum2 >= checksum1 {
				// datalength can return higher counts since it counts bytes
			} else if refCol.IsDatetime() && conn.GetType() == dbio.TypeDbSQLite && checksum1/1000 == checksum2 {
				// sqlite can only handle timestamps up to milliseconds
			} else if refCol.IsDatetime() && conn.GetType() == dbio.TypeDbD1 && checksum1/1000 == checksum2 {
				// d1 can only handle timestamps up to milliseconds
			} else if refCol.IsInteger() && conn.GetType() == dbio.TypeDbD1 && checksum1 > 4796827514234845000 && checksum1-checksum2 < 500 && checksum1-checksum2 > 0 {
				// some weird sum issue with big numbers in d1
			} else if checksum1 > 1500000000000 && ((checksum2-checksum1) == 1 || (checksum1-checksum2) == 1) {
				// something micro seconds are off by 1 msec
			} else {
				eg.Add(g.Error("checksum failure for %s [%s | %s] (sling-side vs db-side): %d != %d -- (%s)\n%s", col.Name, col.Type, col.DbType, checksum1, checksum2, exprMap[strings.ToLower(col.Name)], g.Marshal(data.Records(true)[0])))
			}
		}
	}

	return eg.Err()
}

// Info returns connection information
func (conn *BaseConn) Info() (ci ConnInfo) {
	U, err := net.NewURL(conn.GetURL())
	if err != nil {
		return
	}

	ci = ConnInfo{
		Host:      U.Hostname(),
		Port:      U.Port(),
		Database:  strings.ReplaceAll(U.Path(), "/", ""),
		User:      U.Username(),
		Password:  U.Password(),
		Schema:    U.GetParam("schema"),
		Warehouse: U.GetParam("warehouse"),
		Role:      U.GetParam("role"),
		URL:       U,
	}
	return
}

func (conn *BaseConn) credsProvided(provider string) bool {
	if provider == "AWS" {
		if conn.GetProp("AWS_SECRET_ACCESS_KEY", "SECRET_ACCESS_KEY") != "" || conn.GetProp("AWS_ACCESS_KEY_ID", "ACCESS_KEY_ID") != "" {
			return true
		}
	}
	if provider == "AZURE" {
		if conn.GetProp("AZURE_ACCOUNT") != "" || conn.GetProp("AZURE_CONTAINER") != "" || (conn.GetProp("AZURE_SAS_SVC_URL") == "" && conn.GetProp("AZURE_CONN_STR") == "") {
			return true
		}
	}
	return false
}

func (conn *BaseConn) makeTlsConfig() (tlsConfig *tls.Config, err error) {
	if val := strings.ToLower(conn.GetProp("tls")); g.In(val, "true", "skip-verify", "custom") {
		tlsConfig = &tls.Config{}
		if val == "skip-verify" {
			tlsConfig.InsecureSkipVerify = true
		}
	}

	// processValue handles files or values
	processValue := func(val string) (string, error) {
		// check if file exists
		if _, err := os.Stat(val); err == nil {
			bytes, err := os.ReadFile(val)
			if err != nil {
				return "", g.Error(err, "Failed to load file: %s", val)
			}
			val = string(bytes)
		}

		// check if it is a pem encoded certificate
		val = strings.TrimSpace(val)
		if strings.HasPrefix(val, "-----BEGIN") {
			return val, nil
		}

		// not a file or pem encoded certificate
		return "", g.Error("invalid certificate value or file path")
	}

	// the legacy keys (cert_file, cert_key_file, cert_ca_file) are files or values too
	var certificate, certificateKey, certificateCA string
	for _, item := range []struct {
		key, legacyKey, name string
		value                *string
	}{
		{"certificate", "cert_file", "client certificate", &certificate},
		{"certificate_key", "cert_key_file", "client certificate key", &certificateKey},
		{"certificate_ca", "cert_ca_file", "CA certificate", &certificateCA},
	} {
		val := conn.GetProp(item.key)
		if val == "" {
			val = conn.GetProp(item.legacyKey)
		}
		if val == "" {
			continue
		}
		if *item.value, err = processValue(val); err != nil {
			return nil, g.Error(err, "Failed to load %s", item.name)
		}
		if conn.GetProp(item.key) != "" {
			conn.SetProp(item.key, *item.value) // overwrite
		}
	}

	if certificateKey != "" && certificate != "" {
		cert, err := tls.X509KeyPair([]byte(certificate), []byte(certificateKey))
		if err != nil {
			return nil, g.Error(err, "Failed to load client certificate")
		}
		if tlsConfig == nil {
			tlsConfig = &tls.Config{}
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	// the CA is used also without a client certificate, but it does not turn on TLS
	if certificateCA != "" && tlsConfig != nil {
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM([]byte(certificateCA)) {
			return nil, g.Error("Failed to parse CA certificate PEM")
		}
	}

	return
}

// settingMppBulkImportFlow sets settings for MPP databases type
// for BulkImportFlow
func settingMppBulkImportFlow(conn Connection, compressor iop.CompressorType) {
	if val := conn.GetProp("FILE_MAX_ROWS"); val == "" {
		conn.SetProp("FILE_MAX_ROWS", "500000")
	}

	if val := conn.GetProp("FILE_MAX_BYTES"); val == "" {
		conn.SetProp("FILE_MAX_BYTES", "50000000")
	}

	compr := strings.ToLower(conn.GetProp("COMPRESSION"))
	if g.In(compr, "", string(iop.AutoCompressorType)) {
		conn.SetProp("COMPRESSION", string(compressor))
	}

	conn.SetProp("PARALLEL", "true")
}

func (conn *BaseConn) AddMissingColumns(table Table, newCols iop.Columns) (ok bool, err error) {
	cols, err := conn.GetColumns(table.FullName())
	if err != nil {
		err = g.Error(err, "could not obtain table columns for adding %s", g.Marshal(newCols.Names()))
		return
	}

	missing := cols.GetMissing(newCols...)

	// generate alter commands
	for _, col := range missing {
		nativeType, err := conn.GetNativeType(col)
		if err != nil {
			return false, g.Error(err, "no native mapping")
		}
		sql := g.R(
			conn.Template().Core["add_column"],
			"table", table.FullName(),
			"column", conn.Template().Quote(col.Name),
			"type", nativeType,
		)

		g.Debug("adding new column: %s", col.Name)
		_, err = conn.Exec(sql)
		if err != nil {
			return false, g.Error(err, "could not add column %s to table %s", col.Name, table.FullName())
		}

		if g.In(conn.GetType(), dbio.TypeDbBigQuery) {
			// avoid rate limit error
			time.Sleep(2 * time.Second)
		}
	}

	return len(missing) > 0, nil
}

// TestPermissions tests the needed permissions in a given connection
func TestPermissions(conn Connection, tableName string) (err error) {

	type testObj struct {
		Title string
		SQL   string
		Skip  []dbio.Type
	}

	col := iop.Column{Name: "col1", Type: "integer"}
	nativeType := conn.Template().GeneralTypeMap[string(col.Type)]

	// drop table if exists
	err = conn.DropTable(tableName)
	if err != nil {
		return g.Error(err, "failed testing permissions: Drop table")
	}

	tests := []testObj{

		// Create table
		{
			Title: "Create a test table",
			SQL: g.R(
				conn.GetTemplateValue("core.create_table"),
				"table", tableName,
				"col_types", col.Name+" "+nativeType,
			),
		},

		// Insert
		{
			Title: "Insert into a test table",
			SQL: g.R(
				conn.GetTemplateValue("core.insert"),
				"table", tableName,
				"fields", col.Name,
				"values", "1",
			),
		},

		// Update
		{
			Title: "Update the test table",
			SQL: g.R(
				conn.GetTemplateValue("core.update"),
				"table", tableName,
				"set_fields", g.F("%s = 2", col.Name),
				"pk_fields_equal", "1=1",
			),
		},

		// Delete
		{
			Title: "Delete from the test table",
			SQL: g.R(
				"delete from {table} where 1=0",
				"table", tableName,
			),
		},

		// Truncate
		{
			Title: "Truncate the test table",
			SQL: g.R(
				conn.GetTemplateValue("core.truncate_table"),
				"table", tableName,
			),
		},

		// Drop table
		{
			Title: "Drop the test table",
			SQL: g.R(
				conn.GetTemplateValue("core.drop_table"),
				"table", tableName,
			),
		},
	}

	for _, test := range tests {
		for _, skipType := range test.Skip {
			if conn.GetType() == skipType {
				continue
			}
		}

		_, err = conn.Exec(test.SQL)
		if err != nil {
			return g.Error(err, "failed testing permissions: %s", test.Title)
		}
	}

	return
}

func CopyFromS3(conn Connection, tableFName, s3Path string) (err error) {
	AwsID := conn.GetProp("AWS_ACCESS_KEY_ID")
	AwsAccessKey := conn.GetProp("AWS_SECRET_ACCESS_KEY")
	if AwsID == "" || AwsAccessKey == "" {
		err = g.Error("Need to set 'AWS_ACCESS_KEY_ID' and 'AWS_SECRET_ACCESS_KEY' to copy to snowflake from S3")
		return
	}

	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return g.Error(err, "could not parse table name")
	}

	sql := g.R(
		conn.Template().Core["copy_from_s3"],
		"table", table.FullName(),
		"s3_path", s3Path,
		"aws_access_key_id", AwsID,
		"aws_secret_access_key", AwsAccessKey,
	)

	g.Debug("copying into %s from s3", conn.GetType())
	g.Debug("url: " + s3Path)
	_, err = conn.Exec(sql)
	if err != nil {
		return g.Error(err, "SQL Error:\n"+env.Clean(conn.Props(), sql))
	}

	return nil
}

func getAzureToken(conn Connection) (azToken string, err error) {
	azSasURL := conn.GetProp("AZURE_SAS_SVC_URL")
	if azSasURL == "" {
		err = g.Error("Need to set 'AZURE_SAS_SVC_URL' to copy to snowflake from azure")
		return
	}

	azSasURLArr := strings.Split(azSasURL, "?")
	if len(azSasURLArr) != 2 {
		err = g.Error(
			g.Error("Invalid provided AZURE_SAS_SVC_URL"),
			"",
		)
		return
	}
	azToken = azSasURLArr[1]
	return
}

// CopyFromAzure uses the Snowflake COPY INTO Table command from Azure
// https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html
func CopyFromAzure(conn Connection, tableFName, azPath string) (err error) {
	azToken, err := getAzureToken(conn)
	if err != nil {
		return g.Error(err)
	}

	table, err := ParseTableName(tableFName, conn.GetType())
	if err != nil {
		return g.Error(err, "could not parse table name")
	}

	sql := g.R(
		conn.Template().Core["copy_from_azure"],
		"table", table.FullName(),
		"azure_path", azPath,
		"azure_sas_token", azToken,
	)

	g.Debug("copying into %s from azure", conn.GetType())
	g.Debug("url: " + azPath)
	conn.SetProp("azure_sas_token", azToken)
	_, err = conn.Exec(sql)
	if err != nil {
		return g.Error(err, "SQL Error:\n"+env.Clean(conn.Props(), sql))
	}

	return nil
}

func Clone(conn Connection) (newConn Connection, err error) {
	props := g.MapToKVArr(conn.Base().Props())
	newConn, err = NewConn(conn.GetURL(), props...)
	if err != nil {
		err = g.Error(err, "could not clone database connection")
	}
	return
}

func getQueryOptions(options []map[string]interface{}) (opts map[string]interface{}) {
	opts = g.M()
	if len(options) > 0 && options[0] != nil {
		opts = options[0]
	}
	return opts
}

// ChangeColumnTypeViaAdd swaps a new column with the old in order to change the type
// need to use this with snowflake when changing from date to string, or number to string
func ChangeColumnTypeViaAdd(conn Connection, table Table, col iop.Column) (err error) {
	// Add new Column with _ suffix with correct type
	newCol := iop.Column{
		Name:     col.Name + "_",
		Position: col.Position,
		Type:     col.Type,
	}

	err = conn.Begin()
	if err != nil {
		err = g.Error(err, "could not being tx for column new type")
		return
	}

	_, err = conn.AddMissingColumns(table, iop.Columns{newCol})
	if err != nil {
		err = g.Error(err, "could not add new column")
		return
	}

	// UPDATE set new_col value equal old column value
	colAsString := g.R(
		conn.GetTemplateValue("function.cast_to_string"),
		"field", conn.Quote(col.Name),
	)
	sql := g.F("update %s set %s = %s", table.FDQN(), conn.Quote(newCol.Name), colAsString)
	_, err = conn.Exec(sql)
	if err != nil {
		err = g.Error(err, "could not set new column value")
		return
	}

	// Drop old column
	sql = g.R(
		conn.GetTemplateValue("core.drop_column"),
		"table", table.FDQN(),
		"column", conn.Quote(col.Name),
	)
	_, err = conn.Exec(sql)
	if err != nil {
		err = g.Error(err, "could not drop old column")
		return
	}

	// rename new column name to old column name
	sql = g.R(
		conn.GetTemplateValue("core.rename_column"),
		"table", table.FDQN(),
		"column", conn.Quote(col.Name),
		"new_column", conn.Quote(newCol.Name),
	)
	_, err = conn.Exec(sql)
	if err != nil {
		err = g.Error(err, "could not rename new column to old")
		return
	}

	err = conn.Commit()
	if err != nil {
		err = g.Error(err, "could not commit column new type")
		return
	}

	return
}

func TruncateTable(conn Connection, tableName string) error {
	truncSQL := g.R(
		conn.GetTemplateValue("core.truncate_table"),
		"table", tableName,
	)
	if _, err := conn.Exec(truncSQL); err != nil {
		err = g.Error(err, "could not truncate table ", tableName)
		return err
	}

	return nil
}

func PrintSessionID(conn Connection) {
	var sql string
	switch conn.GetType() {
	case dbio.TypeDbPostgres:
		sql = "SELECT pg_backend_pid()"
	case dbio.TypeDbRedshift:
		sql = "SELECT pg_backend_pid()"
	case dbio.TypeDbStarRocks, dbio.TypeDbMySQL, dbio.TypeDbMariaDB:
		sql = "SELECT CONNECTION_ID()"
	case dbio.TypeDbOracle:
		sql = "SELECT SYS_CONTEXT('USERENV', 'SESSIONID') FROM DUAL"
	case dbio.TypeDbBigQuery:
		sql = "SELECT SESSION_USER()"
	case dbio.TypeDbSnowflake:
		sql = "SELECT CURRENT_SESSION()"
	case dbio.TypeDbDatabricks:
		sql = "SELECT SESSION_USER()"
	case dbio.TypeDbSQLServer, dbio.TypeDbAzure, dbio.TypeDbAzureDWH, dbio.TypeDbAzureTable, dbio.TypeDbFabric:
		sql = "SELECT @@SPID"
	case dbio.TypeDbExasol:
		sql = "SELECT SESSION_ID FROM EXA_ALL_SESSIONS WHERE SESSION_ID = CURRENT_SESSION"
	case dbio.TypeDbHana:
		sql = "SELECT CURRENT_CONNECTION FROM DUMMY"
	}

	if sql != "" {
		sql = sql + "/* sling-session-id */ " + env.NoDebugKey
		data, err := conn.Query(sql)
		if err == nil && len(data.Rows) > 0 {
			g.Debug("%s session ID => %s", conn.GetProp("sling_conn_id"), cast.ToString(data.Rows[0][0]))
		} else {
			g.Warn("could not get session ID for %s: %s", conn.GetProp("sling_conn_id"), err.Error())
		}
	}
}

func applyColumnTypingToDf(conn Connection, df *iop.Dataflow) (err error) {

	if val := conn.GetProp("column_typing"); val != "" {
		var ct iop.ColumnTyping
		if err = g.Unmarshal(val, &ct); err != nil {
			return g.Error(err, "invalid column_typing")
		}

		if dct := ct.Decimal; dct != nil {
			for i, col := range df.Columns {
				if g.In(col.Type, iop.DecimalType, iop.FloatType) {
					col.DbPrecision, col.DbScale = dct.Apply(col)
					df.Columns[i] = col //set back
					df.PropagateColum(i)
				}
			}
		}

		if bct := ct.Boolean; bct != nil {
			for i, col := range df.Columns {
				if col.IsBool() {
					bct.Apply(&col)
					df.Columns[i] = col //set back
					df.PropagateColum(i)
				}
			}
		}

		if jct := ct.JSON; jct != nil {
			for i, col := range df.Columns {
				if col.Type.IsJSON() {
					jct.Apply(&col)
					df.Columns[i] = col //set back
					df.PropagateColum(i)
				}
			}
		}
	}

	return nil
}

// ODBCConn is an ODBC connection
type ODBCConn struct {
	BaseConn
	URL          string
	templateType dbio.Type // Underlying database type for templates
	templateConn Connection
}

// stageFileFormat returns the file format a staged loader writes.
//
// The Arrow lane always writes Parquet: its staged COPY runs with a parquet
// file format, and the records go straight to the parquet writer (D9). The
// row path keeps its base format, defaulting to CSV, so the CSV bytes are
// unchanged. base is the loader's own default: the `format` conn prop for
// Snowflake and Databricks, and CSV for Redshift's S3 import.
func stageFileFormat(df *iop.Dataflow, base dbio.FileType) dbio.FileType {
	if df.ArrowOnly() {
		return dbio.FileTypeParquet
	}
	if g.In(base, dbio.FileTypeCsv, dbio.FileTypeParquet) {
		return base
	}
	return dbio.FileTypeCsv
}

// stageDuckDbCompute reports whether a Parquet staged write should merge the
// dataflow into DuckDB first. The Arrow lane writes records straight to
// Parquet, so it never merges (D10).
func stageDuckDbCompute(df *iop.Dataflow) bool {
	return env.UseDuckDbCompute() && !df.ArrowOnly()
}
