package dbio

import (
	"embed"
	"os"
	"path"
	"strings"
	"sync"
	"unicode"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
	"gopkg.in/yaml.v2"
)

// Kind is the connection kind
type Kind string

const (
	// KindDatabase for databases
	KindDatabase Kind = "database"
	// KindFile for files (cloud, sftp)
	KindFile Kind = "file"
	// KindAPI for apis
	KindAPI Kind = "api"
	// KindUnknown for unknown
	KindUnknown Kind = ""
)

var AllKind = []struct {
	Value  Kind
	TSName string
}{
	{KindDatabase, "KindDatabase"},
	{KindFile, "KindFile"},
	{KindAPI, "KindAPI"},
	{KindUnknown, "KindUnknown"},
}

// Type is the connection type
type Type string

const (
	TypeUnknown Type = ""

	TypeApi Type = "api"

	TypeFileLocal            Type = "file"
	TypeFileHDFS             Type = "hdfs"
	TypeFileS3               Type = "s3"
	TypeFileR2               Type = "r2"
	TypeFileAzure            Type = "azure"
	TypeFileAzureABFS        Type = "abfs"
	TypeFileGoogle           Type = "gs"
	TypeFileGoogleDrive      Type = "gdrive"
	TypeFileFtp              Type = "ftp"
	TypeFileSftp             Type = "sftp"
	TypeFileHTTP             Type = "http"
	TypeFileDatabricksVolume Type = "databricks-volume"

	TypeDbPostgres      Type = "postgres"
	TypeDbRedshift      Type = "redshift"
	TypeDbStarRocks     Type = "starrocks"
	TypeDbMySQL         Type = "mysql"
	TypeDbMariaDB       Type = "mariadb"
	TypeDbOracle        Type = "oracle"
	TypeDbBigTable      Type = "bigtable"
	TypeDbBigQuery      Type = "bigquery"
	TypeDbSnowflake     Type = "snowflake"
	TypeDbDatabricks    Type = "databricks"
	TypeDbSQLite        Type = "sqlite"
	TypeDbDBase         Type = "dbase"
	TypeDbD1            Type = "d1"
	TypeDbDuckDb        Type = "duckdb"
	TypeDbDuckLake      Type = "ducklake"
	TypeDbMotherDuck    Type = "motherduck"
	TypeDbSQLServer     Type = "sqlserver"
	TypeDbAzure         Type = "azuresql"
	TypeDbAzureDWH      Type = "azuredwh"
	TypeDbFabric        Type = "fabric"
	TypeDbTrino         Type = "trino"
	TypeDbClickhouse    Type = "clickhouse"
	TypeDbMongoDB       Type = "mongodb"
	TypeDbElasticsearch Type = "elasticsearch"
	TypeDbOpenSearch    Type = "opensearch"
	TypeDbPrometheus    Type = "prometheus"
	TypeDbProton        Type = "proton"
	TypeDbAthena        Type = "athena"
	TypeDbIceberg       Type = "iceberg"
	TypeDbLanceDB       Type = "lancedb"
	TypeDbAzureTable    Type = "azuretable"
	TypeDbExasol        Type = "exasol"
	TypeDbArrowDBC      Type = "adbc"
	TypeDbODBC          Type = "odbc"
	TypeDbScyllaDB      Type = "scylladb"
	TypeDbDynamoDB      Type = "dynamodb"
	TypeDbFirebolt      Type = "firebolt"
	TypeDbHana          Type = "hana"
)

var AllType = []struct {
	Value  Type
	TSName string
}{
	{TypeUnknown, "TypeUnknown"},
	{TypeApi, "TypeApi"},
	{TypeFileLocal, "TypeFileLocal"},
	{TypeFileHDFS, "TypeFileHDFS"},
	{TypeFileS3, "TypeFileS3"},
	{TypeFileAzure, "TypeFileAzure"},
	{TypeFileAzureABFS, "TypeFileAzureABFS"},
	{TypeFileGoogle, "TypeFileGoogle"},
	{TypeFileGoogleDrive, "TypeFileGoogleDrive"},
	{TypeFileFtp, "TypeFileFtp"},
	{TypeFileSftp, "TypeFileSftp"},
	{TypeFileHTTP, "TypeFileHTTP"},
	{TypeFileDatabricksVolume, "TypeFileDatabricksVolume"},
	{TypeDbPostgres, "TypeDbPostgres"},
	{TypeDbRedshift, "TypeDbRedshift"},
	{TypeDbStarRocks, "TypeDbStarRocks"},
	{TypeDbMySQL, "TypeDbMySQL"},
	{TypeDbMariaDB, "TypeDbMariaDB"},
	{TypeDbOracle, "TypeDbOracle"},
	{TypeDbBigTable, "TypeDbBigTable"},
	{TypeDbBigQuery, "TypeDbBigQuery"},
	{TypeDbSnowflake, "TypeDbSnowflake"},
	{TypeDbDatabricks, "TypeDbDatabricks"},
	{TypeDbSQLite, "TypeDbSQLite"},
	{TypeDbDBase, "TypeDbDBase"},
	{TypeDbD1, "TypeDbD1"},
	{TypeDbDuckDb, "TypeDbDuckDb"},
	{TypeDbDuckLake, "TypeDbDuckLake"},
	{TypeDbMotherDuck, "TypeDbMotherDuck"},
	{TypeDbSQLServer, "TypeDbSQLServer"},
	{TypeDbAzure, "TypeDbAzure"},
	{TypeDbFabric, "TypeDbFabric"},
	{TypeDbAzureDWH, "TypeDbAzureDWH"},
	{TypeDbTrino, "TypeDbTrino"},
	{TypeDbAthena, "TypeDbAthena"},
	{TypeDbIceberg, "TypeDbIceberg"},
	{TypeDbLanceDB, "TypeDbLanceDB"},
	{TypeDbClickhouse, "TypeDbClickhouse"},
	{TypeDbElasticsearch, "TypeDbElasticsearch"},
	{TypeDbOpenSearch, "TypeDbOpenSearch"},
	{TypeDbMongoDB, "TypeDbMongoDB"},
	{TypeDbPrometheus, "TypeDbPrometheus"},
	{TypeDbProton, "TypeDbProton"},
	{TypeDbExasol, "TypeDbExasol"},
	{TypeDbAzureTable, "TypeDbAzureTable"},
	{TypeDbArrowDBC, "TypeDbArrowDBC"},
	{TypeDbODBC, "TypeDbODBC"},
	{TypeDbScyllaDB, "TypeDbScyllaDB"},
	{TypeDbDynamoDB, "TypeDbDynamoDB"},
	{TypeDbFirebolt, "TypeDbFirebolt"},
	{TypeDbHana, "TypeDbHana"},
}

// ValidateType returns true is type is valid
func ValidateType(tStr string) (Type, bool) {
	t := Type(strings.ToLower(tStr))

	tMap := map[string]Type{
		"postgresql":  TypeDbPostgres,
		"mongodb+srv": TypeDbMongoDB,
		"file":        TypeFileLocal,
		"abfss":       TypeFileAzureABFS,
		"dbf":         TypeDbDBase,
		"foxpro":      TypeDbDBase,
		"hdb":         TypeDbHana,
	}

	if tMatched, ok := tMap[tStr]; ok {
		t = tMatched
	}

	switch t {
	case
		TypeApi,
		TypeFileLocal, TypeFileS3, TypeFileAzure, TypeFileAzureABFS, TypeFileGoogle, TypeFileGoogleDrive, TypeFileSftp, TypeFileFtp, TypeFileDatabricksVolume,
		TypeDbPostgres, TypeDbRedshift, TypeDbStarRocks, TypeDbMySQL, TypeDbMariaDB, TypeDbOracle, TypeDbBigQuery, TypeDbSnowflake, TypeDbDatabricks, TypeDbSQLite, TypeDbDBase, TypeDbD1, TypeDbSQLServer, TypeDbAzure, TypeDbAzureDWH, TypeDbDuckDb, TypeDbDuckLake, TypeDbMotherDuck, TypeDbClickhouse, TypeDbTrino, TypeDbAthena, TypeDbIceberg, TypeDbLanceDB, TypeDbMongoDB, TypeDbElasticsearch, TypeDbOpenSearch, TypeDbPrometheus, TypeDbAzureTable, TypeDbFabric, TypeDbExasol, TypeDbArrowDBC, TypeDbODBC, TypeDbScyllaDB, TypeDbDynamoDB, TypeDbFirebolt, TypeDbHana:
		return t, true
	}

	return t, false
}

// String returns string instance
func (t Type) String() string {
	return string(t)
}

// DefPort returns the default port
func (t Type) DefPort() int {
	connTypesDefPort := map[Type]int{
		TypeDbPostgres:      5432,
		TypeDbRedshift:      5439,
		TypeDbStarRocks:     9030,
		TypeDbMySQL:         3306,
		TypeDbMariaDB:       3306,
		TypeDbOracle:        1521,
		TypeDbSQLServer:     1433,
		TypeDbAzure:         1433,
		TypeDbFabric:        1433,
		TypeDbTrino:         8080,
		TypeDbAthena:        443,
		TypeDbIceberg:       443,
		TypeDbClickhouse:    9000,
		TypeDbMongoDB:       27017,
		TypeDbElasticsearch: 9200,
		TypeDbOpenSearch:    9200,
		TypeDbPrometheus:    9090,
		TypeDbProton:        8463,
		TypeDbDatabricks:    443,
		TypeDbExasol:        8563,
		TypeFileFtp:         21,
		TypeFileSftp:        22,
		TypeDbScyllaDB:      9042,
		TypeDbFirebolt:      3473,
		TypeDbHana:          30015,
	}
	return connTypesDefPort[t]
}

// SupportsThreePartName returns true if the dialect can reference an object as
// database.schema.table (catalog/project/attached-db as the first qualifier).
// Dialects excluded here either can't query across databases (postgres, sqlite)
// or treat `database` as the schema itself (mysql) or a service (oracle).
func (t Type) SupportsThreePartName() bool {
	return g.In(t,
		TypeDbSnowflake, TypeDbDatabricks, TypeDbTrino, TypeDbBigQuery,
		TypeDbDuckDb, TypeDbDuckLake, TypeDbMotherDuck, TypeDbFabric,
		TypeDbSQLServer, TypeDbAzure, TypeDbAzureDWH,
	)
}

// DBNameUpperCase returns true is upper case is default
func (t Type) DBNameUpperCase() bool {
	tp, _ := t.Template()
	if val := tp.Value("variable.column_upper"); val != "" {
		return cast.ToBool(val)
	}
	return g.In(t, TypeDbOracle, TypeDbSnowflake, TypeDbExasol, TypeDbHana)
}

// Schemaless returns true if the template declares no schema concept
func (t Type) Schemaless() bool {
	tp, err := t.Template()
	if err != nil {
		return false
	}
	return cast.ToBool(tp.Value("variable.schemaless"))
}

// Kind returns the kind of connection
func (t Type) Kind() Kind {
	switch t {
	case TypeDbPostgres, TypeDbRedshift, TypeDbStarRocks, TypeDbMySQL, TypeDbMariaDB, TypeDbOracle, TypeDbBigQuery, TypeDbBigTable,
		TypeDbSnowflake, TypeDbDatabricks, TypeDbExasol, TypeDbSQLite, TypeDbDBase, TypeDbD1, TypeDbSQLServer, TypeDbAzure, TypeDbClickhouse, TypeDbTrino, TypeDbAthena, TypeDbIceberg, TypeDbLanceDB, TypeDbDuckDb, TypeDbDuckLake, TypeDbMotherDuck, TypeDbMongoDB, TypeDbElasticsearch, TypeDbOpenSearch, TypeDbPrometheus, TypeDbProton, TypeDbAzureTable, TypeDbFabric, TypeDbArrowDBC, TypeDbODBC, TypeDbScyllaDB, TypeDbDynamoDB, TypeDbFirebolt, TypeDbHana:
		return KindDatabase
	case TypeFileLocal, TypeFileHDFS, TypeFileS3, TypeFileAzure, TypeFileAzureABFS, TypeFileGoogle, TypeFileGoogleDrive, TypeFileSftp, TypeFileFtp, TypeFileHTTP, TypeFileDatabricksVolume, Type("https"):
		return KindFile
	case TypeApi:
		return KindAPI
	}
	return KindUnknown
}

// IsDb returns true if database connection
func (t Type) IsDb() bool {
	return t.Kind() == KindDatabase
}

// IsDb returns true if database connection
func (t Type) IsNoSQL() bool {
	switch t {
	case TypeDbBigTable, TypeDbAzureTable, TypeDbMongoDB, TypeDbElasticsearch, TypeDbOpenSearch, TypeDbScyllaDB, TypeDbDynamoDB:
		return true
	}
	return false
}

// IsFile returns true if file connection
func (t Type) IsFile() bool {
	return t.Kind() == KindFile
}

// IsAPI returns true if api connection
func (t Type) IsAPI() bool {
	return t.Kind() == KindAPI
}

// IsUnknown returns true if unknown
func (t Type) IsUnknown() bool {
	return t.Kind() == KindUnknown
}

// IsMySQLLike returns true is mysql flavor
func (t Type) IsMySQLLike() bool {
	return g.In(t, TypeDbMySQL, TypeDbMariaDB, TypeDbStarRocks)
}

// IsPostgresLike returns true if postgres flavor
func (t Type) IsPostgresLike() bool {
	return g.In(t, TypeDbPostgres)
}

// IsSQLServer returns true is sql server flavor
func (t Type) IsSQLServer() bool {
	return g.In(t, TypeDbSQLServer, TypeDbAzure, TypeDbAzureDWH, TypeDbFabric)
}

// SupportsCDC returns true if the type can be a CDC source
func (t Type) SupportsCDC() bool {
	return t.IsMySQLLike() || t.IsPostgresLike() || t.IsSQLServer() || g.In(t, TypeDbOracle, TypeDbMongoDB)
}

// IsColumnStore is true for columnar engines where COUNT(*) is cheap
// (metadata / projection). Row stores such as Postgres are false.
func (t Type) IsColumnStore() bool {
	return g.In(t,
		TypeDbClickhouse, TypeDbProton,
		TypeDbSnowflake, TypeDbBigQuery,
		TypeDbDuckDb, TypeDbDuckLake, TypeDbMotherDuck,
		TypeDbRedshift, TypeDbDatabricks, TypeDbStarRocks,
		TypeDbTrino, TypeDbAthena, TypeDbIceberg, TypeDbLanceDB, TypeDbExasol, TypeDbFirebolt, TypeDbHana,
		TypeDbAzureDWH, TypeDbFabric,
	)
}

// IsSingleWriterDB is true for engines that allow only one writer per file.
func (t Type) IsSingleWriterDB() bool {
	return g.In(t, TypeDbDuckDb, TypeDbMotherDuck, TypeDbDuckLake)
}

// SupportsSQLUpdate is false for engines whose Exec cannot run a plain
// SQL UPDATE (no SQL, or CQL that needs the full key in WHERE).
func (t Type) SupportsSQLUpdate() bool {
	return !g.In(t,
		TypeDbIceberg, TypeDbScyllaDB, TypeDbMongoDB, TypeDbElasticsearch,
		TypeDbOpenSearch, TypeDbAzureTable, TypeDbBigTable, TypeDbPrometheus,
	)
}

// NameLong return the type long name
func (t Type) NameLong() string {
	mapping := map[Type]string{
		TypeUnknown:              "Unknown",
		TypeApi:                  "API - Spec",
		TypeFileLocal:            "FileSys - Local",
		TypeFileHDFS:             "FileSys - HDFS",
		TypeFileS3:               "FileSys - S3",
		TypeFileAzure:            "FileSys - Azure",
		TypeFileAzureABFS:        "FileSys - Azure ABFS",
		TypeFileGoogle:           "FileSys - Google Cloud Storage",
		TypeFileGoogleDrive:      "FileSys - Google Drive",
		TypeFileSftp:             "FileSys - Sftp",
		TypeFileFtp:              "FileSys - Ftp",
		TypeFileHTTP:             "FileSys - HTTP",
		Type("https"):            "FileSys - HTTP",
		TypeFileDatabricksVolume: "FileSys - Databricks Volume",
		TypeDbPostgres:           "DB - PostgreSQL",
		TypeDbRedshift:           "DB - Redshift",
		TypeDbStarRocks:          "DB - StarRocks",
		TypeDbMySQL:              "DB - MySQL",
		TypeDbMariaDB:            "DB - MariaDB",
		TypeDbOracle:             "DB - Oracle",
		TypeDbBigQuery:           "DB - BigQuery",
		TypeDbBigTable:           "DB - BigTable",
		TypeDbSnowflake:          "DB - Snowflake",
		TypeDbDatabricks:         "DB - Databricks",
		TypeDbExasol:             "DB - Exasol",
		TypeDbD1:                 "DB - D1",
		Type("db2"):              "DB - DB2",
		TypeDbSQLite:             "DB - SQLite",
		TypeDbDBase:              "DB - dBase",
		TypeDbDuckDb:             "DB - DuckDB",
		TypeDbDuckLake:           "DB - DuckLake",
		TypeDbMotherDuck:         "DB - MotherDuck",
		TypeDbSQLServer:          "DB - SQLServer",
		TypeDbAzure:              "DB - Azure",
		TypeDbFabric:             "DB - Fabric",
		TypeDbTrino:              "DB - Trino",
		TypeDbAthena:             "DB - Athena",
		TypeDbIceberg:            "DB - Iceberg",
		TypeDbLanceDB:            "DB - LanceDB",
		TypeDbClickhouse:         "DB - Clickhouse",
		TypeDbPrometheus:         "DB - Prometheus",
		TypeDbElasticsearch:      "DB - Elasticsearch",
		TypeDbOpenSearch:         "DB - OpenSearch",
		TypeDbMongoDB:            "DB - MongoDB",
		TypeDbProton:             "DB - Proton",
		TypeDbAzureTable:         "DB - Azure Table",
		TypeDbArrowDBC:           "DB - Arrow DBC",
		TypeDbODBC:               "DB - ODBC",
		TypeDbScyllaDB:           "DB - ScyllaDB",
		TypeDbDynamoDB:           "DB - DynamoDB",
		TypeDbFirebolt:           "DB - Firebolt",
		TypeDbHana:               "DB - SAP HANA",
	}

	return mapping[t]
}

// Name return the type name
func (t Type) Name() string {
	mapping := map[Type]string{
		TypeApi:                  "API",
		TypeFileLocal:            "Local",
		TypeFileHDFS:             "HDFS",
		TypeFileS3:               "S3",
		TypeFileAzure:            "Azure",
		TypeFileAzureABFS:        "Azure ABFS",
		TypeFileGoogle:           "Google Cloud Storage",
		TypeFileGoogleDrive:      "Google Drive",
		TypeFileSftp:             "Sftp",
		TypeFileFtp:              "Ftp",
		TypeFileHTTP:             "HTTP",
		Type("https"):            "HTTP",
		TypeFileDatabricksVolume: "Databricks Volume",
		TypeDbPostgres:           "PostgreSQL",
		TypeDbRedshift:           "Redshift",
		TypeDbStarRocks:          "StarRocks",
		TypeDbMySQL:              "MySQL",
		TypeDbMariaDB:            "MariaDB",
		TypeDbOracle:             "Oracle",
		TypeDbBigQuery:           "BigQuery",
		TypeDbBigTable:           "BigTable",
		TypeDbSnowflake:          "Snowflake",
		TypeDbDatabricks:         "Databricks",
		TypeDbExasol:             "Exasol",
		TypeDbD1:                 "D1",
		Type("db2"):              "DB2",
		TypeDbSQLite:             "SQLite",
		TypeDbDBase:              "dBase",
		TypeDbDuckDb:             "DuckDB",
		TypeDbDuckLake:           "DuckLake",
		TypeDbMotherDuck:         "MotherDuck",
		TypeDbSQLServer:          "SQLServer",
		TypeDbTrino:              "Trino",
		TypeDbAthena:             "Athena",
		TypeDbIceberg:            "Iceberg",
		TypeDbLanceDB:            "LanceDB",
		TypeDbClickhouse:         "Clickhouse",
		TypeDbPrometheus:         "Prometheus",
		TypeDbElasticsearch:      "Elasticsearch",
		TypeDbOpenSearch:         "OpenSearch",
		TypeDbMongoDB:            "MongoDB",
		TypeDbFabric:             "Fabric",
		TypeDbAzure:              "Azure",
		TypeDbProton:             "Proton",
		TypeDbAzureTable:         "Azure Table",
		TypeDbArrowDBC:           "Arrow DBC",
		TypeDbODBC:               "ODBC",
		TypeDbDynamoDB:           "DynamoDB",
		TypeDbFirebolt:           "Firebolt",
		TypeDbHana:               "SAP HANA",
	}

	return mapping[t]
}

//go:embed templates/*
var templatesFolder embed.FS

// TemplatesFS returns the embedded templates filesystem.
func TemplatesFS() embed.FS {
	return templatesFolder
}

// ReadTemplateFile reads a file from the embedded templates folder.
// name is relative to the templates directory, for example "_properties.yaml".
func ReadTemplateFile(name string) ([]byte, error) {
	return templatesFolder.ReadFile(path.Join("templates", name))
}

// Template is a database YAML template
type Template struct {
	Core           map[string]string `yaml:"core"`
	Metadata       map[string]string `yaml:"metadata"`
	Analysis       map[string]string `yaml:"analysis"`
	Function       map[string]string `yaml:"function"`
	GeneralTypeMap map[string]string `yaml:"general_type_map"`
	NativeTypeMap  map[string]string `yaml:"native_type_map"`
	Variable       map[string]string `yaml:"variable"`
	Type           Type              `yaml:"-"`

	// DefaultValueMap translates default expressions between native and generalized forms
	DefaultValueMap struct {
		ToGeneral   map[string]string `yaml:"to_general"`
		FromGeneral map[string]string `yaml:"from_general"`
	} `yaml:"default_value_map"`
}

// ToData convert is dataset
func (tp Template) Value(path string) (value string) {
	prefixes := map[string]map[string]string{
		"core.":             tp.Core,
		"analysis.":         tp.Analysis,
		"function.":         tp.Function,
		"metadata.":         tp.Metadata,
		"general_type_map.": tp.GeneralTypeMap,
		"native_type_map.":  tp.NativeTypeMap,
		"variable.":         tp.Variable,
	}

	for prefix, dict := range prefixes {
		if strings.HasPrefix(path, prefix) {
			key := strings.Replace(path, prefix, "", 1)
			value = dict[key]
			break
		}
	}

	return value
}

// a cache for templates (so we only read once)
var typeTemplate = map[Type]Template{}
var typeTemplateMutex sync.RWMutex

func (t Type) Template(useBase ...bool) (template Template, err error) {
	withBase := true
	if len(useBase) > 0 {
		withBase = useBase[0]
	}

	// Check if template exists in cache (with read lock)
	typeTemplateMutex.RLock()
	if val, ok := typeTemplate[t]; ok && withBase {
		typeTemplateMutex.RUnlock()
		return val, nil
	}
	typeTemplateMutex.RUnlock()

	template = Template{
		Core:           map[string]string{},
		Metadata:       map[string]string{},
		Analysis:       map[string]string{},
		Function:       map[string]string{},
		GeneralTypeMap: map[string]string{},
		NativeTypeMap:  map[string]string{},
		Variable:       map[string]string{},
		Type:           t,
	}

	connTemplate := Template{}

	if withBase {
		baseTemplateBytes, err := templatesFolder.ReadFile("templates/base.yaml")
		if err != nil {
			return template, g.Error(err, "could not read base.yaml")
		}

		if err := yaml.Unmarshal([]byte(baseTemplateBytes), &template); err != nil {
			return template, g.Error(err, "could not unmarshal baseTemplateBytes")
		}
	}

	templateBytes, err := templatesFolder.ReadFile("templates/" + t.String() + ".yaml")
	if err != nil {
		return template, g.Error(err, "could not read "+t.String()+".yaml")
	}

	err = yaml.Unmarshal([]byte(templateBytes), &connTemplate)
	if err != nil {
		return template, g.Error(err, "could not unmarshal templateBytes")
	}

	for key, val := range connTemplate.Core {
		template.Core[key] = val
	}

	for key, val := range connTemplate.Analysis {
		template.Analysis[key] = val
	}

	for key, val := range connTemplate.Function {
		template.Function[key] = val
	}

	for key, val := range connTemplate.Metadata {
		template.Metadata[key] = val
	}

	for key, val := range connTemplate.Variable {
		template.Variable[key] = val
	}

	for key, val := range connTemplate.GeneralTypeMap {
		template.GeneralTypeMap[key] = val
	}

	for key, val := range connTemplate.NativeTypeMap {
		template.NativeTypeMap[key] = val
	}

	// Merge DefaultValueMap
	if connTemplate.DefaultValueMap.ToGeneral != nil {
		if template.DefaultValueMap.ToGeneral == nil {
			template.DefaultValueMap.ToGeneral = map[string]string{}
		}
		for key, val := range connTemplate.DefaultValueMap.ToGeneral {
			template.DefaultValueMap.ToGeneral[key] = val
		}
	}
	if connTemplate.DefaultValueMap.FromGeneral != nil {
		if template.DefaultValueMap.FromGeneral == nil {
			template.DefaultValueMap.FromGeneral = map[string]string{}
		}
		for key, val := range connTemplate.DefaultValueMap.FromGeneral {
			template.DefaultValueMap.FromGeneral[key] = val
		}
	}

	// Load user template overrides from ~/.sling/templates/{dbType}.yaml
	userTemplates := path.Join(env.HomeDir, "templates")
	userTemplatePath := path.Join(userTemplates, t.String()+".yaml")
	if g.PathExists(userTemplatePath) {
		userTemplateBytes, err := os.ReadFile(userTemplatePath)
		if err != nil {
			g.Warn("could not read user template at %s: %s", userTemplatePath, err.Error())
		} else {
			userTemplate := Template{}
			err = yaml.Unmarshal(userTemplateBytes, &userTemplate)
			if err != nil {
				g.Warn("could not parse user template at %s: %s", userTemplatePath, err.Error())
			} else {
				// Merge user template over existing template (user values take precedence)
				for key, val := range userTemplate.Core {
					template.Core[key] = val
				}
				for key, val := range userTemplate.Analysis {
					template.Analysis[key] = val
				}
				for key, val := range userTemplate.Function {
					template.Function[key] = val
				}
				for key, val := range userTemplate.Metadata {
					template.Metadata[key] = val
				}
				for key, val := range userTemplate.Variable {
					template.Variable[key] = val
				}
				for key, val := range userTemplate.GeneralTypeMap {
					template.GeneralTypeMap[key] = val
				}
				for key, val := range userTemplate.NativeTypeMap {
					template.NativeTypeMap[key] = val
				}
				// Merge user DefaultValueMap
				if userTemplate.DefaultValueMap.ToGeneral != nil {
					if template.DefaultValueMap.ToGeneral == nil {
						template.DefaultValueMap.ToGeneral = map[string]string{}
					}
					for key, val := range userTemplate.DefaultValueMap.ToGeneral {
						template.DefaultValueMap.ToGeneral[key] = val
					}
				}
				if userTemplate.DefaultValueMap.FromGeneral != nil {
					if template.DefaultValueMap.FromGeneral == nil {
						template.DefaultValueMap.FromGeneral = map[string]string{}
					}
					for key, val := range userTemplate.DefaultValueMap.FromGeneral {
						template.DefaultValueMap.FromGeneral[key] = val
					}
				}
				g.Debug("applied user template overrides from %s", userTemplatePath)
			}
		}
	}

	// cache with write lock if has base
	if withBase {
		typeTemplateMutex.Lock()
		typeTemplate[t] = template
		typeTemplateMutex.Unlock()
	}

	return template, nil
}

// Unquote removes quotes to the field name
func (tp Template) Unquote(field string) string {
	q := tp.Variable["quote_char"]
	return strings.ReplaceAll(field, q, "")
}

// Quote adds quotes to the field name
func (tp Template) Quote(field string) string {
	// don't normalize, causes issues.
	// see https://github.com/slingdata-io/sling-cli/issues/538
	// we should determine the casing upstream, configuration phase
	Normalize := false

	// always normalize if case is uniform. Why would you quote and not normalize?
	if !HasVariedCase(field) && Normalize {
		if val := tp.Value("variable.column_upper"); val != "" && cast.ToBool(val) {
			field = strings.ToUpper(field)
		} else if tp.Type.DBNameUpperCase() {
			field = strings.ToUpper(field)
		} else {
			field = strings.ToLower(field)
		}
	}
	q := tp.Variable["quote_char"]
	field = tp.Type.Unquote(field)
	return q + field + q
}

func (tp Template) QuoteNames(names ...string) (newNames []string) {
	newNames = make([]string, len(names))
	for i := range names {
		newNames[i] = tp.Quote(names[i])
	}
	return newNames
}

// Unquote removes quotes to the field name
func (t Type) Unquote(field string) string {
	template, _ := t.Template()
	return template.Unquote(field)
}

// Quote adds quotes to the field name
func (t Type) Quote(field string) string {
	template, _ := t.Template()
	return template.Quote(field)
}

func (t Type) QuoteNames(names ...string) (newNames []string) {
	template, _ := t.Template()
	return template.QuoteNames(names...)
}

func HasVariedCase(text string) bool {
	hasUpper := false
	hasLower := false
	for _, c := range text {
		if unicode.IsUpper(c) {
			hasUpper = true
		}
		if unicode.IsLower(c) {
			hasLower = true
		}
		if hasUpper && hasLower {
			break
		}
	}

	return hasUpper && hasLower
}

// HasStrangeChar returns true if the text has a non-typical SQL database ID character.
// Should only allow characters: a-z, A-Z, 0-9 and _
func HasStrangeChar(text string) bool {
	for _, r := range text {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return true
		}
	}
	return false
}

func (t Type) GetTemplateValue(path string) (value string) {

	template, _ := t.Template()
	prefixes := map[string]map[string]string{
		"core.":             template.Core,
		"analysis.":         template.Analysis,
		"function.":         template.Function,
		"metadata.":         template.Metadata,
		"general_type_map.": template.GeneralTypeMap,
		"native_type_map.":  template.NativeTypeMap,
		"variable.":         template.Variable,
	}

	for prefix, dict := range prefixes {
		if strings.HasPrefix(path, prefix) {
			key := strings.Replace(path, prefix, "", 1)
			value = dict[key]
			break
		}
	}

	return value
}

// ExplainSQL wraps sql with the dialect's core.explain template so the
// statement can be validated without executing it. Prefix form (not a
// subquery wrap) keeps top-level WITH CTEs valid on engines that reject
// WITH inside a derived table.
func (t Type) ExplainSQL(sql string) (string, error) {
	tpl := strings.TrimSpace(t.GetTemplateValue("core.explain"))
	if tpl == "" {
		return "", g.Error("explain is not supported for %s", t)
	}
	sql = strings.TrimSpace(sql)
	for strings.HasSuffix(sql, ";") {
		sql = strings.TrimSpace(strings.TrimSuffix(sql, ";"))
	}
	if sql == "" {
		return "", g.Error("sql is required")
	}
	if strings.HasPrefix(strings.ToUpper(sql), "EXPLAIN") {
		return sql, nil
	}
	return g.R(tpl, "sql", sql), nil
}

type FileType string

const (
	FileTypeNone      FileType = ""
	FileTypeCsv       FileType = "csv"
	FileTypeXml       FileType = "xml"
	FileTypeExcel     FileType = "xlsx"
	FileTypeJson      FileType = "json"
	FileTypeGeojson   FileType = "geojson"
	FileTypeParquet   FileType = "parquet"
	FileTypeArrow     FileType = "arrow"
	FileTypeAvro      FileType = "avro"
	FileTypeSAS       FileType = "sas7bdat"
	FileTypeJsonLines FileType = "jsonlines"
	FileTypeIceberg   FileType = "iceberg"
	FileTypeDelta     FileType = "delta"
	FileTypeRaw       FileType = "raw"
)

var AllFileType = []struct {
	Value  FileType
	TSName string
}{
	{FileTypeNone, "FileTypeNone"},
	{FileTypeCsv, "FileTypeCsv"},
	{FileTypeXml, "FileTypeXml"},
	{FileTypeExcel, "FileTypeExcel"},
	{FileTypeJson, "FileTypeJson"},
	{FileTypeGeojson, "FileTypeGeojson"},
	{FileTypeParquet, "FileTypeParquet"},
	{FileTypeAvro, "FileTypeAvro"},
	{FileTypeArrow, "FileTypeArrow"},
	{FileTypeSAS, "FileTypeSAS"},
	{FileTypeJsonLines, "FileTypeJsonLines"},
	{FileTypeIceberg, "FileTypeIceberg"},
	{FileTypeDelta, "FileTypeDelta"},
	{FileTypeRaw, "FileTypeRaw"},
}

func (ft FileType) String() string {
	return string(ft)
}

func (ft FileType) Ext() string {
	switch ft {
	case FileTypeJsonLines:
		return ".jsonl"
	default:
		return "." + string(ft)
	}
}

// Exts returns all file extensions that should be detected as this FileType.
// The first entry is always the canonical extension (same as Ext()).
func (ft FileType) Exts() []string {
	switch ft {
	case FileTypeExcel:
		return []string{".xlsx", ".xlsm", ".xls"}
	case FileTypeJsonLines:
		return []string{".jsonl", ".ndjson", ".jsonlines"}
	default:
		return []string{ft.Ext()}
	}
}

func (ft FileType) IsJson() bool {
	switch ft {
	case FileTypeJson, FileTypeJsonLines, FileTypeGeojson:
		return true
	}
	return false
}

type IcebergCatalogType string

const (
	IcebergCatalogTypeREST     IcebergCatalogType = "rest"
	IcebergCatalogTypeGlue     IcebergCatalogType = "glue"
	IcebergCatalogTypeS3Tables IcebergCatalogType = "s3tables"
	IcebergCatalogTypeSQL      IcebergCatalogType = "sql"
)
