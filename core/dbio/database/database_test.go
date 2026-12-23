package database

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	mrand "math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	icecatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	icetable "github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	zerobus "github.com/databricks/zerobus-sdk/go"
	"github.com/dustin/go-humanize"
	"github.com/flarco/g"
	"github.com/linkedin/goavro/v2"
	"github.com/rs/zerolog"
	"github.com/samber/lo"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/filesys"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xo/dburl"
	"syreclabs.com/go/faker"
)

var (
	PostgresURL = os.Getenv("POSTGRES_URL")
	SQLiteURL   = "./test.db"
)

type person struct {
	FirstName string `gorm:"primary_key" json:"first_name"`
	LastName  string `json:"last_name"`
	Email     string `json:"email"`
}

type place struct {
	Country string `json:"country" gorm:"index:idx_country_city"`
	City    string `json:"city" gorm:"index:idx_country_city"`
	Telcode int64  `json:"telcode"`
}

type transact struct {
	Datetime            time.Time `json:"date" `
	Description         string    `json:"description"`
	OriginalDescription string    `json:"original_description"`
	Amount              float64   `json:"amount"`
	TransactionType     string    `json:"transaction_type"`
	Category            string    `json:"category"`
	AccountName         string    `json:"account_name"`
	Labels              string    `json:"labels"`
	Notes               string    `json:"notes"`
}

type testDB struct {
	conn          Connection
	name          string
	URL           string
	schema        string
	transactDDL   string
	personDDL     string
	placeDDL      string
	placeIndex    string
	placeVwDDL    string
	placeVwSelect string
	propStrs      []string
}

var DBs = map[string]*testDB{
	"postgres": {
		name:        "postgres",
		URL:         os.Getenv("POSTGRES_URL"),
		schema:      "public",
		transactDDL: `CREATE TABLE public.transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE public.person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE public.place\n(\n    \"country\" text NULL,\n    \"city\" text NULL,\n    \"telcode\" bigint NULL\n)",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create or replace view public.place_vw as select * from place where telcode = 65`,
		placeVwSelect: "select place.country,\n    place.city,\n    place.telcode\n   from place\n  where (place.telcode = 65);",
	},

	"sqlite3": {
		name:   "sqlite3",
		URL:    "sqlite://./test.db?_journal=WAL",
		schema: "main",

		transactDDL: `CREATE TABLE transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE \"place\" (\"country\" varchar(255),\"city\" varchar(255),\"telcode\" bigint )",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    "CREATE VIEW place_vw as select * from place where telcode = 65",
		placeVwSelect: "CREATE VIEW place_vw as select * from place where telcode = 65",
	},

	"duckdb": {
		name:   "duckdb",
		URL:    "duckdb:///tmp/test.d.db?interactive=true",
		schema: "main",

		transactDDL: `CREATE TABLE transact (date_time date, description varchar, original_description varchar, amount decimal(10,5), transaction_type varchar, category varchar, account_name varchar, labels varchar, notes varchar )`,
		personDDL:   `CREATE TABLE person (first_name varchar, last_name varchar, email varchar, CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE \"place\" (\"country\" varchar,\"city\" varchar,\"telcode\" bigint )",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    "CREATE VIEW place_vw as select * from place where telcode = 65",
		placeVwSelect: "CREATE VIEW place_vw as select * from place where telcode = 65",
	},

	"montherduck": {
		name: "montherduck",
		URL:  "motherduck://my_db?interactive=true&motherduck_token=" + os.Getenv("MOTHERDUCK_TOKEN"),
	},

	"mysql": {
		name:          "mysql",
		URL:           os.Getenv("MYSQL_URL"),
		schema:        "mysql",
		transactDDL:   `CREATE TABLE transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:     `CREATE TABLE person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:      "CREATE TABLE `place` (\n  `country` varchar(255) DEFAULT NULL,\n  `city` varchar(255) DEFAULT NULL,\n  `telcode` decimal(10,0) DEFAULT NULL,\n  KEY `idx_country_city` (`country`,`city`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		placeIndex:    `select 1`, //`CREATE INDEX idx_country_city ON place(country, city)`,
		placeVwDDL:    `create or replace view place_vw as select * from place where telcode = 65`,
		placeVwSelect: "CREATE ALGORITHM=UNDEFINED DEFINER=`admin`@`%` SQL SECURITY DEFINER VIEW `place_vw` AS select `place`.`country` AS `country`,`place`.`city` AS `city`,`place`.`telcode` AS `telcode` from `place` where (`place`.`telcode` = 65)",
	},

	"azuresql": {
		name:        "azuresql",
		URL:         os.Getenv("AZURESQL_URL"),
		schema:      "dbo",
		transactDDL: `CREATE TABLE dbo.transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE dbo.place\n(\n    \"country\" varchar(255) NULL,\n    \"city\" varchar(255) NULL,\n    \"telcode\" bigint NULL\n)",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create view place_vw as select * from place where telcode = 65`,
		placeVwSelect: "create view place_vw as select * from place where telcode = 65",
	},

	"azuredwh": {
		name:        "azuredwh",
		URL:         os.Getenv("AZUREDWH_URL"),
		schema:      "dbo",
		transactDDL: `CREATE TABLE dbo.transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY NONCLUSTERED (first_name) NOT ENFORCED  )`,
		placeDDL:    "CREATE TABLE dbo.place\n(\n    \"country\" varchar(255) NULL,\n    \"city\" varchar(255) NULL,\n    \"telcode\" bigint NULL\n)",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create view place_vw as select * from place where telcode = 65`,
		placeVwSelect: "CREATE VIEW [place_vw]\r\nAS select * from place where telcode = 65;",
	},

	"sqlserver": {
		name:        "sqlserver",
		URL:         os.Getenv("MSSQL_URL"),
		schema:      "dbo",
		transactDDL: `CREATE TABLE transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE dbo.place\n(\n    \"country\" varchar(255) NULL,\n    \"city\" varchar(255) NULL,\n    \"telcode\" bigint NULL\n)",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create view place_vw as select * from place where telcode = 65`,
		placeVwSelect: "create view place_vw as select * from place where telcode = 65",
	},

	"oracle": {
		name:        "oracle",
		URL:         os.Getenv("ORACLE_URL"),
		schema:      "SYSTEM",
		transactDDL: `CREATE TABLE transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE \"SYSTEM\".\"PLACE\" \n   (\t\"COUNTRY\" VARCHAR2(255), \n\t\"CITY\" VARCHAR2(255), \n\t\"TELCODE\" NUMBER(*,0)\n   ) PCTFREE 10 PCTUSED 40 INITRANS 1 MAXTRANS 255 NOCOMPRESS LOGGING\n  STORAGE(INITIAL 65536 NEXT 1048576 MINEXTENTS 1 MAXEXTENTS 2147483645\n  PCTINCREASE 0 FREELISTS 1 FREELIST GROUPS 1 BUFFER_POOL DEFAULT FLASH_CACHE DEFAULT CELL_FLASH_CACHE DEFAULT)\n  TABLESPACE \"SYSTEM\"",
		placeIndex: `CREATE INDEX idx_country_city 
		ON place(country, city)`,
		placeVwDDL:    "CREATE VIEW system.place_vw as select * from place where telcode = 65",
		placeVwSelect: "select \"COUNTRY\",\"CITY\",\"TELCODE\" from place where telcode = 65",
	},

	"redshift": {
		name:        "redshift",
		URL:         os.Getenv("REDSHIFT_URL"),
		schema:      "public",
		transactDDL: `CREATE TABLE public.transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE public.person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "CREATE TABLE public.place\n(\n    \"country\" text NULL,\n    \"city\" text NULL,\n    \"telcode\" bigint NULL\n)",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create or replace view public.place_vw as select * from place where telcode = 65`,
		placeVwSelect: "select place.country,\n    place.city,\n    place.telcode\n   from place\n  where (place.telcode = 65);",
		propStrs: []string{
			"AWS_BUCKET=" + os.Getenv("AWS_BUCKET"),
		},
	},

	"bigquery": {
		name:        "bigquery",
		URL:         os.Getenv("BIGQUERY_URL"),
		schema:      "public",
		transactDDL: `CREATE TABLE public.transact (date_time datetime, description string, original_description string, amount float64, transaction_type string, category string, account_name string, labels string, notes string )`,
		personDDL:   `CREATE TABLE public.person (first_name string, last_name string, email string )`,
		placeDDL:    "CREATE TABLE public.place\n(\n    country string,\n    city string,\n    telcode int64\n)",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    "create or replace view public.place_vw as select * from `proven-cider-633.public.place` where telcode = 65",
		placeVwSelect: "select place.country,\n    place.city,\n    place.telcode\n   from place\n  where (place.telcode = 65);",
		propStrs: []string{
			"PROJECT=proven-cider-633",
			"schema=public",
			"GOOGLE_APPLICATION_CREDENTIALS=/__/devbox/slingelt-prod-10fbedc838ea.json",
		},
	},

	"bigtable": {
		name: "bigtable",
		URL:  os.Getenv("BIGTABLE_URL"),
		propStrs: []string{
			"PROJECT=proven-cider-633",
			"INSTANCE=test-instance-1",
			"GOOGLE_APPLICATION_CREDENTIALS=/__/devbox/slingelt-prod-10fbedc838ea.json",
		},
	},

	"snowflake": {
		name:        "snowflake",
		URL:         os.Getenv("SNOWFLAKE_URL"),
		schema:      "PUBLIC",
		transactDDL: `CREATE TABLE public.transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) )`,
		personDDL:   `CREATE TABLE public.person (first_name varchar(255), last_name varchar(255), email varchar(255), CONSTRAINT person_first_name PRIMARY KEY (first_name) )`,
		placeDDL:    "create or replace TABLE PLACE (\n\tCOUNTRY VARCHAR(16777216),\n\tCITY VARCHAR(16777216),\n\tTELCODE NUMBER(38,0)\n);",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create or replace view public.place_vw as select * from place where telcode = 65`,
		placeVwSelect: "create or replace view PLACE_VW(\n\tCOUNTRY,\n\tCITY,\n\tTELCODE\n) as select * from place where telcode = 65;",
		// propStrs: []string{
		// 	"schema=public",
		// 	"warehouse=COMPUTE_WH",
		// 	"internalStage=stage_loading",
		// 	"AWS_BUCKET=" + os.Getenv("AWS_BUCKET"),
		// },
	},

	"clickhouse": {
		name:        "clickhouse",
		URL:         os.Getenv("CLICKHOUSE_URL"),
		schema:      "default",
		transactDDL: `CREATE TABLE default.transact (date_time date, description varchar(255), original_description varchar(255), amount decimal(10,5), transaction_type varchar(255), category varchar(255), account_name varchar(255), labels varchar(255), notes varchar(255) ) engine=Memory`,
		personDDL:   `CREATE TABLE default.person (first_name varchar(255), last_name varchar(255), email varchar(255)) engine=Memory`,
		placeDDL:    "CREATE TABLE default.place\n(\n    `country` String,\n    `city` Nullable(String),\n    `telcode` Int64\n)\nENGINE = Memory",
		placeIndex: `CREATE INDEX idx_country_city
		ON place(country, city)`,
		placeVwDDL:    `create or replace view default.place_vw as select * from place where telcode = 65`,
		placeVwSelect: "CREATE VIEW default.place_vw\n(\n    `country` String,\n    `city` Nullable(String),\n    `telcode` Int64\n) AS\nSELECT *\nFROM default.place\nWHERE telcode = 65",
	},
}

var connsMap map[string]map[string]any

func TestPostgres(t *testing.T) {
	t.Parallel()
	db := DBs["postgres"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func TestClickhouse(t *testing.T) {
	t.Parallel()
	db := DBs["clickhouse"]
	conn, err := connect(db)
	g.AssertNoError(t, err)
	assert.NotEmpty(t, conn)
	DBTest(t, db, conn)
}

func TestSQLite(t *testing.T) {
	t.Parallel()
	dbPath := strings.ReplaceAll(DBs["sqlite3"].URL, "file:", "")
	os.Remove(dbPath)
	db := DBs["sqlite3"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
	os.Remove(dbPath)
}

func TestDuckDB(t *testing.T) {
	db := DBs["duckdb"]
	os.Remove(strings.TrimPrefix(db.URL, "file://"))
	conn, err := connect(db)
	g.AssertNoError(t, err)
	// data, err := conn.Query("describe place")
	// g.PP(data.Records())
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func TestMySQL(t *testing.T) {
	t.Parallel()
	db := DBs["mysql"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func TestMariaDBPrimaryKeys(t *testing.T) {
	t.Parallel()
	db := &testDB{name: "mariadb", schema: "mariadb"}
	conn, err := connect(db)
	if !g.AssertNoError(t, err) {
		return
	}

	table := "mariadb.pk_lookup_test"
	_, err = conn.Exec("drop table if exists " + table)
	g.AssertNoError(t, err)
	defer conn.Exec("drop table if exists " + table)

	_, err = conn.Exec("create table " + table + " (tenant_id int not null, id bigint not null, code varchar(10) unique, primary key (tenant_id, id))")
	if !g.AssertNoError(t, err) {
		return
	}

	data, err := conn.GetPrimaryKeys(table)
	if !g.AssertNoError(t, err) {
		return
	}
	records := data.Records()
	if assert.Len(t, records, 2) {
		assert.Equal(t, "tenant_id", cast.ToString(records[0]["column_name"]))
		assert.Equal(t, "id", cast.ToString(records[1]["column_name"]))
		assert.Equal(t, "PRIMARY", cast.ToString(records[0]["pk_name"]))
		assert.Equal(t, "PRIMARY", cast.ToString(records[1]["pk_name"]))
	}
}

func TestSnowflake(t *testing.T) {
	t.Parallel()
	db := DBs["snowflake"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func TestOracle(t *testing.T) {
	db := DBs["oracle"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func TestRedshift(t *testing.T) {
	db := DBs["redshift"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func TestSqlServer(t *testing.T) {
	t.Parallel()
	db := DBs["sqlserver"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}

	return

	db = DBs["azuresql"]
	conn, err = NewConn(db.URL)
	g.AssertNoError(t, err)

	err = conn.Connect()
	g.AssertNoError(t, err)

	db = DBs["azuredwh"]
	conn, err = NewConn(db.URL)
	g.AssertNoError(t, err)

	err = conn.Connect()
	g.AssertNoError(t, err)
}

func TestBigQuery(t *testing.T) {
	t.Parallel()
	db := DBs["bigquery"]
	conn, err := connect(db)
	if g.AssertNoError(t, err) {
		DBTest(t, db, conn)
	}
}

func connect(db *testDB) (conn Connection, err error) {
	connsMap, _ = env.GetHomeDirConnsMap()

	if ce, ok := connsMap[db.name]; ok {
		if db.URL == "" {
			db.URL = cast.ToString(ce["url"])
		}
	}

	if val := os.Getenv("ALLOW_BULK_IMPORT"); val != "" {
		val = strings.ToLower(cast.ToString(val))
		db.propStrs = append(db.propStrs, g.F("ALLOW_BULK_IMPORT=%s", val))
	}

	conn, err = NewConn(db.URL, db.propStrs...)
	if err != nil {
		return
	}
	err = conn.Connect()
	return
}

func DBTest(t *testing.T, db *testDB, conn Connection) {
	defer conn.Close()
	if t.Failed() {
		return
	}

	g.Info("Testing " + conn.GetType().String())

	err := conn.DropTable(db.schema+".person", db.schema+".place", db.schema+".transact", "person", "place", "transact")
	g.AssertNoError(t, err)

	err = conn.DropView(db.schema + ".place_vw")
	g.AssertNoError(t, err)

	// gConn, err := conn.GetGormConn()
	// g.AssertNoError(t, err)
	// gConn.SingularTable(true)
	// gConn.AutoMigrate(&person{}, &place{}, &transact{})

	conn.MustExec(db.transactDDL)
	conn.MustExec(db.personDDL)
	conn.MustExec(db.placeDDL)
	conn.MustExec(db.placeVwDDL)
	if !strings.Contains("redshift,bigquery,snowflake,clickhouse", db.name) {
		conn.MustExec(db.placeIndex)
	}
	personColumns, err := conn.GetColumns(db.schema + ".person")
	g.AssertNoError(t, err)
	placeColumns, err := conn.GetColumns(db.schema + ".place")
	g.AssertNoError(t, err)
	transactColumns, err := conn.GetColumns(db.schema + ".transact")
	g.AssertNoError(t, err)

	insCols, err := conn.ValidateColumnNames(personColumns, []string{"first_name", "last_name", "email"})
	g.AssertNoError(t, err)
	personInsertStatement := conn.GenerateInsertStatement(
		db.schema+".person",
		insCols,
		1,
	)

	insCols, err = conn.ValidateColumnNames(placeColumns, []string{"country", "city", "telcode"})
	g.AssertNoError(t, err)
	placeInsertStatement := conn.GenerateInsertStatement(
		db.schema+".place",
		insCols,
		1,
	)

	insCols, err = conn.ValidateColumnNames(transactColumns, []string{"date_time", "description", "amount"})
	g.AssertNoError(t, err)
	transactInsertStatement := conn.GenerateInsertStatement(
		db.schema+".transact",
		insCols,
		1,
	)

	conn.MustExec(personInsertStatement, "Jason", "Moiron", "jmoiron@jmoiron.net")
	conn.MustExec(personInsertStatement, "John", "Doe", "johndoeDNE@gmail.net")
	conn.MustExec(placeInsertStatement, "United States", "New York", 1)
	conn.MustExec(placeInsertStatement, "Hong Kong", nil, 852)
	conn.MustExec(placeInsertStatement, "Singapore", nil, 65)
	conn.MustExec(transactInsertStatement, cast.ToTime("2019-10-10"), "test\" \nproduct", 65.657)
	conn.MustExec(transactInsertStatement, cast.ToTime("2020-10-10"), "new \nproduct", 5.657)

	// Test Streaming
	// streamRec, err := conn.StreamRecords(`select * from person`)
	// g.AssertNoError(t, err)

	// recs := []map[string]interface{}{}
	// for rec := range streamRec {
	// 	recs = append(recs, rec)
	// }
	// assert.Len(t, recs, 2)

	stream, err := conn.StreamRows(g.F(`select * from %s.person`, db.schema))
	g.AssertNoError(t, err)

	rows := [][]interface{}{}
	for row := range stream.Rows() {
		rows = append(rows, row)
	}
	assert.Len(t, rows, 2)

	data, err := conn.Query(g.F(`select * from %s.person`, db.schema))
	g.AssertNoError(t, err)
	assert.Len(t, data.Rows, 2)

	data, err = conn.Query(g.F(`select * from %s.place`, db.schema))
	g.AssertNoError(t, err)
	assert.Len(t, data.Rows, 3)

	data, err = conn.Query(g.F(`select * from %s.transact`, db.schema))
	g.AssertNoError(t, err)
	assert.Len(t, data.Rows, 2)
	assert.Contains(t, []interface{}{65.657, 5.567, 5.657}, cast.ToFloat64(data.Records()[0]["amount"]))

	// GetSchemas
	data, err = conn.GetSchemas()
	g.AssertNoError(t, err)
	assert.Greater(t, len(data.Rows), 0)

	// GetTables
	data, err = conn.GetTables(db.schema)
	g.AssertNoError(t, err)
	assert.Greater(t, len(data.Rows), 0)

	// GetViews
	data, err = conn.GetViews(db.schema)
	g.AssertNoError(t, err)
	assert.Greater(t, len(data.Rows), 0)

	// GetColumns
	columns, err := conn.GetColumns(db.schema + ".person")
	g.AssertNoError(t, err)
	assert.Len(t, columns, 3)
	assert.Contains(t, []string{"text", "varchar(255)", "varchar2", "character varying", "varchar", "text", "string", "string"}, strings.ToLower(columns[0].DbType))

	// GetPrimaryKeys
	if !strings.Contains("redshift,bigquery,snowflake,clickhouse", db.name) {
		data, err = conn.GetPrimaryKeys(db.schema + ".person")
		g.AssertNoError(t, err)
		assert.Len(t, data.Rows, 1)
		assert.Equal(t, "first_name", strings.ToLower(cast.ToString(data.Records()[0]["column_name"])))
	}

	// GetIndexes
	if !strings.Contains("redshift,bigquery,azuredwh,snowflake,sqlite3,clickhouse,duckdb", db.name) {
		data, err = conn.GetIndexes(db.schema + ".place")
		g.AssertNoError(t, err)
		assert.Len(t, data.Rows, 2)
		assert.Equal(t, "city", strings.ToLower(cast.ToString(data.Records()[1]["column_name"])))
	}

	// GetColumnsFull
	data, err = conn.GetColumnsFull(db.schema + ".place")
	g.AssertNoError(t, err)
	assert.Len(t, data.Rows, 3)
	dType := strings.ToLower(cast.ToString(data.Records()[2]["data_type"]))
	assert.Contains(t, []string{"bigint", "number", "decimal", "int64", "fixed", "int64"}, dType)

	// GetDDL of table
	if !strings.Contains("redshift,bigquery,sqlserver,azuresql,azuredwh,duckdb", db.name) {
		ddl, err := conn.GetDDL(db.schema + ".place")
		g.AssertNoError(t, err)
		assert.Equal(t, db.placeDDL, ddl)
	}

	// GetDDL of view
	if !strings.Contains("redshift,bigquery,duckdb", db.name) {
		ddl, err := conn.GetDDL(db.schema + ".place_vw")
		g.AssertNoError(t, err)
		assert.Equal(t, db.placeVwSelect, ddl)
	}

	// load Csv from test file
	csv1 := iop.CSV{Path: "test/test1.csv"}

	stream, err = csv1.ReadStream()
	g.AssertNoError(t, err)

	csvTableName := db.schema + ".test1"
	err = conn.DropTable(csvTableName)
	g.AssertNoError(t, err)

	csvTable, err := ParseTableName(csvTableName, conn.GetType())
	g.AssertNoError(t, err)

	sampleData := iop.NewDataset(stream.Columns)
	sampleData.Rows = stream.Buffer
	ddl, err := conn.GenerateDDL(csvTable, sampleData, false)
	g.AssertNoError(t, err)
	ok := assert.NotEmpty(t, ddl)

	if ok {
		_, err = conn.ExecMulti(ddl)
		if !g.AssertNoError(t, err) {
			return
		}

		// import to database
		conn.SetProp("AWS_BUCKET", os.Getenv("AWS_BUCKET"))
		// err = conn.Begin()
		g.AssertNoError(t, err)
		_, err = conn.BulkImportStream(csvTableName, stream)
		if !g.AssertNoError(t, err) {
			return
		}

		// select back to assert equality
		count, err := conn.GetCount(csvTableName)
		g.AssertNoError(t, err)
		assert.Equal(t, 1000, cast.ToInt(count))

		// err = conn.Commit()
		g.AssertNoError(t, err)
	}

	if t.Failed() {
		return
	}

	// Test Schemata
	schemata, err := conn.GetSchemata(SchemataLevelColumn, db.schema, "")
	g.AssertNoError(t, err)
	sData := schemata.Database().Schemas[strings.ToLower(db.schema)]
	assert.Equal(t, strings.ToLower(db.schema), strings.ToLower(sData.Name))
	assert.Contains(t, sData.Tables, "person")
	assert.Contains(t, sData.Tables, "place_vw")
	personTable := sData.Tables["person"]
	assert.Len(t, personTable.Columns, 3)
	assert.Contains(t, []string{"text", "varchar(255)", "varchar2", "character varying", "varchar", "text", "string", "character varying(255)", "string"}, strings.ToLower(personTable.ColumnsMap()["email"].DbType))
	assert.Equal(t, true, sData.Tables["place_vw"].IsView)
	// assert.EqualValues(t, int64(3), conn.Schemata().Tables[db.schema+".person"].ColumnsMap["email"].Position)
	if t.Failed() {
		return
	}

	// RunAnalysis field_stat
	values := map[string]interface{}{
		"t1":         db.schema + ".place",
		"t2":         db.schema + ".place",
		"t1_field":   "country",
		"t1_fields1": "country",
		"t1_filter":  "1=1",
		"t2_field":   "country",
		"t2_fields1": "country",
		"t2_filter":  "1=1",
		"conds":      `lower(t1.country) = lower(t2.country)`,
	}
	data, err = conn.RunAnalysis("table_join_match", values)
	g.AssertNoError(t, err)
	assert.Len(t, data.Rows, 2)
	assert.Contains(t, []interface{}{0.0, int64(0), "0"}, data.Records()[0]["t1_null_cnt"])
	assert.Equal(t, 100.0, cast.ToFloat64(data.Records()[1]["match_rate"]))

	// RunAnalysisTable field_stat
	m := g.M("tables", []string{db.schema + ".person", db.schema + ".place"})
	data, err = conn.RunAnalysis("table_count", m)
	g.AssertNoError(t, err)
	assert.Len(t, data.Rows, 2)
	assert.Contains(t, []int{2, 3}, cast.ToInt(data.Records()[0]["cnt"]))
	assert.Contains(t, []int{2, 3}, cast.ToInt(data.Records()[1]["cnt"]))

	// RunAnalysisField field_stat_deep
	table, _ := ParseTableName(db.schema+".person", conn.GetType())
	m = g.M("schema", table.Schema, "table", table.Name)
	data, err = conn.RunAnalysis("field_stat_deep", m)
	if g.AssertNoError(t, err) {
		assert.Len(t, data.Rows, 3)
		assert.EqualValues(t, 2, cast.ToInt(data.Records()[0]["tot_cnt"]))
		assert.EqualValues(t, 0, cast.ToInt(data.Records()[1]["f_dup_cnt"]))
	}
	if t.Failed() {
		return
	}

	// Not used
	// columns, err = conn.GetColumnStats(db.schema + ".transact")
	// g.AssertNoError(t, err)
	// assert.Len(t, columns, 9)
	// assert.Contains(t, []string{"date", "datetime"}, columns[0].Type)
	// assert.EqualValues(t, "original_description", strings.ToLower(columns[2].Name))
	// assert.Contains(t, []string{"string", "text"}, columns[2].Type)
	// assert.EqualValues(t, "decimal", columns[3].Type)

	// Extract / Load Test
	if !strings.Contains("redshift,bigquery,sqlite3,sqlserver,azuresql,azuredwh,clickhouse,duckdb", db.name) {
		ELTest(t, db, csvTableName)
		if t.Failed() {
			return
		}
	}

	// Drop all tables
	err = conn.DropTable("person", "place", "transact", "test1")
	g.AssertNoError(t, err)

	if !strings.Contains("redshift,bigquery,sqlite3,azuredwh,clickhouse,duckdb,oracle", db.name) {
		// test sleep function
		sleepSQL := g.R(
			conn.GetTemplateValue("function.sleep"),
			"seconds", "1",
		)
		dd, err := conn.Query(sleepSQL)
		g.AssertNoError(t, err)
		assert.Greater(t, dd.Duration, 1.0)

		// Test cancel query
		cancelDone := make(chan bool)
		ctx, cancel := context.WithCancel(conn.Context().Ctx)
		go func() {
			_, err := conn.QueryContext(ctx, sleepSQL)
			assert.Error(t, err)
			cancelDone <- true
		}()

		time.Sleep(100 * time.Millisecond)
		cancel()
		<-cancelDone // wait for cancel to be done
	}

}

func ELTest(t *testing.T, db *testDB, srcTable string) {
	tgtTable := srcTable + "2"

	// var srcConn, tgtConn PostgresConn
	srcConn, err := NewConn(db.URL, db.propStrs...)
	g.AssertNoError(t, err)
	tgtConn, err := NewConn(db.URL, db.propStrs...)
	g.AssertNoError(t, err)

	err = srcConn.Connect()
	g.AssertNoError(t, err)

	err = tgtConn.Connect()
	g.AssertNoError(t, err)

	sTable, _ := ParseTableName(srcTable, srcConn.GetType())
	tTable, _ := ParseTableName(tgtTable, tgtConn.GetType())

	ddl, err := srcConn.GetDDL(srcTable)
	g.AssertNoError(t, err)
	assert.NotEmpty(t, ddl)
	newDdl := strings.Replace(ddl, sTable.Name, tTable.Name, 1)
	if strings.Contains("oracle,snowflake", db.name) {
		newDdl = strings.Replace(
			ddl, strings.ToUpper(sTable.Name),
			strings.ToUpper(tTable.Name), 1,
		)
	}

	err = tgtConn.DropTable(tgtTable)
	g.AssertNoError(t, err)

	_, err = tgtConn.Exec(newDdl)
	g.AssertNoError(t, err)

	stream, err := srcConn.StreamRows(`select * from ` + srcTable)
	g.AssertNoError(t, err)

	if g.AssertNoError(t, err) {
		_, err = tgtConn.InsertBatchStream(tgtTable, stream)
		g.AssertNoError(t, err)

		m := g.M("tables", []string{srcTable, tgtTable})
		data, err := tgtConn.RunAnalysis("table_count", m)
		if g.AssertNoError(t, err) {
			assert.Equal(t, data.Records()[0]["cnt"], data.Records()[1]["cnt"])
		}
	}

	// use Bulk
	_, err = tgtConn.Query("delete from " + tgtTable)
	g.AssertNoError(t, err)

	stream, err = srcConn.BulkExportStream(Table{SQL: `select * from ` + srcTable, Dialect: srcConn.GetType()})
	g.AssertNoError(t, err)

	if err == nil {
		_, err = tgtConn.BulkImportStream(tgtTable, stream)
		g.AssertNoError(t, err)

		m := g.M("tables", []string{srcTable, tgtTable})
		data, err := tgtConn.RunAnalysis("table_count", m)
		if g.AssertNoError(t, err) {
			assert.Equal(t, data.Records()[0]["cnt"], data.Records()[1]["cnt"])
		}
	}

	err = tgtConn.DropTable(tgtTable)
	g.AssertNoError(t, err)

	srcConn.Close()
	tgtConn.Close()

}

func tInsertStreamLarge(t *testing.T, conn Connection, data iop.Dataset, tableName string) {
	start := time.Now()
	getRate := func(cnt uint64) string {
		return humanize.Commaf(math.Round(cast.ToFloat64(cnt) / time.Since(start).Seconds()))
	}

	df, err := iop.MakeDataFlow(data.Stream())
	g.AssertNoError(t, err)

	cnt, err := conn.BulkImportFlow(tableName, df)
	g.AssertNoError(t, err)

	g.Debug("inserted %d rows [%s r/s]", cnt, getRate(cnt))
}

func tSelectStreamLarge(t *testing.T, conn Connection, tableName string, dfMult int) (count int64) {
	start := time.Now()
	getRate := func(cnt int64) string {
		return humanize.Commaf(math.Round(cast.ToFloat64(cnt) / time.Since(start).Seconds()))
	}
	table, _ := ParseTableName(tableName, conn.GetType())
	UseBulkExportFlowCSV = false
	df, err := conn.BulkExportFlow(table)
	if !g.AssertNoError(t, err) {
		return
	}
	for ds := range df.StreamCh {
		for range ds.Rows() {
			// do nothing
		}
		ds.SetEmpty()
		g.AssertNoError(t, ds.Err())
	}
	count = cast.ToInt64(df.Count())
	assert.True(t, df.IsEmpty())
	df.Close()
	g.Debug("selected %d rows [%s r/s]", count, getRate(count))
	return count
}

// generate large dataset or use cache
func generateLargeDataset(path string, numRows int) (data iop.Dataset) {

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		// path exists
		data, err = iop.ReadCsv(path)
		if numRows == len(data.Rows) {
			return data
		}
		os.Remove(path)
	}

	type FakeField struct {
		name string
		gen  func() interface{}
	}

	fieldsFunc := []*FakeField{
		{"name", func() interface{} { return faker.Name().Name() }},
		{"url", func() interface{} { return faker.Internet().Url() }},
		{"date_time", func() interface{} { return faker.Date().Forward(100 * time.Minute).Format("2006-01-02 15:04:05") }},
		{"address", func() interface{} { return faker.Address().SecondaryAddress() }},
		{"price", func() interface{} { return faker.Commerce().Price() }},
		{"my_int", func() interface{} { return faker.Number().NumberInt64(5) }},
		{"email", func() interface{} { return faker.Internet().Email() }},
		{"creditcardexpirydate", func() interface{} { return faker.Date().Forward(1000000 * time.Minute).Format("2006-01-02") }},
		{"latitude", func() interface{} { return faker.Address().Latitude() }},
		{"longitude", func() interface{} { return faker.Address().Longitude() }},
	}

	makeRow := func() (row []interface{}) {
		row = make([]interface{}, len(fieldsFunc))
		c := 0
		for _, ff := range fieldsFunc {
			row[c] = ff.gen()
			c++
		}

		return row
	}

	getFields := func() (fields []string) {
		fields = make([]string, len(fieldsFunc))
		i := 0
		for _, ff := range fieldsFunc {
			fields[i] = ff.name
			i++
		}
		return
	}

	data = iop.NewDataset(nil)
	data.Rows = make([][]interface{}, numRows)
	data.SetFields(getFields())

	for i := 0; i < 50; i++ {
		data.Rows[i] = makeRow()
	}

	for i := 50; i < numRows; i++ {
		data.Rows[i] = data.Rows[i%50]
	}

	file, _ := os.Create(path)
	_, err := data.WriteCsv(file)
	if err != nil {
		log.Fatal(g.Error(err, "Could not create file: "+path))
	}

	return data

}

func TestLargeDataset(t *testing.T) {

	numRows := 100 * 1000
	data := generateLargeDataset("/tmp/LargeDataset.csv", numRows)
	data.InferColumnTypes()

	dbs := []*testDB{
		DBs["postgres"],
		DBs["mysql"],
		DBs["oracle"],
		DBs["clickhouse"],
		// DBs["redshift"],
		DBs["sqlserver"],
		// DBs["azuresql"],
		// DBs["azuredwh"],
		DBs["snowflake"],
		DBs["bigquery"],
		DBs["sqlite3"],
		DBs["duckdb"],
	}
	// test snowflake Azure and AWS
	DBs["snowflake_aws"] = &testDB{
		name:   "snowflake-aws",
		URL:    os.Getenv("SNOWFLAKE_URL") + "&copy_method=AWS",
		schema: "PUBLIC",
	}
	DBs["snowflake_azure"] = &testDB{
		name:   "snowflake-azure",
		URL:    os.Getenv("SNOWFLAKE_URL") + "&copy_method=AZURE",
		schema: "PUBLIC",
	}

	// dbs = []*testDB{DBs["sqlite3"], DBs["duckdb"]}

	ctx := g.NewContext(context.Background(), 5)
	doTest := func(db *testDB) {
		defer ctx.Wg.Write.Done()
		os.Setenv("FILE_MAX_ROWS", "13000")
		conn, err := connect(db)
		ok := g.AssertNoError(t, err)
		if !ok {
			return
		}
		defer conn.Close()
		g.Info("START - testing large file for %s", db.name)
		defer g.Info("END - testing large file for %s", db.name)

		tableName := db.schema + ".test1"
		err = conn.DropTable(tableName)
		g.AssertNoError(t, err)

		table, err := ParseTableName(tableName, conn.GetType())
		g.AssertNoError(t, err)

		ddl, err := conn.GenerateDDL(table, data, false)
		g.AssertNoError(t, err)

		_, err = conn.ExecMulti(ddl)
		g.AssertNoError(t, err)
		tInsertStreamLarge(t, conn, data, tableName)

		cnt, err := conn.GetCount(tableName)
		g.AssertNoError(t, err)
		if !assert.EqualValues(t, numRows, cnt, "Got %d", cnt) {
			return
		}

		dfMult := 1
		cnt = tSelectStreamLarge(t, conn, tableName, dfMult)
		assert.EqualValues(t, numRows*dfMult, cnt)

		err = conn.DropTable(tableName)
		g.AssertNoError(t, err)

	}

	testSnowflake := func() {
		defer ctx.Wg.Write.Done()
		ctx.Wg.Write.Add()
		doTest(DBs["snowflake"])
		ctx.Wg.Write.Add()
		doTest(DBs["snowflake_aws"])
		ctx.Wg.Write.Add()
		doTest(DBs["snowflake_azure"])
	}

	for _, db := range dbs {
		ctx.Wg.Write.Add()
		if db.name == "snowflake" {
			go testSnowflake()
		} else {
			go doTest(db)
		}
	}
	ctx.Wg.Write.Wait()
}

func TestURL(t *testing.T) {
	url, err := dburl.Parse(os.Getenv("SNOWFLAKE_URL"))
	if err != nil {
		return
	}
	g.P(url)
	// g.P(url.Query())
}

func TestExport(t *testing.T) {
	db := DBs["bigquery"]
	conn, err := NewConn(db.URL)
	g.AssertNoError(t, err)
	table, _ := ParseTableName(`proven-cider-633.pg_home.bank_mint_transactions`, conn.GetType())
	_, err = conn.BulkExportFlow(table)
	g.AssertNoError(t, err)
}

func TestMultiStatement(t *testing.T) {
	db := DBs["oracle"]
	conn, err := NewConn(db.URL)
	g.AssertNoError(t, err)
	sql := `select 1 from dual ;
	-- ;
	select 2 as n, ';' as t, ' '' /*' as t2 from dual
	/* ;
	 hello
	*/;
	select 'a' done from dual
	;

	`
	_, err = conn.Exec(sql)
	g.AssertNoError(t, err)

	db = DBs["bigquery"]
	conn, err = NewConn(db.URL)
	g.AssertNoError(t, err)
	_, err = conn.Exec("select 1 as a; select 2 /* hey; */ as a; -- sselect")
	g.AssertNoError(t, err)
}

func TestPasswordSSH(t *testing.T) {
	// with password
	dbURL := "POSTGRES_URL"
	// sshURL := "ssh://user:hello@bionic:2222"
	sshURL := os.Getenv("SSH_TEST_PASSWD_URL")
	conn, err := NewConn(dbURL, "SSH_TUNNEL="+sshURL)
	g.AssertNoError(t, err)
	err = conn.Connect()
	g.AssertNoError(t, err)
	conn.Close()
}

func TestPrivateKeySSH(t *testing.T) {
	// with private key
	dbURLs := []string{
		"POSTGRES_URL",
		"MSSQL_URL",
		"MYSQL_URL",
		"ORACLE_URL",
	}
	for _, dbURL := range dbURLs {
		// sshURL := "ssh://user@bionic:2222"
		sshURL := os.Getenv("SSH_TEST_PRVKEY_URL")
		conn, err := NewConn(
			dbURL, "SSH_TUNNEL="+sshURL,
			"SSH_PRIVATE_KEY=/root/.ssh/id_rsa",
		)
		g.AssertNoError(t, err)
		err = conn.Connect()
		g.AssertNoError(t, err)
		conn.Close()
	}
}

// Secret managers can store a PEM on one line (the Azure portal does this).
func TestGetEncodedPrivateKeyOneLine(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	pemStr := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))

	want, err := getEncodedPrivateKey(pemStr, "")
	require.NoError(t, err)

	trimmed := strings.TrimSpace(pemStr)
	cases := map[string]string{
		"spaces":       strings.ReplaceAll(trimmed, "\n", " "),
		"no separator": strings.ReplaceAll(trimmed, "\n", ""),
		"escaped":      strings.ReplaceAll(trimmed, "\n", `\n`),
		"escaped crlf": strings.ReplaceAll(trimmed, "\n", `\r\n`),
		"crlf":         strings.ReplaceAll(trimmed, "\n", "\r\n"),
	}
	for name, in := range cases {
		got, err := getEncodedPrivateKey(in, "")
		if assert.NoError(t, err, name) {
			assert.Equal(t, want, got, name)
		}
	}

	pkcs1 := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	_, err = getEncodedPrivateKey(strings.ReplaceAll(strings.TrimSpace(pkcs1), "\n", " "), "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "PKCS#1")
}

func testOracleClob(t *testing.T) {
	conn, err := NewConn("ORACLE_URL")
	g.AssertNoError(t, err)
	err = conn.Connect()
	g.AssertNoError(t, err)

	// sql := `select *	from dba_hist_sqltext`
	sql := `select * from SYS.METASTYLESHEET where rownum < 10`
	data, err := conn.Query(sql)
	g.AssertNoError(t, err)
	g.P(data.Rows[0])
}

func TestCastColumnsForSelect(t *testing.T) {
	db := DBs["postgres"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	err = conn.DropTable(`public.tgt1`, `public.src1`)
	_, err = conn.Exec(`
	create table public.tgt1 (
		"CoL1" varchar(100),
		col1b varchar(100),
		col2 int,
		col3 timestamp,
		col3b timestamp,
		col4 numeric(10,3),
		"COL5" varchar(40)
	)
	`)
	g.AssertNoError(t, err)

	_, err = conn.Exec(`
	create table public.src1 (
		col1 varchar(50),
		col3 timestamp,
		col2 bigint,
		col4 float,
		col5 varchar(50)
	)
	`)
	g.AssertNoError(t, err)

	tgtColumns, err := conn.GetColumns(`public.tgt1`)
	g.AssertNoError(t, err)
	srcColumns, err := conn.GetColumns(`public.src1`)
	g.AssertNoError(t, err)

	assert.EqualValues(t, 7, len(tgtColumns))
	assert.EqualValues(t, 5, len(srcColumns))

	tgtFields, err := conn.ValidateColumnNames(
		tgtColumns,
		srcColumns.Names(),
	)
	g.AssertNoError(t, err)

	assert.EqualValues(t, 5, len(tgtFields))
	assert.EqualValues(t, `"CoL1"`, tgtFields[0])

	g.P(tgtFields)

	srcFields := conn.CastColumnsForSelect(srcColumns, tgtColumns)
	assert.EqualValues(t, len(tgtFields), len(srcFields))
	g.P(srcFields)

	err = conn.DropTable(`public.tgt1`, `public.src1`)
	g.AssertNoError(t, err)
}

func TestGetSQLColumnsLarge(t *testing.T) {
	conn, err := NewConn(os.Getenv("PG_BIONIC_URL"))
	// conn, err := NewConn(DBs["bigquery"].URL)
	if !g.AssertNoError(t, err) {
		return
	}

	err = conn.Connect()
	g.AssertNoError(t, err)

	// sql := `select * from public.ccxt_price_second limit 500000`
	sql := Table{SQL: `select * from crypto.ccxt_price_second limit 500000`}
	cols, err := conn.GetSQLColumns(sql)
	g.AssertNoError(t, err)
	g.P(cols)
}

func TestSchema(t *testing.T) {
	db := DBs["snowflake"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	data, err := conn.GetSchemas()
	g.AssertNoError(t, err)
	g.P(data)
}

func TestQuery(t *testing.T) {
	db := DBs["bigquery"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	// data, err := conn.Query(`select * from main.test1`)
	// g.AssertNoError(t, err)
	// assert.Len(t, data.Rows, 1000)

	// data, err := conn.Query(`select count(*) from main.test1`)
	// g.AssertNoError(t, err)
	// g.P(data.Rows)

	// rows := conn.Db().QueryRowx(`select count(*) from main.test1`)
	// g.AssertNoError(t, rows.Err())
	// values, err := rows.SliceScan()
	// g.AssertNoError(t, err)
	// g.P(values)

	count, err := conn.GetCount("public.test1")
	g.AssertNoError(t, err)
	assert.Equal(t, 1000, cast.ToInt(count))
}

func TestDecimal(t *testing.T) {
	db := DBs["postgres"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	err = conn.DropTable(`public.table1`)
	g.AssertNoError(t, err)

	_, err = conn.Exec(`
	create table public.table1 (
		col1 numeric(30,9)
	)
	`)
	g.AssertNoError(t, err)

	_, err = conn.Exec(`insert into public.table1 values(1032.442)`)
	g.AssertNoError(t, err)
	_, err = conn.Exec(`commit`)
	g.AssertNoError(t, err)

	result, err := conn.Db().Queryx(`select col1 from public.table1`)
	g.AssertNoError(t, err)
	result.Next()
	var val interface{}
	result.Scan(&val)
	g.P(val)
	g.P(cast.ToString(val))

	decReplRegex := regexp.MustCompile(`^(\d*[\d.]*?)\.?0*$`)
	nVal := decReplRegex.ReplaceAllString(cast.ToString(val), "$1")
	g.P(nVal)
	err = conn.DropTable(`public.table1`)

}

func TestStageSnowflake(t *testing.T) {
	db := DBs["snowflake"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	fileName := "test1.1.csv.gz"
	filePath, _ := filepath.Abs("test/test1.1.csv.gz")
	_, err = conn.Exec(g.F("PUT file://%s @~", filePath))
	g.AssertNoError(t, err)

	data, err := conn.Query("LIST @~")
	g.AssertNoError(t, err)
	g.P(data.Records())
	names := data.ColValuesStr(0)
	found := false
	for _, name := range names {
		if name == fileName {
			found = true
		}
	}
	assert.True(t, found)

	// Not implemented yet: https://github.com/snowflakedb/gosnowflake/search?q=SNOW-206124
	// _, err = conn.Exec(g.F("GET @~/%s file:///tmp/", fileName))
	// g.AssertNoError(t, err)

	// assert.True(t, g.PathExists("/tmp/test1.1.csv.gz"))

	_, err = conn.Exec(g.F("REMOVE @~/%s", fileName))
	g.AssertNoError(t, err)
}

func testSnowflakeAuth(t *testing.T) {
	url := "snowflake://&authenticator=externalbrowser"
	conn, err := NewConn(url)
	// conn, err := NewConn(DBs["bigquery"].URL)
	if !g.AssertNoError(t, err) {
		return
	}

	err = conn.Connect()
	g.AssertNoError(t, err)

	// data, err := conn.Query(`show columns in database "BIDB"`)
	// g.AssertNoError(t, err)
	// g.Debug("got %d columns", len(data.Rows))

	schemata, err := conn.GetSchemata(SchemataLevelColumn, "", "")
	g.AssertNoError(t, err)
	g.Debug("found %d tables totalling %d columns", len(schemata.Tables()), len(schemata.Columns()))

}

func TestSchemataAll(t *testing.T) {
	db := DBs["bigquery"]
	conn, err := connect(db)

	if !g.AssertNoError(t, err) {
		return
	}

	err = conn.Connect()
	g.AssertNoError(t, err)

	schemata, err := conn.GetSchemata(SchemataLevelColumn, "public", "place_vw")
	// schemata, err := GetSchemataAll(conn)
	g.AssertNoError(t, err)
	g.P(schemata)
	_ = schemata

}

func TestBigTable(t *testing.T) {
	// https://console.cloud.google.com/bigtable/instances?project=proven-cider-633

	db := DBs["bigtable"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	tableName := "test_table3"
	numRows := 10 * 1000

	// // drop if exists
	// err = conn.DropTable(tableName)
	// if !g.AssertNoError(t, err) {
	// 	return
	// }

	// // create table
	g.Debug("Creating table")
	query := BigTableQuery{
		Action:         BTCreateTable,
		Table:          tableName,
		ColumnFamilies: []string{"default"},
	}
	_, err = conn.Exec(g.Marshal(query))
	if !g.AssertNoError(t, err) {
		return
	}

	// tables, err := conn.GetTables("")
	// if !g.AssertNoError(t, err) {
	// 	return
	// }
	// g.P(tables.Rows)

	// columns, err := conn.GetColumns(tableName)
	// if !g.AssertNoError(t, err) {
	// 	return
	// }
	// g.P(columns.Names())

	// // insert data
	g.Debug("Inserting data")
	data := generateLargeDataset("/tmp/MediumDataset.csv", numRows)
	count, err := conn.InsertBatchStream(tableName, data.Stream())
	assert.Equal(t, numRows, count)
	if !g.AssertNoError(t, err) {
		return
	}

	// read table
	g.Debug("Reading data")
	table, _ := ParseTableName(tableName, conn.GetType())
	ds, err := conn.BulkExportStream(table)
	if !g.AssertNoError(t, err) {
		return
	}

	data1, err := ds.Collect(0)
	// g.PP(data1.Columns)
	g.P(data1.Columns.Names())
	g.P(data1.Rows[0])
	assert.EqualValues(t, numRows, len(data1.Rows))
	g.AssertNoError(t, err)

}

func TestConcurrentDuckDb(t *testing.T) {

	db := DBs["duckdb"]
	conn1, err := connect(db)
	g.AssertNoError(t, err)
	conn2, err := connect(db)
	g.AssertNoError(t, err)

	c := g.NewContext(context.Background())
	c.Wg.Read.Add()
	go func() {
		defer c.Wg.Read.Done()
		data, err := conn1.Query("select 1 as a")
		g.AssertNoError(t, err)
		g.PP(data.Records())
	}()

	c.Wg.Read.Add()
	go func() {
		defer c.Wg.Read.Done()
		data, err := conn2.Query("select 1 as b")
		g.AssertNoError(t, err)
		g.PP(data.Records())
	}()

	c.Wg.Read.Wait()

}

func TestParseURL(t *testing.T) {
	u, err := url.Parse("sqlserver://myuser:mypass@host.ip?database=master")
	g.AssertNoError(t, err)
	g.Info(g.Marshal(u))
}

func TestInteractiveDuckDb(t *testing.T) {
	var err error

	// db := DBs["montherduck"]
	db := DBs["duckdb"]
	conn, err := connect(db)
	g.AssertNoError(t, err)

	assert.True(t, cast.ToBool(conn.GetProp("interactive")))

	data, err := conn.Query("select 1 as a union all select 2 as a")
	g.AssertNoError(t, err)
	assert.NotEmpty(t, data.Records())

	data, err = conn.Query("select 1 ,,,")
	assert.Error(t, err)

	data, err = conn.Query("select 33333 33 33!")
	assert.Error(t, err)

	_, err = conn.Exec("select 33333 33 33!")
	assert.Error(t, err)
}

func TestInteractiveMotherDuck(t *testing.T) {
	cmd := exec.Command("~/duckdb/0.8.1/duckdb", "-csv", "-cmd", "pragma version", "md:")
	cmd.Env = append(os.Environ(), "motherduck_token="+os.Getenv("MOTHERDUCK_TOKEN"))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		log.Fatalln("Error creating the stdin pipe :", err)
	}

	stdOutReader, err := cmd.StdoutPipe()
	if err != nil {
		log.Fatalln("Error creating the stdout pipe :", err)
	}
	_ = stdOutReader

	stdErrReader, err := cmd.StderrPipe()
	if err != nil {
		log.Fatalln("Error creating the stderr pipe :", err)
	}

	go io.Copy(os.Stdout, stdOutReader)
	go io.Copy(os.Stderr, stdErrReader)

	go func() {
		io.Copy(stdin, strings.NewReader("use my_db;\n"))
		io.Copy(stdin, strings.NewReader("PRAGMA version;\n"))
		io.Copy(stdin, strings.NewReader("select Count(1) from main.test1;\n"))
		// io.Copy(stdin, strings.NewReader("select 2,,, as a;\n"))
		io.Copy(stdin, strings.NewReader("PRAGMA version;\n"))
		io.Copy(stdin, strings.NewReader(".quit\n"))
		// io.Copy(stdin, strings.NewReader(".quit\n"))
		// io.Copy(stdin, strings.NewReader("set -m\n"))
		// io.Copy(stdin, strings.NewReader("/usr/bin/python3\n"))
		// io.Copy(stdin, strings.NewReader("print('hey')\n"))
	}()

	g.Info("start")
	err = cmd.Run()
	if err != nil {
		log.Fatalln("Error while running :", err)
	}
}

func newTestRedshiftConn(t *testing.T) *RedshiftConn {
	t.Helper()
	conn, err := NewConnContext(
		context.Background(),
		"redshift://testuser:testpass@testhost.example.com:5439/testdb",
	)
	if err != nil {
		t.Fatalf("could not create redshift conn: %s", err)
	}
	rs, ok := conn.(*RedshiftConn)
	if !ok {
		t.Fatalf("expected *RedshiftConn, got %T", conn)
	}
	return rs
}

// ensureAWSCredentials should short-circuit when explicit credentials are provided,
// without attempting to load from the AWS credential chain.
func TestRedshiftEnsureAWSCredentialsExplicit(t *testing.T) {
	conn := newTestRedshiftConn(t)
	conn.SetProp("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	conn.SetProp("AWS_SECRET_ACCESS_KEY", "secretkey")

	ok, err := conn.ensureAWSCredentials()
	assert.NoError(t, err)
	assert.True(t, ok)
}

// ensureAWSCredentials should honor USE_ENVIRONMENT=false and not attempt the chain.
func TestRedshiftEnsureAWSCredentialsOptedOut(t *testing.T) {
	for _, val := range []string{"false", "FALSE", "0", "no"} {
		conn := newTestRedshiftConn(t)
		conn.SetProp("USE_ENVIRONMENT", val)

		ok, err := conn.ensureAWSCredentials()
		assert.NoError(t, err, val)
		assert.False(t, ok, val)
	}
}

func TestRedshiftMakeCopyCredentialString(t *testing.T) {
	t.Run("static credentials with session token", func(t *testing.T) {
		conn := newTestRedshiftConn(t)
		conn.SetProp("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
		conn.SetProp("AWS_SECRET_ACCESS_KEY", "secretkey")
		conn.SetProp("AWS_SESSION_TOKEN", "sessiontoken")

		cred := conn.makeCopyCredentialString()
		assert.Equal(t,
			"credentials 'aws_access_key_id=AKIAEXAMPLE;aws_secret_access_key=secretkey;token=sessiontoken'",
			cred,
		)
	})

	t.Run("iam role arn", func(t *testing.T) {
		conn := newTestRedshiftConn(t)
		conn.SetProp("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/MyRole")

		cred := conn.makeCopyCredentialString()
		assert.Equal(t,
			"iam_role 'arn:aws:iam::123456789012:role/MyRole'",
			cred,
		)
	})

	t.Run("iam role default", func(t *testing.T) {
		conn := newTestRedshiftConn(t)
		conn.SetProp("AWS_ROLE_ARN", "default")

		cred := conn.makeCopyCredentialString()
		assert.Equal(t, "iam_role default", cred)
	})
}

// getS3Props should include the region and propagate explicit credentials.
func TestRedshiftGetS3Props(t *testing.T) {
	conn := newTestRedshiftConn(t)
	conn.SetProp("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	conn.SetProp("AWS_SECRET_ACCESS_KEY", "secretkey")
	conn.SetProp("AWS_REGION", "eu-west-1")

	props := conn.getS3Props()
	joined := strings.Join(props, " ")

	assert.Contains(t, joined, "ACCESS_KEY_ID=AKIAEXAMPLE")
	assert.Contains(t, joined, "SECRET_ACCESS_KEY=secretkey")
	assert.Contains(t, joined, "REGION=eu-west-1")
}

// redactCredentials should mask all AWS secrets, and leave the SQL intact
// when a credential prop is unset (an empty value must not match everywhere).
func TestRedshiftRedactCredentials(t *testing.T) {
	conn := newTestRedshiftConn(t)
	conn.SetProp("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	conn.SetProp("AWS_SECRET_ACCESS_KEY", "secretkey")
	conn.SetProp("AWS_SESSION_TOKEN", "sessiontoken")

	sql := "unload ('select 1') to 's3://b/p' credentials 'aws_access_key_id=AKIAEXAMPLE;aws_secret_access_key=secretkey;token=sessiontoken'"
	clean := conn.redactCredentials(sql)

	assert.NotContains(t, clean, "AKIAEXAMPLE")
	assert.NotContains(t, clean, "secretkey")
	assert.NotContains(t, clean, "sessiontoken")
	assert.Contains(t, clean, "s3://b/p")

	// AWS_ROLE_ARN is unset here, so the SQL must not be mangled
	conn2 := newTestRedshiftConn(t)
	conn2.SetProp("USE_ENVIRONMENT", "false")
	assert.Equal(t, sql, conn2.redactCredentials(sql))
}

// env.Clean should mask the session token under either property name.
func TestCleanRedactsSessionToken(t *testing.T) {
	props := map[string]string{
		"aws_session_token":     "tokenABC",
		"aws_secret_access_key": "secretXYZ",
	}
	line := "copy tbl from 's3://b/p' credentials 'aws_secret_access_key=secretXYZ;token=tokenABC'"
	clean := env.Clean(props, line)

	assert.NotContains(t, clean, "tokenABC")
	assert.NotContains(t, clean, "secretXYZ")
}

// The change_capture_soft soft-mark guard must be NULL-safe on every dialect.
// Target rows loaded before CDC started have a NULL _sling_synced_op, and
// `_sling_synced_op != 'D'` evaluates to NULL (not TRUE) for those rows, so a
// bare comparison silently skips them and deletes are never recorded.
func TestSoftMergeGuardIsNullSafe(t *testing.T) {
	types := []dbio.Type{
		dbio.TypeDbPostgres, dbio.TypeDbRedshift, dbio.TypeDbSnowflake,
		dbio.TypeDbBigQuery, dbio.TypeDbSQLServer, dbio.TypeDbDuckDb,
		dbio.TypeDbMySQL, dbio.TypeDbMariaDB, dbio.TypeDbClickhouse,
		dbio.TypeDbSQLite, dbio.TypeDbOracle, dbio.TypeDbDatabricks,
		dbio.TypeDbStarRocks, dbio.TypeDbD1, dbio.TypeDbExasol, dbio.TypeDbHana,
	}

	for _, ty := range types {
		tmpl, err := ty.Template()
		if !assert.NoError(t, err, ty) {
			continue
		}

		sql := tmpl.Core["merge_change_capture_soft"]
		if strings.TrimSpace(sql) == "" || sql == "null" {
			continue // dialect does not support the strategy
		}

		// locate the soft-mark statement (the one setting _sling_synced_op = 'D')
		var mark string
		for _, stmt := range strings.Split(sql, ";") {
			up := strings.ReplaceAll(strings.ToUpper(stmt), `"`, "")
			if strings.Contains(up, "UPDATE") && strings.Contains(up, "_SLING_SYNCED_OP = 'D'") {
				mark = stmt
				break
			}
		}

		if assert.NotEmpty(t, mark, "%s: no soft-mark statement found", ty) {
			assert.Contains(t, strings.ToUpper(mark), "COALESCE",
				"%s: soft-mark guard is not NULL-safe:\n%s", ty, mark)
		}
	}
}

func TestAthenaMergeTemplates(t *testing.T) {
	tmpl, err := dbio.TypeDbAthena.Template()
	assert.NoError(t, err)
	assert.Equal(t, "update_insert", tmpl.Variable["default_merge_strategy"])

	vars := map[string]string{
		"src_table":                "sling_test.src_tmp",
		"tgt_table":                "sling_test.tgt",
		"src_tgt_pk_equal":         `src."id" = tgt."id"`,
		"pk_fields":                `"id"`,
		"src_pk_fields":            `"id"`,
		"set_fields":               `"name" = src."name"`,
		"set_fields_casted":        `"name" = src."name"`,
		"insert_fields":            `"id", "name"`,
		"src_insert_fields":        `src."id", src."name"`,
		"src_insert_fields_casted": `src."id", src."name"`,
		"src_fields":               `"id", "name"`,
	}

	render := func(strategy string) []string {
		sql := tmpl.Core["merge_"+strategy]
		if !assert.NotEmpty(t, sql, strategy) {
			return nil
		}
		args := []string{}
		for k, v := range vars {
			args = append(args, k, v)
		}
		sql = g.R(sql, args...)
		assert.NotContains(t, sql, "{", strategy)

		stmts := []string{}
		for _, stmt := range strings.Split(sql, ";") {
			stmt = strings.TrimSpace(stmt)
			if stmt == "" {
				continue
			}
			up := strings.ToUpper(stmt)
			assert.True(t, strings.HasPrefix(up, "MERGE INTO") || strings.HasPrefix(up, "INSERT INTO"),
				"%s: unexpected statement: %s", strategy, stmt)
			assert.NotRegexp(t, `(?i)^(DELETE FROM|UPDATE)\s+\S+\s+\w+`, stmt, strategy)
			stmts = append(stmts, stmt)
		}
		return stmts
	}

	for _, strategy := range []string{"update", "update_insert", "delete_insert", "change_capture", "change_capture_soft"} {
		stmts := render(strategy)
		if strategy == "delete_insert" {
			assert.Len(t, stmts, 2, strategy)
		} else {
			assert.Len(t, stmts, 1, strategy)
		}
	}

	cc := strings.Join(render("change_capture"), "\n")
	assert.Contains(t, cc, "ROW_NUMBER()")
	assert.NotContains(t, cc, "WHERE _sling_synced_op != 'D'")
	assert.Contains(t, cc, "WHEN MATCHED AND src._sling_synced_op = 'D' THEN DELETE")
	assert.Contains(t, cc, "WHEN NOT MATCHED AND src._sling_synced_op != 'D'")

	soft := strings.Join(render("change_capture_soft"), "\n")
	assert.Contains(t, soft, "THEN UPDATE SET _sling_synced_at")
	assert.NotContains(t, soft, "THEN DELETE")
}

func TestAthenaEnsureQuotes(t *testing.T) {
	conn := &AthenaConn{}
	cases := []struct{ name, in, out string }{
		{"delete", "delete from `s`.`t` where `id` = 1", `delete from "s"."t" where "id" = 1`},
		{"merge", "merge into `s`.`t` tgt using (select 1 as `id`) src on (src.`id` = tgt.`id`) when matched then delete", `merge into "s"."t" tgt using (select 1 as "id") src on (src."id" = tgt."id") when matched then delete`},
		{"merge after comment", "-- c\nMERGE INTO `s`.`t` tgt USING x", "-- c\nMERGE INTO \"s\".\"t\" tgt USING x"},
		{"insert", "insert into `s`.`t` (`id`) values (1)", `insert into "s"."t" ("id") values (1)`},
		{"select (stream path)", "select `id` from `s`.`t`", `select "id" from "s"."t"`},
		{"ddl column deleted_from", "create table `s`.`t` (`deleted_from` string)", "create table `s`.`t` (`deleted_from` string)"},
		{"drop table", "drop table if exists `s`.`t` purge", "drop table if exists `s`.`t` purge"},
	}
	for _, c := range cases {
		assert.Equal(t, c.out, conn.ensureQuotes(c.in), c.name)
	}
}

func TestAthenaTableFormat(t *testing.T) {
	respond := map[string]string{
		"iceberg_upper": `{"TableMetadata":{"Name":"x","TableType":"EXTERNAL_TABLE","Parameters":{"table_type":"ICEBERG"}}}`,
		"iceberg_lower": `{"TableMetadata":{"Name":"x","TableType":"EXTERNAL_TABLE","Parameters":{"table_type":"iceberg"}}}`,
		"hive":          `{"TableMetadata":{"Name":"x","TableType":"EXTERNAL_TABLE","Parameters":{"classification":"parquet"}}}`,
		"view":          `{"TableMetadata":{"Name":"x","TableType":"VIRTUAL_VIEW","Parameters":{}}}`,
	}
	var gotDatabase string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		in := g.M()
		g.Unmarshal(string(body), &in)
		gotDatabase = cast.ToString(in["DatabaseName"])
		name := cast.ToString(in["TableName"])
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		switch name {
		case "missing":
			w.Header().Set("X-Amzn-Errortype", "MetadataException")
			w.WriteHeader(400)
			w.Write([]byte(`{"__type":"MetadataException","Message":"Table missing not found."}`))
		case "denied":
			w.Header().Set("X-Amzn-Errortype", "AccessDeniedException")
			w.WriteHeader(400)
			w.Write([]byte(`{"__type":"AccessDeniedException","Message":"not allowed"}`))
		default:
			w.Write([]byte(respond[name]))
		}
	}))
	defer srv.Close()

	conn := &AthenaConn{}
	conn.BaseConn.Type = dbio.TypeDbAthena
	conn.context = g.NewContext(context.Background())
	conn.properties = map[string]string{"schema": "prop_schema"}
	conn.Client = athena.New(athena.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		Credentials:  credentials.NewStaticCredentialsProvider("k", "s", ""),
	})

	cases := []struct {
		table  string
		format AthenaTableFormat
	}{
		{"iceberg_upper", AthenaTableFormatIceberg},
		{"iceberg_lower", AthenaTableFormatIceberg},
		{"hive", AthenaTableFormatHive},
		{"view", AthenaTableFormatView},
		{"missing", AthenaTableFormatNone},
	}
	for _, c := range cases {
		format, err := conn.TableFormat(context.Background(), Table{Schema: "s", Name: c.table})
		assert.NoError(t, err, c.table)
		assert.Equal(t, c.format, format, c.table)
		assert.Equal(t, "s", gotDatabase)
	}

	// no schema in the table name: use the schema prop
	_, err := conn.TableFormat(context.Background(), Table{Name: "hive"})
	assert.NoError(t, err)
	assert.Equal(t, "prop_schema", gotDatabase)

	// other API errors are returned
	_, err = conn.TableFormat(context.Background(), Table{Schema: "s", Name: "denied"})
	assert.ErrorContains(t, err, "could not get Athena table metadata for s.denied")

	ctx := context.Background()
	err = conn.CheckRowLevelDML(ctx, Table{Schema: "s", Name: "hive"}, "mode 'change-capture'")
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "target table s.hive is a Hive table")
		assert.Contains(t, err.Error(), "only on Iceberg tables")
		assert.Contains(t, err.Error(), "mode 'change-capture' cannot write to it")
	}
	assert.ErrorContains(t, conn.CheckRowLevelDML(ctx, Table{Schema: "s", Name: "view"}, "x"), "is a view")
	assert.NoError(t, conn.CheckRowLevelDML(ctx, Table{Schema: "s", Name: "iceberg_upper"}, "x"))
	assert.NoError(t, conn.CheckRowLevelDML(ctx, Table{Schema: "s", Name: "missing"}, "x"))
	assert.NoError(t, conn.CheckRowLevelDML(ctx, Table{Schema: "s", Name: "denied"}, "x"), "API errors only warn")
}

// Athena has no timestamp() function: timestamps cast through CAST.
func TestAthenaGenerateDDL(t *testing.T) {
	newConn := func(bucketCount string) *AthenaConn {
		conn := &AthenaConn{DataLocation: "s3://b/data", StagingLocation: "s3://b/stage"}
		conn.BaseConn.Type = dbio.TypeDbAthena
		conn.properties = map[string]string{"bucket_count": bucketCount}
		conn.context = g.NewContext(context.Background())
		inst := Connection(conn)
		conn.BaseConn.instance = &inst
		tmpl, err := dbio.TypeDbAthena.Template()
		assert.NoError(t, err)
		conn.template = tmpl
		return conn
	}
	data := iop.NewDataset(iop.NewColumnsFromFields("id", "region", "updated_at", "qty"))
	data.Columns[0].Type = iop.BigIntType
	data.Columns[1].Type = iop.StringType
	data.Columns[2].Type = iop.TimestampType
	data.Columns[3].Type = iop.SmallIntType
	data.Inferred = true

	ddl := func(conn *AthenaConn, keys TableKeys) (string, error) {
		return conn.GenerateDDL(Table{Schema: "s", Name: "t", Keys: keys}, data, false)
	}

	// no keys: no partitioned by, location before tblproperties
	sql, err := ddl(newConn(""), nil)
	assert.NoError(t, err)
	assert.NotContains(t, sql, "partitioned by")
	assert.NotContains(t, sql, "clustered by")
	assert.Less(t, strings.Index(sql, "location 's3://b/data/s/t'"), strings.Index(sql, "tblproperties"))
	assert.Contains(t, sql, "`qty` int")
	assert.NotContains(t, sql, "smallint")
	assert.NotContains(t, sql, "{")

	// column key: no type, before location
	sql, err = ddl(newConn(""), TableKeys{iop.PartitionKey: {"region"}})
	assert.NoError(t, err)
	assert.Contains(t, sql, "partitioned by (`region`)")
	assert.Less(t, strings.Index(sql, "partitioned by"), strings.Index(sql, "location"))

	// transform passes through
	sql, err = ddl(newConn(""), TableKeys{iop.PartitionKey: {"day(updated_at)", "region"}})
	assert.NoError(t, err)
	assert.Contains(t, sql, "partitioned by (day(updated_at), `region`)")

	// cluster key becomes bucket(), default 10
	sql, err = ddl(newConn("4"), TableKeys{iop.ClusterKey: {"id"}})
	assert.NoError(t, err)
	assert.Contains(t, sql, "partitioned by (bucket(4, `id`))")
	sql, err = ddl(newConn(""), TableKeys{iop.PartitionKey: {"region"}, iop.ClusterKey: {"id"}})
	assert.NoError(t, err)
	assert.Contains(t, sql, "partitioned by (`region`, bucket(10, `id`))")

	// unknown key
	_, err = ddl(newConn(""), TableKeys{iop.PartitionKey: {"nope"}})
	assert.ErrorContains(t, err, "partition key nope is not a column or an Iceberg transform")
}

func TestAthenaCastTimestamp(t *testing.T) {
	conn := &AthenaConn{}
	src := iop.Column{Name: "ts", Type: iop.TimestampzType, DbType: "timestamp"}
	tgt := iop.Column{Name: "ts", Type: iop.TimestampType, DbType: "timestamp(6)"}
	conn.BaseConn.Type = dbio.TypeDbAthena
	inst := Connection(conn)
	conn.BaseConn.instance = &inst
	assert.Equal(t, "cast(ts as timestamp(6))", conn.CastColumnForSelect(src, tgt))
}

// ClickHouse 21.x rejects an IN whose two sides have different integer widths
// ("Types of column 1 in section IN don't match: Int32 on the left, Int64 on
// the right"). The merge templates must select the source PK through a cast to
// the target type, so every IN compares equal types.
func TestClickhouseMergeTemplatesCastPK(t *testing.T) {
	tmpl, err := dbio.TypeDbClickhouse.Template()
	assert.NoError(t, err)

	strategies := []string{
		"merge_insert", "merge_delete_insert",
		"merge_change_capture", "merge_change_capture_soft",
	}

	// every IN subquery takes the casted key, never the bare one
	for _, name := range strategies {
		sql := tmpl.Core[name]
		if !assert.NotEmpty(t, sql, "%s is empty", name) {
			continue
		}
		assert.NotContains(t, sql, "{src_pk_fields}",
			"%s still selects the uncast source PK", name)
		assert.Contains(t, sql, "{src_pk_fields_casted}",
			"%s does not select the casted source PK", name)
	}

	c, err := NewConn("clickhouse://u:p@ch:9000/db")
	assert.NoError(t, err)
	conn := c.(*ClickhouseConn)

	// differing widths produce a cast to the target type
	src := iop.Column{Name: "id", Type: iop.BigIntType, DbType: "Int64"}
	tgt := iop.Column{Name: "id", Type: iop.IntegerType, DbType: "Int32"}
	assert.Equal(t, "cast(`id` as Int32)", conn.CastColumnForSelect(src, tgt))

	// a Nullable target keeps Nullable(T), so a NULL does not fail the cast
	tgtNull := iop.Column{Name: "id", Type: iop.IntegerType, DbType: "Nullable(Int32)"}
	assert.Equal(t, "cast(`id` as Nullable(Int32))", conn.CastColumnForSelect(src, tgtNull))
	srcNull := iop.Column{Name: "id", Type: iop.BigIntType, DbType: "Nullable(Int64)"}
	assert.Equal(t, "cast(`id` as Nullable(Int32))", conn.CastColumnForSelect(srcNull, tgtNull))

	// equal types add no cast, so the common case renders as before
	same := iop.Column{Name: "id", Type: iop.BigIntType, DbType: "Int64"}
	assert.Equal(t, "`id`", conn.CastColumnForSelect(src, same))
	sameNull := iop.Column{Name: "id", Type: iop.BigIntType, DbType: "Nullable(Int64)"}
	assert.Equal(t, "`id`", conn.CastColumnForSelect(srcNull, sameNull))
}

type fakeZerobusStream struct {
	batches      [][]byte
	ingestErr    error
	flushErr     error
	closeErr     error
	ingestCalled int
	flushCalled  int
	closeCalled  int
}

func (f *fakeZerobusStream) IngestBatch(ipcBytes []byte) (int64, error) {
	f.ingestCalled++
	if f.ingestErr != nil {
		return -1, f.ingestErr
	}
	f.batches = append(f.batches, ipcBytes)
	return int64(f.ingestCalled), nil
}

func (f *fakeZerobusStream) Flush() error {
	f.flushCalled++
	return f.flushErr
}

func (f *fakeZerobusStream) Close() error {
	f.closeCalled++
	return f.closeErr
}

func (f *fakeZerobusStream) GetUnackedBatches() ([][]byte, error) {
	return f.batches, nil
}

func newTestDatabricksConn() *DatabricksConn {
	conn := &DatabricksConn{}
	conn.setContext(context.Background(), 1)
	return conn
}

func TestVolumeDeleteRetryOn429(t *testing.T) {
	origRetries, origBase := volumeFilesMaxRetries, volumeFilesRetryBase
	volumeFilesMaxRetries = 4
	volumeFilesRetryBase = time.Millisecond
	defer func() {
		volumeFilesMaxRetries = origRetries
		volumeFilesRetryBase = origBase
	}()

	t.Run("retries then succeeds", func(t *testing.T) {
		var deletes int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodDelete, r.Method)
			n := atomic.AddInt32(&deletes, 1)
			if n < 3 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				w.Write([]byte(`{"error_code":"RESOURCE_EXHAUSTED","message":"AWS S3 is throttling requests; try again later."}`))
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		conn := newTestDatabricksConn()
		conn.SetProp("host", strings.TrimPrefix(server.URL, "http://"))
		conn.SetProp("protocol", "http")
		conn.SetProp("token", "tok")

		err := conn.VolumeDelete("/Volumes/workspace/default/sling_volume/sling_temp/file.parquet")
		require.NoError(t, err)
		assert.GreaterOrEqual(t, atomic.LoadInt32(&deletes), int32(3))
	})

	t.Run("404 is success", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer server.Close()

		conn := newTestDatabricksConn()
		conn.SetProp("host", strings.TrimPrefix(server.URL, "http://"))
		conn.SetProp("protocol", "http")
		conn.SetProp("token", "tok")

		err := conn.VolumeDelete("/Volumes/workspace/default/sling_volume/gone.parquet")
		assert.NoError(t, err)
	})

	t.Run("403 is not retried", func(t *testing.T) {
		var deletes int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&deletes, 1)
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error_code":"PERMISSION_DENIED"}`))
		}))
		defer server.Close()

		conn := newTestDatabricksConn()
		conn.SetProp("host", strings.TrimPrefix(server.URL, "http://"))
		conn.SetProp("protocol", "http")
		conn.SetProp("token", "tok")

		err := conn.VolumeDelete("/Volumes/workspace/default/sling_volume/denied.parquet")
		assert.Error(t, err)
		assert.Equal(t, int32(1), atomic.LoadInt32(&deletes))
	})

	t.Run("exhausted 429", func(t *testing.T) {
		var deletes int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&deletes, 1)
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error_code":"RESOURCE_EXHAUSTED"}`))
		}))
		defer server.Close()

		conn := newTestDatabricksConn()
		conn.SetProp("host", strings.TrimPrefix(server.URL, "http://"))
		conn.SetProp("protocol", "http")
		conn.SetProp("token", "tok")

		err := conn.VolumeDelete("/Volumes/workspace/default/sling_volume/busy.parquet")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "retries")
		assert.Equal(t, int32(volumeFilesMaxRetries+1), atomic.LoadInt32(&deletes))
	})
}

func TestMapZerobusIPCCompression(t *testing.T) {
	none, err := mapZerobusIPCCompression("none")
	require.NoError(t, err)
	assert.Equal(t, zerobus.IPCCompressionNone, none)
	assert.NotEqual(t, zerobus.IPCCompressionDefault, none)

	empty, err := mapZerobusIPCCompression("")
	require.NoError(t, err)
	assert.Equal(t, zerobus.IPCCompressionNone, empty)

	lz4, err := mapZerobusIPCCompression("lz4")
	require.NoError(t, err)
	assert.Equal(t, zerobus.IPCCompressionLZ4Frame, lz4)

	zstd, err := mapZerobusIPCCompression("zstd")
	require.NoError(t, err)
	assert.Equal(t, zerobus.IPCCompressionZstd, zstd)

	_, err = mapZerobusIPCCompression("gzip")
	assert.Error(t, err)
}

func TestIsZerobusSchemaLag(t *testing.T) {
	assert.False(t, isZerobusSchemaLag(nil))
	assert.False(t, isZerobusSchemaLag(fmt.Errorf("invalid_client")))
	assert.True(t, isZerobusSchemaLag(fmt.Errorf("Schema comparison failed: Client field 'json_data' does not exist in Delta schema")))
	assert.True(t, isZerobusSchemaLag(fmt.Errorf("SCHEMA_VALIDATION_FAILED")))
	assert.True(t, isZerobusSchemaLag(fmt.Errorf("FIELD_NOT_IN_TABLE")))
}

func TestZerobusValidateConfig(t *testing.T) {
	conn := newTestDatabricksConn()
	conn.CopyMethod = "zerobus"
	err := conn.validateZerobusConfig()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "zerobus_endpoint")

	conn.ZerobusEndpoint = "https://123.zerobus.us-west-2.cloud.databricks.com"
	err = conn.validateZerobusConfig()
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "client_id")

	conn.ClientID = "id"
	conn.ClientSecret = "secret"
	assert.NoError(t, conn.validateZerobusConfig())
}

func TestColumnsToZerobusArrowSchema(t *testing.T) {
	cols := iop.Columns{
		{Name: "col_bool", Type: iop.BoolType},
		{Name: "col_tiny", Type: iop.SmallIntType, DbType: "tinyint"},
		{Name: "col_short", Type: iop.SmallIntType, DbType: "smallint"},
		{Name: "col_int", Type: iop.IntegerType},
		{Name: "col_int_tiny", Type: iop.IntegerType, DbType: "tinyint"},
		{Name: "col_bigint", Type: iop.BigIntType},
		{Name: "col_float", Type: iop.FloatType, DbType: "float"},
		{Name: "col_double", Type: iop.FloatType, DbType: "double"},
		{Name: "col_str", Type: iop.StringType},
		{Name: "col_dec", Type: iop.DecimalType, DbPrecision: 18, DbScale: 4},
		{Name: "col_bin", Type: iop.BinaryType},
		{Name: "col_date", Type: iop.DateType},
		{Name: "col_tsz", Type: iop.TimestampzType},
		{Name: "col_ntz", Type: iop.TimestampType, DbType: "timestamp_ntz"},
	}

	schema, err := ColumnsToZerobusArrowSchema(cols)
	require.NoError(t, err)

	assert.Equal(t, "bool", schema.Field(0).Type.Name())
	assert.Equal(t, "int8", schema.Field(1).Type.Name())
	assert.Equal(t, "int16", schema.Field(2).Type.Name())
	assert.Equal(t, "int32", schema.Field(3).Type.Name())
	assert.Equal(t, "int8", schema.Field(4).Type.Name())
	assert.Equal(t, "int64", schema.Field(5).Type.Name())
	assert.Equal(t, "float32", schema.Field(6).Type.Name())
	assert.Equal(t, "float64", schema.Field(7).Type.Name())
	assert.Equal(t, "large_utf8", schema.Field(8).Type.Name())
	assert.Equal(t, "decimal(18, 4)", schema.Field(9).Type.String())
	assert.Equal(t, "large_binary", schema.Field(10).Type.Name())
	assert.Equal(t, "date32", schema.Field(11).Type.Name())
	assert.Equal(t, "timestamp[us, tz=UTC]", schema.Field(12).Type.String())
	assert.Equal(t, "timestamp[us]", schema.Field(13).Type.String())
}

func TestColumnsToZerobusArrowSchema_Unsupported(t *testing.T) {
	_, err := ColumnsToZerobusArrowSchema(iop.Columns{
		{Name: "arr", Type: iop.JsonType, DbType: "array<string>"},
	})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported Zerobus type")

	_, err = ColumnsToZerobusArrowSchema(iop.Columns{
		{Name: "m", Type: iop.JsonType, DbType: "map<string,int>"},
	})
	assert.Error(t, err)

	_, err = ColumnsToZerobusArrowSchema(iop.Columns{
		{Name: "s", Type: iop.JsonType, DbType: "struct<a:int>"},
	})
	assert.Error(t, err)

	_, err = ColumnsToZerobusArrowSchema(iop.Columns{
		{Name: "v", Type: iop.JsonType, DbType: "variant"},
	})
	assert.Error(t, err)
}

func TestColumnsToZerobusArrowSchema_Nullability(t *testing.T) {
	cols := iop.Columns{
		{Name: "id", Type: iop.BigIntType, Metadata: map[string]string{"is_nullable": "false"}},
		{Name: "name", Type: iop.StringType, Metadata: map[string]string{"is_nullable": "true"}},
	}
	schema, err := ColumnsToZerobusArrowSchema(cols)
	require.NoError(t, err)
	assert.False(t, schema.Field(0).Nullable)
	assert.True(t, schema.Field(1).Nullable)
}

func TestSerializeRecordToIPC_RoundTrip(t *testing.T) {
	cols := iop.Columns{
		{Name: "id", Type: iop.BigIntType},
		{Name: "name", Type: iop.StringType},
	}
	schema, err := ColumnsToZerobusArrowSchema(cols)
	require.NoError(t, err)

	schemaBytes, err := SerializeSchemaToIPC(schema)
	require.NoError(t, err)
	assert.NotEmpty(t, schemaBytes)

	mem := memory.NewGoAllocator()
	idB := array.NewInt64Builder(mem)
	nameB := array.NewLargeStringBuilder(mem)
	idB.AppendValues([]int64{1, 2}, nil)
	nameB.AppendValues([]string{"Alice", "Bob"}, nil)
	idA := idB.NewArray()
	nameA := nameB.NewArray()
	defer idA.Release()
	defer nameA.Release()
	rec := array.NewRecord(schema, []arrow.Array{idA, nameA}, 2)
	defer rec.Release()

	for _, compression := range []string{"none", "lz4", "zstd"} {
		t.Run(compression, func(t *testing.T) {
			b, err := SerializeRecordToIPC(schema, rec, compression)
			require.NoError(t, err)
			assert.NotEmpty(t, b)

			r, err := ipc.NewReader(bytes.NewReader(b))
			require.NoError(t, err)
			defer r.Release()
			assert.True(t, r.Next())
			got := r.Record()
			assert.Equal(t, int64(2), got.NumRows())
			assert.False(t, r.Next())
			assert.NoError(t, r.Err())
		})
	}
}

func TestAlignZerobusSource(t *testing.T) {
	src := iop.Columns{
		{Name: "id", Type: iop.BigIntType},
		{Name: "name", Type: iop.StringType},
	}
	tgt := iop.Columns{
		{Name: "id", Type: iop.BigIntType, Metadata: map[string]string{"nullable": "false"}},
		{Name: "name", Type: iop.StringType},
		{Name: "note", Type: iop.StringType, Metadata: map[string]string{"is_nullable": "true"}},
	}
	idx, err := alignZerobusSource(src, tgt)
	require.NoError(t, err)
	assert.Equal(t, []int{0, 1, -1}, idx)

	_, err = alignZerobusSource(src, iop.Columns{
		{Name: "id", Type: iop.BigIntType},
		{Name: "missing", Type: iop.StringType, Metadata: map[string]string{"is_nullable": "false"}},
	})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "missing non-null")

	_, err = alignZerobusSource(iop.Columns{
		{Name: "id", Type: iop.BigIntType},
		{Name: "extra", Type: iop.StringType},
	}, iop.Columns{{Name: "id", Type: iop.BigIntType}})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "extra column")
}

func TestCopyViaZerobus_FakeStream(t *testing.T) {
	origOpen := openZerobusStream
	origDescribe := zerobusDescribe
	t.Cleanup(func() {
		openZerobusStream = origOpen
		zerobusDescribe = origDescribe
	})

	fake := &fakeZerobusStream{}
	openZerobusStream = func(endpoint, workspaceURL, tableName string, schemaIPC []byte, clientID, clientSecret string, opts *zerobus.ArrowStreamConfigurationOptions) (zerobusStream, func(), error) {
		assert.Equal(t, "https://123.zerobus.us-west-2.cloud.databricks.com", endpoint)
		assert.Equal(t, "https://dbc.cloud.databricks.com", workspaceURL)
		assert.Equal(t, "main.default.users", tableName)
		assert.NotEmpty(t, schemaIPC)
		assert.Equal(t, zerobus.IPCCompressionNone, opts.IPCCompression)
		return fake, func() {}, nil
	}
	zerobusDescribe = func(conn *DatabricksConn, tableFName string) (iop.Columns, error) {
		return iop.Columns{
			{Name: "id", Type: iop.BigIntType},
			{Name: "name", Type: iop.StringType},
		}, nil
	}

	conn := newTestDatabricksConn()
	conn.CopyMethod = "zerobus"
	conn.ZerobusEndpoint = "123.zerobus.us-west-2.cloud.databricks.com"
	conn.ClientID = "id"
	conn.ClientSecret = "secret"
	conn.BatchSize = 2
	conn.IPCCompression = "none"
	conn.MaxInflightBatches = 1000
	conn.Catalog = "main"
	conn.Schema = "default"
	conn.SetProp("host", "dbc.cloud.databricks.com")

	cols := iop.Columns{
		{Name: "id", Type: iop.BigIntType},
		{Name: "name", Type: iop.StringType},
	}
	data := iop.NewDataset(cols)
	data.Rows = [][]any{
		{int64(1), "Alice"},
		{int64(2), "Bob"},
		{int64(3), "Charlie"},
		{int64(4), nil},
		{int64(5), "Eve"},
	}
	df, err := iop.MakeDataFlow(data.Stream())
	require.NoError(t, err)

	table := Table{Database: "main", Schema: "default", Name: "users"}
	count, err := conn.CopyViaZerobus(table, df)
	require.NoError(t, err)
	assert.Equal(t, uint64(5), count)
	assert.Equal(t, 3, fake.ingestCalled) // batch_size 2 → 2+2+1
	assert.Equal(t, 1, fake.flushCalled)
	assert.Equal(t, 1, fake.closeCalled)
}

func TestCopyViaZerobus_FlushError(t *testing.T) {
	origOpen := openZerobusStream
	origDescribe := zerobusDescribe
	t.Cleanup(func() {
		openZerobusStream = origOpen
		zerobusDescribe = origDescribe
	})

	fake := &fakeZerobusStream{flushErr: assert.AnError}
	openZerobusStream = func(endpoint, workspaceURL, tableName string, schemaIPC []byte, clientID, clientSecret string, opts *zerobus.ArrowStreamConfigurationOptions) (zerobusStream, func(), error) {
		return fake, func() {}, nil
	}
	zerobusDescribe = func(conn *DatabricksConn, tableFName string) (iop.Columns, error) {
		return iop.Columns{
			{Name: "id", Type: iop.BigIntType},
		}, nil
	}

	conn := newTestDatabricksConn()
	conn.ZerobusEndpoint = "https://z.example"
	conn.ClientID = "id"
	conn.ClientSecret = "secret"
	conn.BatchSize = 10
	conn.IPCCompression = "none"
	conn.SetProp("host", "dbc.cloud.databricks.com")

	data := iop.NewDataset(iop.Columns{{Name: "id", Type: iop.BigIntType}})
	data.Rows = [][]any{{int64(1)}}
	df, err := iop.MakeDataFlow(data.Stream())
	require.NoError(t, err)
	_, err = conn.CopyViaZerobus(Table{Name: "t", Schema: "s", Database: "c"}, df)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "zerobus flush failed")
	assert.Equal(t, 1, fake.closeCalled)
}

func TestCopyViaZerobus_MissingEndpoint(t *testing.T) {
	conn := newTestDatabricksConn()
	_, err := conn.CopyViaZerobus(Table{Name: "t"}, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "zerobus_endpoint")
}

func icebergCdcCols() iop.Columns {
	return iop.NewColumnsFromFields("id", "val", "_sling_synced_op", "_sling_cdc_seq")
}

func icebergPkOf(split icebergMergeSplit) (upsertIDs, deleteIDs []any) {
	for _, row := range split.Upserts {
		upsertIDs = append(upsertIDs, row[0])
	}
	for _, row := range split.Deletes {
		deleteIDs = append(deleteIDs, row[0])
	}
	return
}

func newTestIcebergConn(t *testing.T) *IcebergConn {
	t.Helper()
	conn := &IcebergConn{}
	conn.setContext(context.Background(), 1)
	require.NoError(t, conn.Init())
	return conn
}

func icebergConnFor(catalog dbio.IcebergCatalogType, storage icebergStorageKind) *IcebergConn {
	conn := &IcebergConn{CatalogType: catalog}
	conn.setContext(context.Background(), 1)
	switch storage {
	case icebergStorageS3:
		conn.Warehouse = "s3://bucket/wh"
	case icebergStorageGCS:
		conn.Warehouse = "gs://bucket/wh"
	case icebergStorageAzure:
		conn.Warehouse = "abfss://c@acct.dfs.core.windows.net/wh"
	}
	return conn
}

func TestIcebergDedupCDCHigherSeqWins(t *testing.T) {
	st := MergeStrategyChangeCapture
	cols := icebergCdcCols()
	rows := [][]any{
		{1, "a", "U", int64(1)},
		{1, "b", "U", int64(3)},
		{1, "c", "U", int64(2)},
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(cols, rows, []string{"id"}, &st)
	require.NoError(t, err)
	require.Len(t, split.Upserts, 1)
	assert.Equal(t, "b", split.Upserts[0][1])
	assert.Equal(t, uint64(3), split.Count)
}

func TestIcebergDedupCDCUThenD(t *testing.T) {
	st := MergeStrategyChangeCapture
	cols := icebergCdcCols()
	rows := [][]any{
		{1, "a", "U", int64(1)},
		{1, "a", "D", int64(2)},
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(cols, rows, []string{"id"}, &st)
	require.NoError(t, err)
	upsertIDs, deleteIDs := icebergPkOf(split)
	assert.Empty(t, upsertIDs)
	assert.Equal(t, []any{1}, deleteIDs)
}

func TestIcebergDedupCDCDThenU(t *testing.T) {
	st := MergeStrategyChangeCapture
	cols := icebergCdcCols()
	rows := [][]any{
		{1, "a", "D", int64(1)},
		{1, "b", "U", int64(2)},
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(cols, rows, []string{"id"}, &st)
	require.NoError(t, err)
	upsertIDs, deleteIDs := icebergPkOf(split)
	assert.Equal(t, []any{1}, upsertIDs)
	assert.Equal(t, []any{1}, deleteIDs)
	assert.Equal(t, "b", split.Upserts[0][1])
}

func TestIcebergDedupSoftDelete(t *testing.T) {
	st := MergeStrategyChangeCaptureSoft
	cols := icebergCdcCols()
	rows := [][]any{
		{1, "a", "D", int64(5)},
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(cols, rows, []string{"id"}, &st)
	require.NoError(t, err)
	require.Len(t, split.Upserts, 1)
	require.Len(t, split.Deletes, 1)
	assert.Equal(t, "D", split.Upserts[0][2])
}

func TestIcebergDedupSoftUThenD(t *testing.T) {
	st := MergeStrategyChangeCaptureSoft
	rows := [][]any{
		{1, "a", "U", int64(1)},
		{1, "a", "D", int64(2)},
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(icebergCdcCols(), rows, []string{"id"}, &st)
	require.NoError(t, err)
	require.Len(t, split.Upserts, 1)
	require.Len(t, split.Deletes, 1)
	assert.Equal(t, "D", split.Upserts[0][2])
}

func TestIcebergDedupIncrementalAllPKsInBothSets(t *testing.T) {
	cols := iop.NewColumnsFromFields("id", "val")
	rows := [][]any{
		{1, "a"},
		{2, "b"},
		{1, "a2"}, // last row wins
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(cols, rows, []string{"id"}, nil)
	require.NoError(t, err)
	require.Len(t, split.Upserts, 2)
	require.Len(t, split.Deletes, 2)

	got := map[any]any{}
	for _, row := range split.Upserts {
		got[row[0]] = row[1]
	}
	assert.Equal(t, "a2", got[1])
	assert.Equal(t, "b", got[2])
}

func TestIcebergDedupMergeWithoutPK(t *testing.T) {
	_, err := newTestIcebergConn(t).dedupMergeRows(icebergCdcCols(), [][]any{{1, "a", "I", int64(1)}}, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "primary-key")
}

func TestIcebergDedupCDCInsertAlsoDeletes(t *testing.T) {
	st := MergeStrategyChangeCapture
	for _, op := range []string{"I", "S", ""} {
		rows := [][]any{{1, "a", op, int64(1)}}
		split, err := newTestIcebergConn(t).dedupMergeRows(icebergCdcCols(), rows, []string{"id"}, &st)
		require.NoError(t, err)
		upsertIDs, deleteIDs := icebergPkOf(split)
		assert.Equal(t, []any{1}, upsertIDs, "op %q", op)
		assert.Equal(t, []any{1}, deleteIDs, "op %q", op)
	}
}

func TestIcebergDedupCDCDeleteThenInsert(t *testing.T) {
	st := MergeStrategyChangeCapture
	rows := [][]any{
		{1, "old", "D", int64(1)},
		{1, "new", "I", int64(2)},
	}
	split, err := newTestIcebergConn(t).dedupMergeRows(icebergCdcCols(), rows, []string{"id"}, &st)
	require.NoError(t, err)
	require.Len(t, split.Upserts, 1)
	assert.Equal(t, "new", split.Upserts[0][1])
	_, deleteIDs := icebergPkOf(split)
	assert.Equal(t, []any{1}, deleteIDs)
}

func TestIcebergDedupCDCSeqRange(t *testing.T) {
	st := MergeStrategyChangeCapture
	conn := newTestIcebergConn(t)

	split, err := conn.dedupMergeRows(icebergCdcCols(), [][]any{
		{1, "a", "U", int64(7)},
		{2, "b", "U", int64(0)},
		{3, "c", "I", int64(4)},
	}, []string{"id"}, &st)
	require.NoError(t, err)
	assert.True(t, split.HasSeq)
	assert.Equal(t, int64(4), split.MinSeq)
	assert.Equal(t, int64(7), split.MaxSeq)

	split, err = conn.dedupMergeRows(icebergCdcCols(), [][]any{{1, "a", "U", int64(0)}}, []string{"id"}, &st)
	require.NoError(t, err)
	assert.False(t, split.HasSeq)

	split, err = conn.dedupMergeRows(iop.NewColumnsFromFields("id", "val"), [][]any{{1, "a"}}, []string{"id"}, nil)
	require.NoError(t, err)
	assert.False(t, split.HasSeq)
}

func icebergTestMerge(t *testing.T, st *MergeStrategy, batchRows int64) *icebergMerge {
	t.Helper()
	return &icebergMerge{
		conn: newTestIcebergConn(t),
		opts: IcebergMergeOptions{PKFields: []string{"id"}, Strategy: st, BatchRows: batchRows},
	}
}

func icebergTestStream(cols iop.Columns, rows [][]any) *iop.Datastream {
	data := iop.NewDataset(cols)
	data.Rows = rows
	return data.Stream()
}

func TestIcebergMergeSplitsBatchSizes(t *testing.T) {
	cols := iop.NewColumnsFromFields("id", "val")
	rows := [][]any{{1, "a"}, {2, "b"}, {3, "c"}, {4, "d"}, {5, "e"}, {6, "f"}, {7, "g"}}

	collect := func(batchRows int64) (counts []uint64, total uint64) {
		m := icebergTestMerge(t, nil, batchRows)
		for split, err := range m.splits(icebergTestStream(cols, rows)) {
			require.NoError(t, err)
			counts = append(counts, split.Count)
			total += split.Count
			assert.Equal(t, len(counts), split.Batch)
		}
		return
	}

	counts, total := collect(3)
	assert.Equal(t, []uint64{3, 3, 1}, counts)
	assert.Equal(t, uint64(7), total)

	counts, total = collect(0)
	assert.Equal(t, []uint64{7}, counts)
	assert.Equal(t, uint64(7), total)

	counts, total = collect(7)
	assert.Equal(t, []uint64{7}, counts)
	assert.Equal(t, uint64(7), total)

	counts, _ = collect(1)
	assert.Len(t, counts, 7)
}

func TestIcebergMergeSplitsEmptyStream(t *testing.T) {
	m := icebergTestMerge(t, nil, 3)
	n := 0
	for _, err := range m.splits(icebergTestStream(iop.NewColumnsFromFields("id", "val"), nil)) {
		require.NoError(t, err)
		n++
	}
	assert.Equal(t, 0, n)
}

func TestIcebergMergeSplitsMatchOneBatch(t *testing.T) {
	soft := MergeStrategyChangeCaptureSoft
	hard := MergeStrategyChangeCapture
	cols := icebergCdcCols()

	// the RowDelta rule: delete the Deletes keys, then add the Upserts
	apply := func(state map[int]string, split icebergMergeSplit, tag bool) {
		for _, row := range split.Deletes {
			delete(state, row[0].(int))
		}
		for _, row := range split.Upserts {
			v := row[1].(string)
			if tag {
				v += "/" + row[2].(string)
			}
			state[row[0].(int)] = v
		}
	}

	for name, tc := range map[string]struct {
		st  *MergeStrategy
		seq bool
	}{
		"change_capture":      {&hard, true},
		"change_capture_soft": {&soft, true},
		"incremental":         {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			rng := mrand.New(mrand.NewSource(42))
			ops := []string{"U", "D", "I"}
			var rows [][]any
			want := map[int]string{}
			for k := 1; k <= 50; k++ {
				want[k] = "base"
			}
			base := maps.Clone(want)
			for seq := 1; seq <= 400; seq++ {
				key := 1 + rng.Intn(50)
				op := ops[rng.Intn(len(ops))]
				val := fmt.Sprintf("v%d", seq)
				if tc.seq {
					rows = append(rows, []any{key, val, op, int64(seq)})
				} else {
					rows = append(rows, []any{key, val, "", int64(0)})
					op = "U"
				}
				switch {
				case op == "D" && tc.st != nil && *tc.st == MergeStrategyChangeCapture:
					delete(want, key)
				case op == "D":
					want[key] = val + "/D"
				case tc.st != nil && *tc.st == MergeStrategyChangeCaptureSoft:
					want[key] = val + "/" + op
				default:
					want[key] = val
				}
			}
			tag := tc.st != nil && *tc.st == MergeStrategyChangeCaptureSoft

			for _, batchRows := range []int64{1, 2, 7, 1000} {
				state := maps.Clone(base)
				m := icebergTestMerge(t, tc.st, batchRows)
				for split, err := range m.splits(icebergTestStream(cols, slices.Clone(rows))) {
					require.NoError(t, err)
					apply(state, split, tag)
				}
				assert.Equal(t, want, state, "batch rows %d", batchRows)
			}
		})
	}
}

func TestIcebergMergeSplitsSeqOutOfOrder(t *testing.T) {
	st := MergeStrategyChangeCapture
	rows := [][]any{
		{1, "a", "U", int64(10)},
		{2, "b", "U", int64(11)},
		{3, "c", "U", int64(12)},
		{4, "d", "U", int64(5)},
	}

	m := icebergTestMerge(t, &st, 3)
	var gotErr error
	for _, err := range m.splits(icebergTestStream(icebergCdcCols(), rows)) {
		if err != nil {
			gotErr = err
			break
		}
	}
	require.Error(t, gotErr)
	assert.Contains(t, gotErr.Error(), "set batch_limit: 0")

	m = icebergTestMerge(t, &st, 0)
	for _, err := range m.splits(icebergTestStream(icebergCdcCols(), rows)) {
		require.NoError(t, err)
	}
}

func TestIcebergMergeEngineRouter(t *testing.T) {
	const (
		rest     = dbio.IcebergCatalogTypeREST
		s3tables = dbio.IcebergCatalogTypeS3Tables
		glue     = dbio.IcebergCatalogTypeGlue
		sqlCat   = dbio.IcebergCatalogTypeSQL
	)
	tests := []struct {
		name      string
		needMerge bool
		catalog   dbio.IcebergCatalogType
		storage   icebergStorageKind
		requested icebergMergeEngine
		want      icebergMergeEngine
		wantErr   string
	}{
		{"append no merge", false, rest, icebergStorageS3, "", icebergMergeEngineAppend, ""},
		{"append ignores duckdb", false, glue, icebergStorageS3, "duckdb", icebergMergeEngineAppend, ""},
		{"default rest", true, rest, icebergStorageS3, "", icebergMergeEngineGo, ""},
		{"default sql", true, sqlCat, icebergStorageS3, "", icebergMergeEngineGo, ""},
		{"default glue", true, glue, icebergStorageS3, "", icebergMergeEngineGo, ""},
		{"default azure", true, rest, icebergStorageAzure, "", icebergMergeEngineGo, ""},
		{"go glue", true, glue, icebergStorageS3, "go", icebergMergeEngineGo, ""},
		{"go azure", true, rest, icebergStorageAzure, "go", icebergMergeEngineGo, ""},
		{"duckdb rest s3", true, rest, icebergStorageS3, "duckdb", icebergMergeEngineDuckDB, ""},
		{"duckdb s3tables s3", true, s3tables, icebergStorageS3, "duckdb", icebergMergeEngineDuckDB, ""},
		{"duckdb rest gcs", true, rest, icebergStorageGCS, "duckdb", icebergMergeEngineDuckDB, ""},
		{"duckdb glue", true, glue, icebergStorageS3, "duckdb", "", "merge_engine=duckdb"},
		{"duckdb sql", true, sqlCat, icebergStorageS3, "duckdb", "", "merge_engine=duckdb"},
		{"duckdb rest azure", true, rest, icebergStorageAzure, "duckdb", "", "merge_engine=duckdb"},
		{"unknown", true, rest, icebergStorageS3, "spark", "", "unknown merge_engine"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := icebergConnFor(tt.catalog, tt.storage).mergeEngineWith(tt.needMerge, tt.requested)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestIcebergMergeEngineFromProp(t *testing.T) {
	conn := icebergConnFor(dbio.IcebergCatalogTypeREST, icebergStorageS3)

	t.Setenv("SLING_ICEBERG_MERGE_ENGINE", "")
	got, err := conn.mergeEngine(true)
	require.NoError(t, err)
	assert.Equal(t, icebergMergeEngineGo, got)

	t.Setenv("SLING_ICEBERG_MERGE_ENGINE", "DuckDB")
	got, err = conn.mergeEngine(true)
	require.NoError(t, err)
	assert.Equal(t, icebergMergeEngineDuckDB, got)

	conn.SetProp("merge_engine", "go")
	got, err = conn.mergeEngine(true)
	require.NoError(t, err)
	assert.Equal(t, icebergMergeEngineGo, got)

	conn.SetProp("merge_engine", "spark")
	_, err = conn.mergeEngine(true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown merge_engine")
}

func TestIcebergFormatVersion(t *testing.T) {
	conn := icebergConnFor(dbio.IcebergCatalogTypeREST, icebergStorageS3)

	got, err := conn.formatVersion()
	require.NoError(t, err)
	assert.Equal(t, 2, got)

	conn.SetProp("format_version", "3")
	got, err = conn.formatVersion()
	require.NoError(t, err)
	assert.Equal(t, 3, got)

	for _, bad := range []string{"1", "4", "x"} {
		conn.SetProp("format_version", bad)
		_, err = conn.formatVersion()
		require.Error(t, err, bad)
		assert.Contains(t, err.Error(), "format_version must be 2 or 3")
	}
}

func TestIcebergStorageKind(t *testing.T) {
	assert.Equal(t, icebergStorageS3, icebergConnFor("", icebergStorageS3).icebergStorageKind())
	assert.Equal(t, icebergStorageGCS, icebergConnFor("", icebergStorageGCS).icebergStorageKind())
	assert.Equal(t, icebergStorageAzure, icebergConnFor("", icebergStorageAzure).icebergStorageKind())

	azure := &IcebergConn{}
	azure.setContext(context.Background(), 1)
	azure.SetProp("azure_account_name", "acct")
	assert.Equal(t, icebergStorageAzure, azure.icebergStorageKind())

	s3 := &IcebergConn{Warehouse: "warehouse1"}
	s3.setContext(context.Background(), 1)
	s3.SetProp("s3_region", "us-east-1")
	assert.Equal(t, icebergStorageS3, s3.icebergStorageKind())
}

func TestIcebergIdentifierPaths(t *testing.T) {
	str := func(id int, name string, req bool) iceberg.NestedField {
		return iceberg.NestedField{ID: id, Name: name, Type: iceberg.PrimitiveTypes.String, Required: req}
	}
	req := iceberg.NewSchema(0, str(1, "id", true), str(2, "name", false))

	paths, skip := icebergIdentifierPaths(req, []string{"id"})
	assert.Empty(t, skip)
	assert.Equal(t, [][]string{{"id"}}, paths)

	paths, skip = icebergIdentifierPaths(req, []string{"ID"})
	assert.Empty(t, skip)
	assert.Equal(t, [][]string{{"id"}}, paths)

	_, skip = icebergIdentifierPaths(iceberg.NewSchema(0, str(1, "id", false)), []string{"id"})
	assert.Equal(t, "column id is optional", skip)

	withIDs := iceberg.NewSchemaWithIdentifiers(0, []int{1}, str(1, "id", true))
	_, skip = icebergIdentifierPaths(withIDs, []string{"id"})
	assert.Equal(t, "identifier fields already set", skip)

	_, skip = icebergIdentifierPaths(req, []string{"missing"})
	assert.Equal(t, "primary-key column missing not found", skip)

	fl := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Float64, Required: true})
	_, skip = icebergIdentifierPaths(fl, []string{"id"})
	assert.Equal(t, "column id is float or double", skip)
}

func TestIcebergRESTTransportKeepsErrorBody(t *testing.T) {
	const body = "Failed to validate schema: identifier field must be required"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" {
			w.WriteHeader(200)
			return
		}
		w.WriteHeader(400)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	tr := newIcebergRESTTransport(nil)
	client := &http.Client{Transport: tr}

	resp, err := client.Post(srv.URL+"/v1/tables/x", "application/json", strings.NewReader("{}"))
	require.NoError(t, err)
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, body, string(got))

	f := tr.takeFailure()
	require.NotNil(t, f)
	assert.Equal(t, 400, f.Status)
	assert.Equal(t, http.MethodPost, f.Method)
	assert.Equal(t, "/v1/tables/x", f.Path)
	assert.Equal(t, body, f.Body)
	assert.Nil(t, tr.takeFailure())

	resp, err = client.Get(srv.URL + "/ok")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Nil(t, tr.takeFailure())
}

func TestIcebergRESTErrorAddsStatus(t *testing.T) {
	conn := newTestIcebergConn(t)
	conn.restTransport = newIcebergRESTTransport(nil)
	failure := func() {
		conn.restTransport.last = &icebergRESTFailure{
			Method: "POST", Path: "/v1/tables/x", Status: 400,
			Body: "Failed to validate\nschema",
		}
	}

	failure()
	restErr := fmt.Errorf("%w: failed to decode error response: invalid character 'F'", rest.ErrRESTError)
	msg := conn.restError(restErr, "could not commit").Error()
	assert.Contains(t, msg, "HTTP 400")
	assert.Contains(t, msg, "Failed to validate schema")
	assert.Contains(t, msg, "could not commit")

	failure()
	msg = conn.restError(fmt.Errorf("boom"), "could not commit").Error()
	assert.NotContains(t, msg, "HTTP 400")
}

func TestIcebergMergeSplitUniqueRows(t *testing.T) {
	conn := newTestIcebergConn(t)
	cols := icebergCdcCols()
	ids := func(rows [][]any) []any {
		var out []any
		for _, row := range rows {
			out = append(out, row[0])
		}
		return out
	}

	st := MergeStrategyChangeCapture
	split, err := conn.dedupMergeRows(cols, [][]any{
		{1, "a", "U", int64(1)},
		{2, "b", "D", int64(2)},
		{3, "c", "I", int64(3)},
	}, []string{"id"}, &st)
	require.NoError(t, err)
	rows, err := split.uniqueRows([]string{"id"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []any{1, 2, 3}, ids(rows))

	// an upsert row wins over the delete row of the same key
	split = icebergMergeSplit{
		Columns: cols,
		Upserts: [][]any{{1, "new", "U", int64(2)}},
		Deletes: [][]any{{1, "old", "U", int64(1)}, {2, "gone", "D", int64(3)}},
	}
	rows, err = split.uniqueRows([]string{"id"})
	require.NoError(t, err)
	require.Len(t, rows, 2)
	assert.Equal(t, "new", rows[0][1])
	assert.Equal(t, 2, rows[1][0])

	st = MergeStrategyChangeCaptureSoft
	split, err = conn.dedupMergeRows(cols, [][]any{{5, "x", "D", int64(9)}}, []string{"id"}, &st)
	require.NoError(t, err)
	rows, err = split.uniqueRows([]string{"id"})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "D", rows[0][2])

	_, err = split.uniqueRows([]string{"missing"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "primary-key column missing not found")
}

func icebergDuckLoadCols() iop.Columns {
	return iop.Columns{
		{Name: "id", Type: iop.IntegerType},
		{Name: "code", Type: iop.StringType},
		{Name: "note", Type: iop.StringType},
		{Name: "amount", Type: iop.DecimalType, DbPrecision: 18, DbScale: 4, Sourced: true},
		{Name: "ts", Type: iop.TimestampzType},
	}
}

func TestIcebergDuckLoadSQL(t *testing.T) {
	conn := newTestIcebergConn(t)
	conn.duck = iop.NewDuckDb(context.Background())
	cols := icebergDuckLoadCols()

	sql := conn.duckLoadSQL("src", "/tmp/a.arrow", dbio.FileTypeArrow, cols)
	assert.Contains(t, sql, "TEMP TABLE src")
	assert.Contains(t, sql, "read_arrow('/tmp/a.arrow')")
	assert.NotContains(t, sql, "read_csv_auto")

	sql = conn.duckLoadSQL("src", "/tmp/a.csv", dbio.FileTypeCsv, cols)
	assert.NotContains(t, sql, "read_csv_auto")
	assert.Contains(t, sql, "auto_detect=false")
	assert.Contains(t, strings.ToLower(sql), "'amount':'decimal(18,4)'")
	assert.Contains(t, strings.ToLower(sql), "'ts':'timestamptz'")
	assert.Contains(t, strings.ToLower(sql), "'code':'text'")

	sql = conn.duckLoadSQL("src", "/tmp/it's.arrow", dbio.FileTypeArrow, cols)
	assert.Contains(t, sql, "read_arrow('/tmp/it''s.arrow')")
}

func TestIcebergDuckLoadTempTableTypes(t *testing.T) {
	for _, format := range []string{"csv", "arrow"} {
		t.Run(format, func(t *testing.T) { testIcebergDuckLoadTempTableTypes(t, format) })
	}
}

func testIcebergDuckLoadTempTableTypes(t *testing.T, format string) {
	conn := newTestIcebergConn(t)
	conn.duck = iop.NewDuckDb(context.Background(), "copy_format", format)
	require.NoError(t, conn.duck.Open())
	defer conn.duck.Close()

	if _, err := conn.duck.SessionFormat(); err != nil {
		t.Skipf("duckdb cannot load the %s lane: %v", format, err)
	}

	ts := time.Date(2024, 2, 29, 23, 59, 59, 123456000, time.UTC)
	rows := [][]any{
		{1, "00123", "", "12345.6789", ts},
		{2, nil, nil, nil, nil},
	}
	require.NoError(t, conn.duckLoadTempTable("sling_merge_src", icebergDuckLoadCols(), rows))

	data, err := conn.duck.Query(`select typeof(code) as code_t, typeof(amount) as amount_t, typeof(ts) as ts_t,
		code, note is not null as note_set, note = '' as note_empty, amount::varchar as amount_s,
		strftime(ts, '%Y-%m-%d %H:%M:%S.%f') as ts_s
		from sling_merge_src where id = 1`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	row := data.Rows[0]
	assert.Equal(t, "VARCHAR", row[0])
	assert.Equal(t, "DECIMAL(18,4)", row[1])
	assert.Equal(t, "TIMESTAMP WITH TIME ZONE", row[2])
	assert.Equal(t, "00123", row[3])
	assert.Equal(t, "true", fmt.Sprint(row[4]))
	assert.Equal(t, "true", fmt.Sprint(row[5]))
	assert.Equal(t, "12345.6789", row[6])
	assert.Equal(t, "2024-02-29 23:59:59.123456", row[7])

	data, err = conn.duck.Query(`select code is null, amount is null, ts is null from sling_merge_src where id = 2`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	for _, v := range data.Rows[0] {
		assert.Equal(t, "true", fmt.Sprint(v))
	}
}

func TestIcebergDuckMergeSQLFromTemplates(t *testing.T) {
	conn := newTestIcebergConn(t)
	tgt := `iceberg_catalog."sling_test"."t"`
	src := "sling_merge_src"
	cols := iop.NewColumnsFromFields("id", "val")

	sqls, err := conn.duckMergeSQL(tgt, src, cols, []string{"id"}, MergeStrategyNone)
	require.NoError(t, err)
	joined := strings.Join(sqls, "\n")
	assert.Contains(t, joined, `DELETE FROM iceberg_catalog."sling_test"."t"`)
	assert.Contains(t, joined, `INSERT INTO iceberg_catalog."sling_test"."t"`)
	assert.Contains(t, joined, `src."id" = tgt."id"`)

	sqls, err = conn.duckMergeSQL(tgt, src, cols, []string{"id"}, MergeStrategyInsert)
	require.NoError(t, err)
	assert.Contains(t, strings.Join(sqls, "\n"), "WHERE NOT EXISTS")

	sqls, err = conn.duckMergeSQL(tgt, src, icebergCdcCols(), []string{"id"}, MergeStrategyChangeCapture)
	require.NoError(t, err)
	joined = strings.Join(sqls, "\n")
	assert.Contains(t, joined, "_sling_cdc_seq")
	assert.Contains(t, joined, "_sling_synced_op != 'D'")

	sqls, err = conn.duckMergeSQL(tgt, src, icebergCdcCols(), []string{"id"}, MergeStrategyChangeCaptureSoft)
	require.NoError(t, err)
	joined = strings.Join(sqls, "\n")
	assert.Contains(t, joined, "_sling_synced_op = 'D'")
	assert.Contains(t, joined, "CURRENT_TIMESTAMP")

	_, err = conn.duckMergeSQL(tgt, src, cols, nil, MergeStrategyDeleteInsert)
	require.Error(t, err)
}

func newTestLanceDBConn(t *testing.T, props map[string]string) *LanceDBConn {
	t.Helper()
	conn := &LanceDBConn{}
	conn.setContext(context.Background(), 1)
	for k, v := range props {
		conn.SetProp(k, v)
	}
	return conn
}

// The namespace root comes from `path`, with `instance` as an alias. It must
// never reach DuckDB as the process's database file.
func TestLanceDBConnNamespaceRoot(t *testing.T) {
	err := newTestLanceDBConn(t, nil).Init()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "'path'")

	conn := newTestLanceDBConn(t, map[string]string{"instance": "/data/lancedb"})
	require.NoError(t, conn.Init())
	assert.Equal(t, "/data/lancedb", conn.Path)
	assert.Empty(t, conn.GetProp("instance"))
	assert.Equal(t, "ATTACH IF NOT EXISTS '/data/lancedb' AS lancedb (TYPE lance)", conn.buildAttachSQL())
}

// The DuckDB CLI cannot open an in-memory database read-only, and the lance
// extension rejects a READ_ONLY attach, so the property is refused up front.
func TestLanceDBConnReadOnlyRefused(t *testing.T) {
	conn := newTestLanceDBConn(t, map[string]string{"path": "/data/lancedb", "read_only": "true"})
	err := conn.Init()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read_only")
}

func TestLanceDBConnAttachSQLQuoting(t *testing.T) {
	conn := newTestLanceDBConn(t, map[string]string{"path": "/data/my'db"})
	require.NoError(t, conn.Init())
	assert.Equal(t, "ATTACH IF NOT EXISTS '/data/my''db' AS lancedb (TYPE lance)", conn.buildAttachSQL())
}

// Only the schemes the lance extension serves are mapped to a secret family;
// everything else is passed through so the extension reports it.
func TestLanceDBConnObjectStore(t *testing.T) {
	tests := []struct {
		path        string
		scheme      string
		scope       string
		objectStore bool
	}{
		{path: "/data/lancedb", scheme: "", scope: "/data/lancedb"},
		{path: "./data/lancedb", scheme: "", scope: "./data/lancedb"},
		{path: "file:///data/lancedb", scheme: "file", scope: "file:///"},
		{path: "s3://my-bucket/lancedb", scheme: "s3", scope: "s3://my-bucket/", objectStore: true},
		{path: "s3a://my-bucket/nested/lancedb", scheme: "s3", scope: "s3a://my-bucket/", objectStore: true},
		{path: "gs://my-bucket/lancedb", scheme: "gs", scope: "gs://my-bucket/", objectStore: true},
		{
			path:        "abfss://container@acct.dfs.core.windows.net/lancedb",
			scheme:      "az",
			scope:       "abfss://container@acct.dfs.core.windows.net/",
			objectStore: true,
		},
		{path: "r2://my-bucket/lancedb", scheme: "r2", scope: "r2://my-bucket/", objectStore: true},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			conn := newTestLanceDBConn(t, map[string]string{"path": tt.path})
			require.NoError(t, conn.Init())
			assert.Equal(t, tt.scheme, conn.objectStoreScheme())
			assert.Equal(t, tt.objectStore, conn.isObjectStore())
			assert.Equal(t, tt.scope, conn.lanceScope())
		})
	}
}

// A secret is built for the object stores whose credentials sling can supply.
// The keys are the ones the lance extension's secret provider accepts, and the
// scope covers the bucket so that every dataset below it matches.
func TestLanceDBConnSecrets(t *testing.T) {
	conn := newTestLanceDBConn(t, map[string]string{
		"path":                 "s3://my-bucket/lancedb",
		"s3_access_key_id":     "AKIAEXAMPLE",
		"s3_secret_access_key": "secret",
		"s3_session_token":     "token",
		"s3_region":            "us-east-1",
		"s3_endpoint":          "http://localhost:9000",
	})
	require.NoError(t, conn.Init())

	secret, ok := conn.makeSecret()
	require.True(t, ok)
	assert.Equal(t, "lance_secret", secret.Name)
	assert.Equal(t, iop.DuckDbSecretType("lance"), secret.Type)
	assert.Equal(t, "s3://my-bucket/", secret.Props["scope"])
	assert.Equal(t, "config", secret.Props["provider"])
	assert.Equal(t, "AKIAEXAMPLE", secret.Props["access_key_id"])
	assert.Equal(t, "secret", secret.Props["secret_access_key"])
	assert.Equal(t, "token", secret.Props["session_token"])
	assert.Equal(t, "us-east-1", secret.Props["region"])
	assert.Equal(t, "http://localhost:9000", secret.Props["endpoint"])
	assert.Equal(t, "true", secret.Props["allow_http"])

	// without explicit keys, the upstream credential chain is used
	fallback := newTestLanceDBConn(t, map[string]string{"path": "s3://my-bucket/lancedb"})
	require.NoError(t, fallback.Init())
	secret, ok = fallback.makeSecret()
	require.True(t, ok)
	assert.Equal(t, "credential_chain", secret.Props["provider"])
	assert.NotContains(t, secret.Props, "access_key_id")

	azure := newTestLanceDBConn(t, map[string]string{
		"path":                "az://my-container/lancedb",
		"azure_account_name":  "acct",
		"azure_account_key":   "a2V5",
		"azure_sas_token":     "?sv=2024",
		"azure_tenant_id":     "tenant",
		"azure_client_id":     "client",
		"azure_client_secret": "client-secret",
	})
	require.NoError(t, azure.Init())
	secret, ok = azure.makeSecret()
	require.True(t, ok)
	assert.Equal(t, "az://my-container/", secret.Props["scope"])
	assert.Equal(t, "acct", secret.Props["account_name"])
	assert.Equal(t, "a2V5", secret.Props["account_key"])

	// SAS is only used when there is no account key
	sas := newTestLanceDBConn(t, map[string]string{
		"path":               "abfss://container@acct.dfs.core.windows.net/lancedb",
		"azure_account_name": "acct",
		"azure_sas_token":    "?sv=2024",
	})
	require.NoError(t, sas.Init())
	secret, ok = sas.makeSecret()
	require.True(t, ok)
	assert.Equal(t, "abfss://container@acct.dfs.core.windows.net/", secret.Props["scope"])
	assert.Equal(t, "sv=2024", secret.Props["sas_token"])
	assert.NotContains(t, secret.Props, "account_key")

	gcs := newTestLanceDBConn(t, map[string]string{
		"path":         "gs://my-bucket/lancedb",
		"gcs_key_file": "/tmp/gcs.json",
	})
	require.NoError(t, gcs.Init())
	secret, ok = gcs.makeSecret()
	require.True(t, ok)
	assert.Equal(t, "config", secret.Props["provider"])
	assert.Equal(t, "/tmp/gcs.json", secret.Props["google_application_credentials"])
}

// Object stores outside the s3 / gs / az families resolve their own
// credentials, so no secret is registered for them.
func TestLanceDBConnSecretSkippedForOtherStores(t *testing.T) {
	for _, path := range []string{"oss://my-bucket/lancedb", "hf://datasets/org/repo", "r2://my-bucket/lancedb"} {
		conn := newTestLanceDBConn(t, map[string]string{"path": path})
		require.NoError(t, conn.Init())
		_, ok := conn.makeSecret()
		assert.False(t, ok, path)
	}
}

// dBase fixtures under test/dbf:
//
//	TEST.DBF + TEST.FPT
//	  FoxPro (0x32) with every field type, a memo field and one deleted record.
//	  https://github.com/Valentin-Kaiser/go-dbase (BSD-3-Clause)
//	expense categories.dbf
//	  FoxPro, table name containing a space.
//	  https://github.com/Valentin-Kaiser/go-dbase (BSD-3-Clause)
//	dbase_03.dbf
//	  dBase III (0x03): 14 records, blank numeric / date fields.
//	dbase_8b.dbf + dbase_8b.dbt
//	  dBase IV (0x8B) with a `.dbt` memo, which the reader cannot open.
//	  https://github.com/infused/dbf (MIT), dbase_03.dbf and dbase_8b.dbf
//	nullable.dbf
//	  written with the reader library, holding nullable and variable length
//	  varchar / varbinary fields, with a null record.
const dbfTestDir = "test/dbf"

func dbfConn(t *testing.T, path string) Connection {
	t.Helper()

	conn, err := NewConn("dbase://" + path)
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	return conn
}

func TestDbaseConnectionURL(t *testing.T) {
	conn := dbfConn(t, dbfTestDir+"/TEST.DBF")

	assert.Equal(t, dbio.TypeDbDBase, conn.GetType())
	assert.Equal(t, "main", conn.GetProp("schema"))
	assert.Equal(t, dbfTestDir+"/TEST.DBF", conn.GetProp("path"))
}

func TestDbasePathFromURL(t *testing.T) {
	for url, expected := range map[string]string{
		"dbase:///data/tables":             "/data/tables",
		"dbase://./tables":                 "./tables",
		"dbase://tables":                   "tables",
		"dbase://relative/tables":          "relative/tables",
		"dbase:///data/my%20tables/x.dbf":  "/data/my tables/x.dbf",
		"DBF:///data/tables":               "/data/tables",
		"/data/tables":                     "/data/tables",
		"dbase:///data/100%25%20tables":    "/data/100% tables",
		"dbase:///data/tables?x=1&y=2":     "/data/tables?x=1&y=2",
		"dbase:///data/back%2Fslash/x.dbf": "/data/back/slash/x.dbf",
		"dbase://":                         "",
	} {
		assert.Equal(t, expected, DbasePathFromURL(url), url)
	}
}

func TestDbaseColumns(t *testing.T) {
	conn := dbfConn(t, dbfTestDir+"/dbase_03.dbf")

	columns, err := conn.GetColumns(`"dbase_03"`)
	require.NoError(t, err)
	require.Len(t, columns, 31)

	for _, tc := range []struct {
		position int // Point_ID is defined twice, so columns are checked by position
		name     string
		colType  iop.ColumnType
		dbType   string
		prec     int
		scale    int
	}{
		{1, "Point_ID", iop.TextType, "character(12)", 0, 0},
		{8, "Comments", iop.TextType, "character(60)", 0, 0},
		{9, "Date_Visit", iop.DateType, "date", 0, 0},
		{11, "Max_PDOP", iop.DecimalType, "numeric(5,1)", 5, 1},
		{20, "Unfilt_Pos", iop.BigIntType, "numeric", 10, 0},
		{24, "GPS_Second", iop.DecimalType, "numeric(12,3)", 12, 3},
		{28, "Std_Dev", iop.DecimalType, "numeric(16,6)", 16, 6},
		{31, "Point_ID1", iop.BigIntType, "numeric", 9, 0}, // the repeated name is suffixed
	} {
		col := columns[tc.position-1]
		assert.Equal(t, tc.name, col.Name)
		assert.Equal(t, tc.position, col.Position)
		assert.Equal(t, tc.colType, col.Type, tc.name)
		assert.Equal(t, tc.dbType, col.DbType, tc.name)
		assert.Equal(t, tc.prec, col.DbPrecision, tc.name)
		assert.Equal(t, tc.scale, col.DbScale, tc.name)
		assert.Equal(t, "dbase_03", col.Table, tc.name)
	}

	// sling cannot tell repeated column names apart, so the second one is
	// suffixed as the file readers do with repeated headers
	assert.Nil(t, columns.GetColumn("Point_ID2"))
	data, err := conn.Query(`select "Point_ID", "Point_ID1" from "dbase_03" limit 2`)
	require.NoError(t, err)
	assert.Equal(t, []any{"0507121", int64(401)}, data.Rows[0])
	assert.Equal(t, []any{"0507122", int64(402)}, data.Rows[1])
}

func TestDbaseRows(t *testing.T) {
	conn := dbfConn(t, dbfTestDir+"/dbase_03.dbf")

	data, err := conn.Query(`select * from "dbase_03"`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 14)

	// decimal values are kept as strings, as sling does for every connection
	row := data.Rows[0]
	assert.Equal(t, "0507121", row[0])
	assert.Equal(t, "CMP", row[1])
	assert.Equal(t, time.Date(2005, 7, 12, 0, 0, 0, 0, time.UTC), row[8])
	assert.Equal(t, "5.2", row[10])
	assert.Equal(t, int64(2), row[19])
	assert.Equal(t, "226625", row[23])
	assert.Equal(t, "1131.323", row[24])
	assert.Equal(t, "0.897088", row[27])

	// a blank number is stored as spaces and is not a zero
	assert.Nil(t, data.Rows[1][27])
	assert.Nil(t, data.Rows[13][27])
	// a blank character field is an empty string
	assert.Equal(t, "", data.Rows[0][4])
}

func TestDbaseFoxProFieldTypes(t *testing.T) {
	conn := dbfConn(t, dbfTestDir+"/TEST.DBF")

	columns, err := conn.GetColumns(`"TEST"`)
	require.NoError(t, err)
	require.Len(t, columns, 16)

	for _, tc := range []struct {
		name    string
		colType iop.ColumnType
		dbType  string
	}{
		{"PRODUCTID", iop.IntegerType, "integer"},
		{"PRODNAME", iop.TextType, "character(20)"},
		{"PRICE", iop.DecimalType, "currency"},
		{"DOUBLE", iop.DecimalType, "double"},
		{"DATE", iop.DateType, "date"},
		{"DATETIME", iop.DatetimeType, "datetime"},
		{"INTEGER", iop.DecimalType, "float(4,2)"},
		{"FLOAT", iop.IntegerType, "integer"},
		{"ACTIVE", iop.BoolType, "logical"},
		{"DESC", iop.TextType, "memo(4)"},
		{"TAX", iop.DecimalType, "numeric(8,2)"},
		{"INSTOCK", iop.BigIntType, "numeric"},
		{"BLOB", iop.BinaryType, "blob(4)"},
		{"VARBIN_NIL", iop.BinaryType, "varbinary(10)"},
		{"VAR_NIL", iop.TextType, "varchar(254)"},
		{"VAR", iop.TextType, "varchar(10)"},
	} {
		col := columns.GetColumn(tc.name)
		require.NotNil(t, col, tc.name)
		assert.Equal(t, tc.colType, col.Type, tc.name)
		assert.Equal(t, tc.dbType, col.DbType, tc.name)
	}

	// the table holds 3 records, one of which is deleted
	count, err := conn.GetCount(`"TEST"`)
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)

	data, err := conn.Query(`select * from "TEST"`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 2)

	row := data.Rows[0]
	assert.Equal(t, int64(1), row[0])
	assert.Equal(t, "TEST PRODUCT", row[1])
	assert.Equal(t, "12.3456", row[2])
	assert.Equal(t, "78.9", row[3])
	assert.Equal(t, time.Date(2022, 4, 10, 0, 0, 0, 0, time.UTC), row[4])
	assert.Equal(t, "true", row[8])                // booleans are kept as strings, as sling does
	assert.Equal(t, "PRODUCT DESCRIPTION", row[9]) // memo, read from the .fpt file
	assert.Equal(t, "19.99", row[10])
	assert.Equal(t, int64(1), row[11])
	assert.Nil(t, row[12]) // blank blob
	assert.Equal(t, []byte{17, 34, 51, 68, 85, 102, 119, 136, 153, 170}, row[13])
	assert.Equal(t, "Test value with variable length", row[14])
	assert.Equal(t, "", row[15])

	// the second record has a shorter varbinary
	assert.Equal(t, []byte{170, 187, 204}, data.Rows[1][13])
}

func TestDbaseTablesInFolder(t *testing.T) {
	conn := dbfConn(t, dbfTestDir)

	tables, err := conn.GetTables("main")
	require.NoError(t, err)
	assert.ElementsMatch(t,
		[]string{"TEST", "dbase_03", "dbase_8b", "expense categories", "nullable", "test1k_dbase"},
		tables.ColValuesStr(1),
	)

	schemata, err := conn.GetSchemata(SchemataLevelColumn, "main")
	require.NoError(t, err)
	assert.Len(t, schemata.Tables(), 6)
	assert.Equal(t, "expense categories", schemata.Tables()["main.main.expense categories"].Name)
	assert.Len(t, schemata.Tables()["main.main.expense categories"].Columns, 3)

	// the file extension is not part of the table name, and names are matched
	// without case
	exists, err := conn.TableExists(Table{Name: "test.dbf", Dialect: conn.GetType()})
	require.NoError(t, err)
	assert.False(t, exists)

	exists, err = conn.TableExists(Table{Name: "Test", Dialect: conn.GetType()})
	require.NoError(t, err)
	assert.True(t, exists)

	count, err := conn.GetCount(`"expense categories"`)
	require.NoError(t, err)
	assert.Equal(t, int64(5), count)

	data, err := conn.Query(`select * from "expense categories"`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 5)
	assert.Equal(t, []any{int64(1), "Meals", int64(500)}, data.Rows[0])
}

func TestDbaseSingleFileRoot(t *testing.T) {
	conn := dbfConn(t, dbfTestDir+"/TEST.DBF")

	tables, err := conn.GetTables("main")
	require.NoError(t, err)
	assert.Equal(t, []string{"TEST"}, tables.ColValuesStr(1))

	data, err := conn.Query(`select "PRODNAME" from "TEST"`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 2)
	assert.Equal(t, "TEST PRODUCT", data.Rows[0][0])
}

func TestDbaseStatements(t *testing.T) {
	conn := dbfConn(t, dbfTestDir)

	for _, tc := range []struct {
		sql   string
		rows  int
		cols  int
		first string // first column of the first row
	}{
		{`select * from "dbase_03" limit 2`, 2, 31, "0507121"},
		{`select * from "dbase_03" limit 3 offset 12`, 2, 31, "05071232"},
		{`select "Point_ID", "Max_PDOP" from "dbase_03"`, 14, 2, "0507121"},
		{`select "Point_ID" as "pid" from "dbase_03"`, 14, 1, "0507121"},
		{`select * from "dbase_03" where 1=0`, 0, 31, ""},
		{`select * from "main"."main"."dbase_03" limit 1`, 1, 31, "0507121"},
		// a derived table, as generated when a limit is applied to a query
		{"select * from (\n  select \"Point_ID\" from \"dbase_03\" limit 4\n) as t limit 2 offset 1", 2, 1, "0507122"},
	} {
		data, err := conn.Query(tc.sql)
		require.NoError(t, err, tc.sql)
		assert.Len(t, data.Rows, tc.rows, tc.sql)
		assert.Len(t, data.Columns, tc.cols, tc.sql)
		if tc.rows > 0 {
			assert.Equal(t, tc.first, data.Rows[0][0], tc.sql)
		}
	}

	// the statement sling generates for a table read with a limit and offset
	table := Table{Name: "dbase_03", Schema: "main", Database: "main", Dialect: conn.GetType()}
	data, err := conn.Query(table.Select(SelectOptions{
		Fields: []string{"Point_ID"},
		Limit:  g.Ptr(3),
		Offset: 2,
	}))
	require.NoError(t, err)
	require.Len(t, data.Rows, 3)
	assert.Equal(t, []string{"Point_ID"}, data.Columns.Names())
	assert.Equal(t, "0507123", data.Rows[0][0])

	// a projection over a derived table
	data, err = conn.Query("select \"Max_PDOP\" from (select * from \"dbase_03\") t")
	require.NoError(t, err)
	require.Len(t, data.Rows, 14)
	assert.Equal(t, "Max_PDOP", data.Columns[0].Name)

	// dBase has no query engine: anything else is rejected
	for _, sql := range []string{
		`select * from "dbase_03" where "Max_PDOP" > 5`,
		`select count(*) from "dbase_03"`,
		`select * from "dbase_03" order by "Point_ID"`,
		`select * from "dbase_03" join "TEST" on 1=1`,
		`select "Point_ID" * 2 from "dbase_03"`,
		`select * from "nope"`,
		`insert into "dbase_03" values (1)`,
		`select 1`,
		`select * from "dbase_03" limit abc`,
	} {
		_, err := conn.Query(sql)
		assert.Error(t, err, sql)
	}

	// the missing table is reported with the available ones
	_, err = conn.Query(`select * from "nope"`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dbase_03")

	// writing is not supported
	_, err = conn.ExecContext(context.Background(), `insert into "dbase_03" values (1)`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read-only")
}

func TestDbaseUnsupportedMemoFile(t *testing.T) {
	conn := dbfConn(t, dbfTestDir)

	// the columns are readable, the records are not
	columns, err := conn.GetColumns(`"dbase_8b"`)
	require.NoError(t, err)
	require.Len(t, columns, 6)
	assert.Equal(t, iop.TextType, columns.GetColumn("MEMO").Type)

	_, err = conn.Query(`select * from "dbase_8b"`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dbase_8b.dbt")
}

func TestDbaseVariableLengthFields(t *testing.T) {
	conn := dbfConn(t, dbfTestDir+"/nullable.dbf")

	columns, err := conn.GetColumns(`"nullable"`)
	require.NoError(t, err)
	require.Len(t, columns, 5)

	data, err := conn.Query(`select * from "NULLABLE"`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 3)

	// a value shorter than the field is stored with its length in the last
	// byte of the field, flagged in the record's null flag field
	assert.Equal(t, []any{int64(1), "alpha", "notes one", []byte{1, 2, 3}, "12.34"}, data.Rows[0])
	// a value marked as null, and one that fills its field entirely
	assert.Equal(t, []any{int64(2), nil, "second", nil, "0"}, data.Rows[1])
	assert.Equal(t, []any{int64(3), "full length name 123", "third", []byte{1, 2, 3, 4, 5, 6, 7, 8}, "7"}, data.Rows[2])
}

func TestDbaseTrimSpacesProp(t *testing.T) {
	path, err := filepath.Abs(dbfTestDir + "/TEST.DBF")
	require.NoError(t, err)
	_, err = os.Stat(path)
	require.NoError(t, err)

	conn, err := NewConn("dbase://" + path)
	require.NoError(t, err)
	conn.SetProp("trim_spaces", "false")
	require.NoError(t, conn.Connect())

	data, err := conn.Query(`select "PRODNAME" from "TEST" limit 1`)
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	assert.Equal(t, "TEST PRODUCT        ", data.Rows[0][0])
}

// ---------------------------------------------------------------------------
// DynamoDB
// ---------------------------------------------------------------------------

// sling renders a select into a JSON scan descriptor, but a table name or a
// `select ... from <table>` can reach the connector as well.
func TestDynamoDBScanRef(t *testing.T) {
	cases := []struct {
		name     string
		ref      string
		table    string
		descr    map[string]any
		errMatch string
	}{
		{
			name:  "table name",
			ref:   "my_table",
			table: "my_table",
		},
		{
			name:  "schema qualified table name",
			ref:   "default.my_table",
			table: "default.my_table",
		},
		{
			name:  "scan descriptor",
			ref:   `{"table": "my_table", "filter": {"code": {"$gt": 5}}, "fields": ["id"], "limit": 10}`,
			table: "my_table",
			descr: map[string]any{
				"table":  "my_table",
				"filter": map[string]any{"code": map[string]any{"$gt": float64(5)}},
				"fields": []any{"id"},
				"limit":  float64(10),
			},
		},
		{
			name:  "scan descriptor with sql markers",
			ref:   `{"table": "my_table", "limit": 1} /* GetSQLColumns */  /* nD */`,
			table: "my_table",
			descr: map[string]any{"table": "my_table", "limit": float64(1)},
		},
		{
			name:     "scan descriptor without table",
			ref:      `{"limit": 10}`,
			errMatch: "missing the table",
		},
		{
			name:  "select with fields and limit",
			ref:   "select id, name from my_table limit 5",
			table: "my_table",
			descr: map[string]any{
				"table":  "my_table",
				"fields": []string{"id", "name"},
				"limit":  5,
			},
		},
		{
			name:  "select star",
			ref:   "SELECT * FROM `my_table`;",
			table: "my_table",
			descr: map[string]any{"table": "my_table"},
		},
		{
			name:     "select with where",
			ref:      "select id from my_table where rating > 5",
			errMatch: "`WHERE` cannot be applied",
		},
		{
			name:     "select with order by",
			ref:      "select id from my_table order by id",
			errMatch: "`ORDER BY` cannot be applied",
		},
		{
			name:     "empty reference",
			ref:      "  ",
			errMatch: "no table specified",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			table, descr, err := dynamoDBScanRef(tc.ref)
			if tc.errMatch != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errMatch)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.table, table)
			assert.Equal(t, tc.descr, descr)
		})
	}
}

func TestDynamoDBIsTableName(t *testing.T) {
	for _, name := range []string{"my_table", "My.Table-1", `"my_table"`} {
		assert.True(t, dynamoDBIsTableName(name), name)
	}
	for _, name := range []string{"", "1=1", "select 1", "my table", "{}"} {
		assert.False(t, dynamoDBIsTableName(name), name)
	}
}

// The DDL sling generates is the only carrier of the key definition, so parsing
// it back out must handle single and composite keys.
func TestDynamoDBParseDDL(t *testing.T) {
	ddl := "create table \"default\".\"my_table\" (\n  \"id\" numeric,\n  \"code\" bigint,\n  \"name\" text,\n  primary key (\"id\", \"code\")\n)"

	def, err := parseDynamoDBDDL(ddl)
	require.NoError(t, err)
	assert.Equal(t, "my_table", def.Name)
	assert.Equal(t, []string{"id", "code"}, def.KeyColumns)
	assert.Equal(t, ddbtypes.ScalarAttributeTypeN, def.KeyTypes["id"])
	assert.Equal(t, ddbtypes.ScalarAttributeTypeN, def.KeyTypes["code"])

	// single key, and the key type follows the column type
	def, err = parseDynamoDBDDL("create table my_table (id text, primary key (id))")
	require.NoError(t, err)
	assert.Equal(t, []string{"id"}, def.KeyColumns)
	assert.Equal(t, ddbtypes.ScalarAttributeTypeS, def.KeyTypes["id"])

	// no primary key at all
	_, err = parseDynamoDBDDL("create table my_table (id numeric)")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires a primary key")

	// more than two key columns cannot be a DynamoDB key
	_, err = parseDynamoDBDDL("create table my_table (a text, b text, c text, primary key (a, b, c))")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "at most 2 key columns")

	// a key column that is not part of the column list
	_, err = parseDynamoDBDDL("create table my_table (a text, primary key (b))")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not part of the table definition")
}

// `primary_key` reaches the connector as column metadata (sling does not set the
// key type on target columns), and DynamoDB tables cannot exist without a key.
func TestDynamoDBKeyColumns(t *testing.T) {
	columns := iop.Columns{
		{Name: "id", Position: 1, Type: iop.BigIntType},
		{Name: "code", Position: 2, Type: iop.BigIntType},
		{Name: "email", Position: 3, Type: iop.StringType},
	}

	conn := &DynamoDBConn{}

	// explicit target keys win
	table := Table{Name: "t", Dialect: dbio.TypeDbDynamoDB, Keys: TableKeys{iop.PrimaryKey: []string{"email"}}}
	assert.Equal(t, []string{"email"}, conn.dynamoDBKeyColumns(table, columns))

	// then the source primary key, as recorded by sling
	sourced := columns.Clone()
	require.NoError(t, sourced.SetMetadata(iop.PrimaryKey.MetadataKey(), "source", "id", "code"))
	assert.Equal(t, []string{"id", "code"}, conn.dynamoDBKeyColumns(Table{Name: "t", Dialect: dbio.TypeDbDynamoDB}, sourced))

	// then a key type set on the columns themselves
	keyed := columns.Clone()
	require.NoError(t, keyed.SetKeys(iop.PrimaryKey, "email"))
	assert.Equal(t, []string{"email"}, conn.dynamoDBKeyColumns(Table{Name: "t", Dialect: dbio.TypeDbDynamoDB}, keyed))

	// and nothing when no key is declared
	assert.Empty(t, conn.dynamoDBKeyColumns(Table{Name: "t", Dialect: dbio.TypeDbDynamoDB}, columns))
}

// Values are stored with the type of their column: numbers as N (never as S),
// booleans as BOOL, and timestamps as ISO strings.
func TestDynamoDBFilterValueTypes(t *testing.T) {
	cases := []struct {
		name    string
		raw     any
		col     *iop.Column
		want    ddbtypes.AttributeValue
		errText string
	}{
		{name: "json number", raw: float64(5), col: &iop.Column{Name: "code", Type: iop.BigIntType},
			want: &ddbtypes.AttributeValueMemberN{Value: "5"}},
		{name: "integer column", raw: "42", col: &iop.Column{Name: "code", Type: iop.BigIntType},
			want: &ddbtypes.AttributeValueMemberN{Value: "42"}},
		{name: "float column", raw: "89.983", col: &iop.Column{Name: "rating", Type: iop.FloatType},
			want: &ddbtypes.AttributeValueMemberN{Value: "89.983"}},
		{name: "quoted sql literal", raw: "'abc'", col: &iop.Column{Name: "name", Type: iop.StringType},
			want: &ddbtypes.AttributeValueMemberS{Value: "abc"}},
		{name: "boolean column", raw: "true", col: &iop.Column{Name: "target", Type: iop.BoolType},
			want: &ddbtypes.AttributeValueMemberBOOL{Value: true}},
		{name: "timestamp column", raw: "2019-08-19T17:02:09.000Z", col: &iop.Column{Name: "create_dt", Type: iop.TimestampType},
			want: &ddbtypes.AttributeValueMemberS{Value: "2019-08-19T17:02:09.000Z"}},
		{name: "not a number", raw: "abc", col: &iop.Column{Name: "code", Type: iop.BigIntType},
			errText: "is not a number"},
		{name: "null value", raw: nil, col: &iop.Column{Name: "code", Type: iop.BigIntType}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			av, err := dynamoDBFilterValue(tc.raw, tc.col)
			if tc.errText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errText)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, av)
		})
	}
}

func TestDynamoDBFilterExpression(t *testing.T) {
	columns := iop.Columns{
		{Name: "id", Position: 1, Type: iop.BigIntType},
		{Name: "name", Position: 2, Type: iop.StringType},
		{Name: "code", Position: 3, Type: iop.BigIntType},
	}

	// one condition per column: expressions are built in map order, so each
	// assertion stays on a single column
	filter := newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"code": map[string]any{"$gt": float64(5)}}, columns))
	assert.Equal(t, "#n0 > :v0", filter.expression())
	assert.Equal(t, "5", filter.values[":v0"].(*ddbtypes.AttributeValueMemberN).Value)

	// conditions on the same column share one attribute name alias
	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"code": map[string]any{"$gt": float64(5), "$lte": float64(10)}}, columns))
	assert.Equal(t, map[string]string{"#n0": "code"}, filter.names)
	assert.Len(t, filter.values, 2)
	assert.Contains(t, filter.expression(), "#n0 > ")
	assert.Contains(t, filter.expression(), "#n0 <= ")

	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"name": map[string]any{"$begins_with": "ab"}}, columns))
	assert.Equal(t, "begins_with(#n0, :v0)", filter.expression())
	assert.Equal(t, "ab", filter.values[":v0"].(*ddbtypes.AttributeValueMemberS).Value)

	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"id": float64(3)}, columns))
	assert.Equal(t, "#n0 = :v0", filter.expression())

	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"code": map[string]any{"$in": []any{float64(1), float64(2)}}}, columns))
	assert.Equal(t, "#n0 IN (:v0, :v1)", filter.expression())

	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"code": map[string]any{"$between": []any{float64(1), float64(9)}}}, columns))
	assert.Equal(t, "#n0 BETWEEN :v0 AND :v1", filter.expression())

	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{"code": map[string]any{"$exists": true}}, columns))
	assert.Equal(t, "attribute_exists(#n0)", filter.expression())

	// multiple columns are ANDed
	filter = newDynamoDBFilter()
	require.NoError(t, filter.add(map[string]any{
		"id":   float64(3),
		"code": map[string]any{"$gt": float64(1)},
	}, columns))
	assert.Len(t, filter.names, 2)
	assert.Contains(t, filter.expression(), " AND ")

	// unsupported operators are rejected instead of silently ignored
	filter = newDynamoDBFilter()
	err := filter.add(map[string]any{"code": map[string]any{"gt": float64(1)}}, columns)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported filter operator gt")
}

// Writing then reading an item must preserve the value and its type, since
// DynamoDB stores only the attribute types.
func TestDynamoDBRowRoundTrip(t *testing.T) {
	columns := iop.Columns{
		{Name: "id", Position: 1, Type: iop.BigIntType},
		{Name: "rating", Position: 2, Type: iop.FloatType},
		{Name: "email", Position: 3, Type: iop.StringType},
		{Name: "target", Position: 4, Type: iop.BoolType},
		{Name: "create_dt", Position: 5, Type: iop.TimestampType},
		{Name: "tags", Position: 6, Type: iop.JsonType},
		{Name: "missing", Position: 7, Type: iop.StringType},
	}

	createDt := time.Date(2019, 8, 19, 17, 2, 9, 0, time.UTC)
	row := []any{int64(2), 89.983, "tmee1@example.com", true, createDt, `{"a": [1, 2], "b": "c"}`, nil}

	conn := &DynamoDBConn{}
	item, err := conn.rowToItem(columns, row, []string{"id"})
	require.NoError(t, err)

	assert.Equal(t, &ddbtypes.AttributeValueMemberN{Value: "2"}, item["id"])
	assert.Equal(t, &ddbtypes.AttributeValueMemberN{Value: "89.983"}, item["rating"])
	assert.Equal(t, &ddbtypes.AttributeValueMemberS{Value: "tmee1@example.com"}, item["email"])
	assert.Equal(t, &ddbtypes.AttributeValueMemberBOOL{Value: true}, item["target"])
	assert.Equal(t, &ddbtypes.AttributeValueMemberS{Value: "2019-08-19T17:02:09Z"}, item["create_dt"])
	// nulls are omitted, not written as NULL attributes
	_, ok := item["missing"]
	assert.False(t, ok)
	// json is stored natively, not as a string
	_, ok = item["tags"].(*ddbtypes.AttributeValueMemberM)
	assert.True(t, ok, "expected a map attribute for json, got %T", item["tags"])

	back, err := conn.itemToRow(item, columns)
	require.NoError(t, err)
	assert.Equal(t, int64(2), back[0])
	assert.Equal(t, 89.983, back[1])
	assert.Equal(t, "tmee1@example.com", back[2])
	assert.Equal(t, true, back[3])
	assert.Equal(t, createDt, back[4])
	assert.JSONEq(t, `{"a": [1, 2], "b": "c"}`, back[5].(string))
	assert.Nil(t, back[6])

	// the key must be present on every item
	_, err = conn.rowToItem(columns, []any{nil, 1.5, "x", false, createDt, nil, nil}, []string{"id"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "key attribute id is missing")
}

// A table cannot exist without a key, and keying on a data column would collapse
// rows whose values repeat (writes are upserts), so sling adds one when the
// stream declares none.
func TestDynamoDBSyntheticKey(t *testing.T) {
	conn, err := NewConn("dynamodb://us-east-1")
	require.NoError(t, err)
	dynamo := conn.(*DynamoDBConn)

	columns := iop.Columns{
		{Name: "id", Position: 1, Type: iop.BigIntType},
		{Name: "name", Position: 2, Type: iop.StringType},
	}

	// no key declared: a key column is added and becomes the primary key
	data := columns.Dataset()
	ddl, err := dynamo.GenerateDDL(Table{Name: "t", Dialect: dbio.TypeDbDynamoDB}, data, false)
	require.NoError(t, err)
	assert.Contains(t, ddl, `primary key (_sling_id)`)
	assert.Contains(t, ddl, "_sling_id string")

	def, err := parseDynamoDBDDL(ddl)
	require.NoError(t, err)
	assert.Equal(t, []string{"_sling_id"}, def.KeyColumns)

	// a declared primary key is used as-is
	declared := columns.Dataset()
	require.NoError(t, declared.Columns.SetKeys(iop.PrimaryKey, "id"))
	ddl, err = dynamo.GenerateDDL(Table{Name: "t", Dialect: dbio.TypeDbDynamoDB}, declared, false)
	require.NoError(t, err)
	assert.Contains(t, ddl, `primary key (id)`)
	assert.NotContains(t, ddl, "_sling_id")

	// a declared unique key is the upsert identity of a key-value store
	unique := columns.Dataset()
	table := Table{Name: "t", Dialect: dbio.TypeDbDynamoDB, Keys: TableKeys{iop.UniqueKey: []string{"id"}}}
	ddl, err = dynamo.GenerateDDL(table, unique, false)
	require.NoError(t, err)
	assert.Contains(t, ddl, `primary key (id)`)

	// the added column avoids the data's own column names
	assert.Equal(t, "_sling_id", dynamoDBSyntheticKeyName(columns))
	assert.Equal(t, "_sling_id2", dynamoDBSyntheticKeyName(iop.Columns{{Name: "_sling_id"}}))

	// every row of a table keyed by the added column gets its own key value
	row := []any{int64(1), "a"}
	item, err := dynamo.rowToItem(columns, row, []string{"_sling_id"})
	require.NoError(t, err)
	other, err := dynamo.rowToItem(columns, row, []string{"_sling_id"})
	require.NoError(t, err)
	assert.NotEmpty(t, item["_sling_id"])
	assert.NotEqual(t, item["_sling_id"], other["_sling_id"])
}

// sling soft-deletes the rows missing from a stream with an update carrying a
// `not exists` subquery over the stream's keys.
func TestDynamoDBParseNotExistsJoin(t *testing.T) {
	// as rendered by the `core.delete_where_not_exist` / `update_where_not_exist`
	// templates: the `not exists` clause sits on its own indented lines
	text := `where _sling_deleted_at is null
  and not exists (
      select 1 from "default"."test1k_dynamodb_pg_temp_ids" 
      where "default"."test1k_dynamodb_pg".id = "default"."test1k_dynamodb_pg_temp_ids".id and "default"."test1k_dynamodb_pg".email = "default"."test1k_dynamodb_pg_temp_ids".email
  )`

	join, err := parseDynamoDBNotExistsJoin(text)
	require.NoError(t, err)
	assert.Equal(t, "test1k_dynamodb_pg_temp_ids", join.Table)
	assert.Equal(t, []string{"id", "email"}, join.Columns)

	keyJoin := join

	// a statement without the clause carries no join
	join, err = parseDynamoDBNotExistsJoin("where _sling_deleted_at is null")
	require.NoError(t, err)
	assert.Empty(t, join.Table)

	// the remaining conditions stay parseable
	filter, err := parseDynamoDBWhere(stripDynamoDBNotExistsJoin(text))
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"_sling_deleted_at": map[string]any{"$exists": false}}, filter)

	// the key signature of an item compares the joined columns only
	item := map[string]ddbtypes.AttributeValue{
		"id":    &ddbtypes.AttributeValueMemberN{Value: "1"},
		"email": &ddbtypes.AttributeValueMemberS{Value: "a@example.com"},
		"other": &ddbtypes.AttributeValueMemberS{Value: "ignored"},
	}
	sameKey := map[string]ddbtypes.AttributeValue{
		"id":    &ddbtypes.AttributeValueMemberN{Value: "1"},
		"email": &ddbtypes.AttributeValueMemberS{Value: "a@example.com"},
	}
	other := map[string]ddbtypes.AttributeValue{
		"id":    &ddbtypes.AttributeValueMemberN{Value: "2"},
		"email": &ddbtypes.AttributeValueMemberS{Value: "a@example.com"},
	}
	assert.Equal(t, dynamoDBItemKey(item, keyJoin.Columns), dynamoDBItemKey(sameKey, keyJoin.Columns))
	assert.NotEqual(t, dynamoDBItemKey(item, keyJoin.Columns), dynamoDBItemKey(other, keyJoin.Columns))
}

func TestDynamoDBParseWhere(t *testing.T) {
	cases := []struct {
		name    string
		where   string
		want    map[string]any
		errText string
	}{
		{name: "is null", where: `where "flag" is null`,
			want: map[string]any{"flag": map[string]any{"$exists": false}}},
		{name: "is not null", where: "where flag is not null",
			want: map[string]any{"flag": map[string]any{"$exists": true}}},
		{name: "equality", where: "where id = 5", want: map[string]any{"id": map[string]any{"$eq": float64(5)}}},
		{name: "quoted string", where: `where name = 'a b'`, want: map[string]any{"name": map[string]any{"$eq": "a b"}}},
		{name: "comparison", where: "where code >= 2.5", want: map[string]any{"code": map[string]any{"$gte": 2.5}}},
		{name: "not equal", where: `where op <> 'D'`, want: map[string]any{"op": map[string]any{"$ne": "D"}}},
		{name: "qualified column and parenthesis", where: `where ("t"."id" > 1)`, want: map[string]any{"id": map[string]any{"$gt": float64(1)}}},
		{name: "joined conditions", where: "where id > 1 and name = 'x'",
			want: map[string]any{"id": map[string]any{"$gt": float64(1)}, "name": map[string]any{"$eq": "x"}}},
		{name: "empty", where: "", want: map[string]any{}},
		{name: "attribute name with dash", where: `where "first-name" is null`,
			want: map[string]any{"first-name": map[string]any{"$exists": false}}},
		{name: "negative literal", where: "where code > -5", want: map[string]any{"code": map[string]any{"$gt": float64(-5)}}},
		{name: "tautology", where: "where 1=1", want: map[string]any{}},
		{name: "tautology with spaces", where: "where 1 = 1 and code > 2",
			want: map[string]any{"code": map[string]any{"$gt": float64(2)}}},
		{name: "unsupported", where: "where lower(name) = 'x'", errText: "could not parse condition"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			filter, err := parseDynamoDBWhere(tc.where)
			if tc.errText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errText)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, filter)
		})
	}
}

func TestDynamoDBParseAssignments(t *testing.T) {
	cases := []struct {
		name    string
		set     string
		col     string
		want    ddbtypes.AttributeValue
		remove  bool
		isTime  bool
		errText string
	}{
		{name: "now", set: "set _sling_deleted_at = current_timestamp", col: "_sling_deleted_at", isTime: true},
		{name: "quoted literal", set: "set op = 'D'", col: "op", want: &ddbtypes.AttributeValueMemberS{Value: "D"}},
		{name: "number literal", set: "set code = 5", col: "code", want: &ddbtypes.AttributeValueMemberN{Value: "5"}},
		{name: "bool literal", set: "set target = false", col: "target", want: &ddbtypes.AttributeValueMemberBOOL{Value: false}},
		{name: "null removes the attribute", set: "set deleted_at = null", col: "deleted_at", remove: true},
		{name: "unsupported expression", set: "set code = code + 1", errText: "unsupported value"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assignments, err := parseDynamoDBAssignments(tc.set[len("set "):])
			if tc.errText != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errText)
				return
			}
			require.NoError(t, err)
			require.Contains(t, assignments, tc.col)

			assignment := assignments[tc.col]
			assert.Equal(t, tc.remove, assignment.remove)
			if tc.remove {
				return
			}
			if tc.isTime {
				member, ok := assignment.value.(*ddbtypes.AttributeValueMemberS)
				require.True(t, ok)
				_, err := time.Parse(time.RFC3339Nano, member.Value)
				require.NoError(t, err)
				return
			}
			assert.Equal(t, tc.want, assignment.value)
		})
	}
}

// discover passes table patterns, not just names: `default.*` arrives as a
// wildcard while a bare schema arrives as an empty name.
func TestDynamoDBMatchTableNames(t *testing.T) {
	assert.True(t, dynamoDBMatchTableNames("test1k_dynamodb", []string{"test1k_dynamodb"}))
	assert.False(t, dynamoDBMatchTableNames("test1k_dynamodb", []string{"test1k_dynamodb_wide"}))
	assert.True(t, dynamoDBMatchTableNames("test1k_dynamodb", []string{"*"}))
	assert.True(t, dynamoDBMatchTableNames("test1k_dynamodb_wide", []string{"test1k_dynamodb_*"}))
	assert.False(t, dynamoDBMatchTableNames("test1k_dynamodb_wide", []string{"test1k_dynamodb_v*"}))
	assert.True(t, dynamoDBMatchTableNames("t1", []string{"other", "t?"}))
}

// sling runs lifecycle statements through the read path too (a query hook
// cannot tell a statement from a select without a SQL engine), so they must be
// told apart from table names and scan descriptors.
func TestDynamoDBIsStatement(t *testing.T) {
	assert.True(t, isDynamoDBStatement("drop table if exists my_table"))
	assert.True(t, isDynamoDBStatement("  DROP TABLE my_table  "))
	assert.True(t, isDynamoDBStatement("truncate table my_table"))
	assert.True(t, isDynamoDBStatement(`create table "t" (id number, primary key (id))`))
	assert.True(t, isDynamoDBStatement("delete from t where 1=1"))
	assert.True(t, isDynamoDBStatement("update t set a = 1"))

	assert.False(t, isDynamoDBStatement("my_table"))
	assert.False(t, isDynamoDBStatement("default.my_table"))
	assert.False(t, isDynamoDBStatement(`{"table": "my_table", "limit": 3}`))
	assert.False(t, isDynamoDBStatement("select * from my_table"))
	assert.False(t, isDynamoDBStatement("select id, code from my_table limit 3"))
	assert.False(t, isDynamoDBStatement(""))
}

// pgReaderSchema is the schema the postgres ADBC driver reports for
// numeric, jsonb and uuid columns.
func pgReaderSchema() *arrow.Schema {
	label := func(ext, typname string) arrow.Metadata {
		return arrow.NewMetadata(
			[]string{"ARROW:extension:name", "ARROW:extension:metadata", "ADBC:postgresql:typname"},
			[]string{ext, `{"type_name": "` + typname + `", "vendor_name": "PostgreSQL"}`, typname},
		)
	}
	return arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "c_dec", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: label("arrow.opaque", "numeric")},
		{Name: "c_json", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: label("arrow.json", "jsonb")},
		{Name: "c_uuid", Type: arrow.BinaryTypes.Binary, Nullable: true, Metadata: label("arrow.opaque", "uuid")},
		{Name: "c_str", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
}

func TestAdbcLaneRead_Labels(t *testing.T) {
	r := newAdbcLaneRead(pgReaderSchema(), nil)

	types := map[string]iop.ColumnType{}
	for _, col := range r.columns {
		types[col.Name] = col.Type
	}
	assert.Equal(t, iop.IntegerType, types["id"])
	assert.Equal(t, iop.DecimalType, types["c_dec"])
	assert.Equal(t, iop.JsonType, types["c_json"])
	assert.Equal(t, iop.UUIDType, types["c_uuid"])
	assert.Equal(t, iop.StringType, types["c_str"])

	// numeric is carried as the decimal the row path builds. Without the
	// catalog columns, the precision is unknown, and stage 2 declines.
	assert.Equal(t, arrow.DECIMAL128, r.schema.Field(1).Type.ID())
	assert.Equal(t, 0, r.columns[1].DbPrecision)
	assert.Equal(t, []int{1}, r.decimals)
	// the other fields keep the driver's type
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.String, r.schema.Field(2).Type))
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.Binary, r.schema.Field(3).Type))
}

func TestAdbcLaneRead_Record(t *testing.T) {
	src := pgReaderSchema()
	srcCols := iop.Columns{{Name: "C_DEC", Type: iop.DecimalType, DbPrecision: 25, DbScale: 8}}
	r := newAdbcLaneRead(src, srcCols)
	mem := memory.NewGoAllocator()

	b := array.NewRecordBuilder(mem, src)
	defer b.Release()
	b.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
	b.Field(0).(*array.Int32Builder).AppendValues([]int32{3, 4}, nil)
	b.Field(1).(*array.StringBuilder).AppendValues([]string{"12.34", "", "12345678901234567.12345678", "-0.00000001"}, []bool{true, false, true, true})
	b.Field(2).(*array.StringBuilder).AppendValues([]string{`{"a": 1}`, "null", "1", "2"}, nil)
	b.Field(3).(*array.BinaryBuilder).AppendValues([][]byte{make([]byte, 16), make([]byte, 16), make([]byte, 16), make([]byte, 16)}, nil)
	b.Field(4).(*array.StringBuilder).AppendValues([]string{"a", "b", "c", "d"}, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()

	out, err := r.Record(rec)
	require.NoError(t, err)
	defer out.Release()

	assert.True(t, out.Schema().Equal(r.schema))
	// the catalog columns give the precision and scale, so no digit is cut
	dec := out.Column(1).(*array.Decimal128)
	assert.Equal(t, &arrow.Decimal128Type{Precision: 25, Scale: 8}, dec.DataType())
	assert.Equal(t, "12.34", dec.ValueStr(0))
	assert.True(t, dec.IsNull(1))
	assert.Equal(t, "12345678901234567.12345678", dec.ValueStr(2))
	assert.Equal(t, decimal128.FromI64(-1), dec.Value(3)) // -0.00000001
	assert.Equal(t, `{"a": 1}`, out.Column(2).(*array.String).Value(0))
}

func TestAdbcLaneRead_NoLabels(t *testing.T) {
	src := arrow.NewSchema([]arrow.Field{{Name: "c_str", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	r := newAdbcLaneRead(src, nil)
	assert.True(t, r.schema.Equal(src))
	assert.Empty(t, r.decimals)
}

// A driver that sling does not know has no metadata templates, so the
// metadata comes from ADBC GetObjects (issue #836). SQLite has no schemas.
func TestArrowDBConnGenericMetadata(t *testing.T) {
	dir := t.TempDir()
	drivers := map[string][]string{
		"duckdb": {"driver=duckdb", "path=" + filepath.Join(dir, "generic.duckdb")},
		"sqlite": {"driver=sqlite", "uri=file:" + filepath.Join(dir, "generic.sqlite")},
	}

	for name, props := range drivers {
		t.Run(name, func(t *testing.T) {
			conn, err := NewConnContext(context.Background(), "adbc://", append(props, "type=adbc")...)
			if err == nil {
				err = conn.Connect()
			}
			if err != nil {
				t.Skipf("ADBC %s driver is not available: %s", name, err)
			}
			defer conn.Close()

			ac := conn.(*ArrowDBConn)
			assert.Equal(t, dbio.TypeDbArrowDBC, ac.driverType)
			assert.False(t, ac.hasMetadata("columns"))
			assert.NotEmpty(t, conn.GetTemplateValue("core.rename_table"))
			cached, _ := dbio.TypeDbArrowDBC.Template()
			assert.Empty(t, cached.Core["rename_table"], "the template cache is not changed")

			_, err = conn.ExecMulti(`create table generic_t (id integer, label text, amt numeric(18,2), code varchar(12));
				insert into generic_t values (1, 'a', 12.34, 'x');
				create view generic_v as select id from generic_t`)
			require.NoError(t, err)

			table := Table{Schema: "main", Name: "generic_t", Dialect: conn.GetType()}
			exists, err := conn.TableExists(table)
			assert.NoError(t, err)
			assert.True(t, exists)
			exists, err = conn.TableExists(Table{Schema: "main", Name: "generic_none"})
			assert.NoError(t, err)
			assert.False(t, exists)

			tables, err := conn.GetTables("main")
			assert.NoError(t, err)
			assert.Equal(t, []any{"generic_t"}, tables.ColValues(1))
			views, err := conn.GetViews("main")
			assert.NoError(t, err)
			assert.Equal(t, []any{"generic_v"}, views.ColValues(1))

			cols, err := conn.GetColumns("main.generic_t")
			require.NoError(t, err)
			assert.Equal(t, []string{"id", "label", "amt", "code"}, cols.Names())
			assert.Equal(t, iop.TextType, cols[1].Type)
			assert.Equal(t, iop.DecimalType, cols[2].Type)
			assert.Equal(t, []int{18, 2}, []int{cols[2].DbPrecision, cols[2].DbScale})

			cols, err = conn.GetColumns("main.generic_t", "code", "id")
			assert.NoError(t, err)
			assert.Equal(t, []string{"code", "id"}, cols.Names())
			_, err = conn.GetColumns("main.generic_none")
			assert.Error(t, err)

			schemata, err := conn.GetSchemata(SchemataLevelColumn, "main", "generic_t")
			require.NoError(t, err)
			if tables := lo.Values(schemata.Tables("generic_t")); assert.Len(t, tables, 1) {
				assert.Len(t, tables[0].Columns, 4)
			}

			// the read keeps the catalog text type (gap 3 of issue #836)
			table.Columns, _ = conn.GetColumns("main.generic_t")
			df, err := conn.BulkExportFlow(table)
			require.NoError(t, err)
			data, err := iop.MergeDataflow(df).Collect(0)
			require.NoError(t, err)
			assert.Equal(t, 1, len(data.Rows))
			assert.Equal(t, iop.TextType, data.Columns[1].Type)

			// DuckDB 2.0 casts at most 2048 rows (a data chunk) from one record
			_, err = conn.Exec("create table generic_big (id integer, ts timestamp)")
			require.NoError(t, err)
			big := iop.NewDataset(iop.NewColumnsFromFields("id", "ts"))
			big.Columns[0].Type, big.Columns[1].Type = iop.IntegerType, iop.DatetimeType
			for i := 0; i < 5000; i++ {
				big.Append([]any{i, time.Unix(int64(i), 0).UTC()})
			}
			df, err = iop.MakeDataFlow(big.Stream())
			require.NoError(t, err)
			count, err := conn.BulkImportFlow("main.generic_big", df)
			require.NoError(t, err)
			assert.EqualValues(t, 5000, count)
			assert.NoError(t, conn.DropTable("main.generic_big"))

			// a missing table is not dropped, an existing one is
			assert.NoError(t, conn.DropTable("main.generic_none"))
			_, err = conn.Exec("drop view generic_v")
			assert.NoError(t, err)
			assert.NoError(t, conn.DropTable("main.generic_t"))
			exists, _ = conn.TableExists(table)
			assert.False(t, exists)
		})
	}
}

// NewAdbcConn: DuckLake opens an in-memory DuckDB (the ATTACH is session SQL),
// and MotherDuck is not supported.
func TestArrowDBConnDuckFamily(t *testing.T) {
	_, err := NewConn("motherduck://my_db", "motherduck_token=x", "use_adbc=true")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "use_adbc is not supported for MotherDuck; remove use_adbc to use the DuckDB CLI")

	dir := t.TempDir()
	conn, err := NewConn("ducklake://", "catalog_conn_string="+filepath.Join(dir, "c.ducklake"), "data_path="+dir, "use_adbc=true", "database=other")
	if err != nil {
		t.Skipf("ADBC duckdb driver is not available: %s", err)
	}
	adbcConn := conn.(*DuckLakeConn).adbc
	assert.Equal(t, ":memory:", adbcConn.GetProp("path"))
	assert.Equal(t, "duckdb", adbcConn.GetProp("driver_name"))
}

func TestArrowDBConn_IngestReaderSlices(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	newRecord := func(rows int) arrow.RecordBatch {
		b := array.NewInt64Builder(memory.NewGoAllocator())
		defer b.Release()
		for i := 0; i < rows; i++ {
			b.Append(int64(i))
		}
		arr := b.NewArray()
		defer arr.Release()
		return array.NewRecord(schema, []arrow.Array{arr}, int64(rows))
	}
	records := []arrow.RecordBatch{newRecord(5000), newRecord(0), newRecord(10)}
	reader, err := array.NewRecordReader(schema, records)
	require.NoError(t, err)
	for _, rec := range records {
		rec.Release()
	}

	conn := &ArrowDBConn{BaseConn: BaseConn{context: g.NewContext(context.Background())}, driverType: dbio.TypeDbPostgres}
	assert.Equal(t, reader, conn.ingestReader(reader), "other drivers get the records as they are")

	conn.driverType = dbio.TypeDbDuckDb
	sliced := conn.ingestReader(reader)
	sliced.Retain()
	sizes := []int64{}
	for sliced.Next() {
		sizes = append(sizes, sliced.RecordBatch().NumRows())
	}
	assert.Equal(t, []int64{2048, 2048, 904, 10}, sizes)
	assert.NoError(t, sliced.Err())
	sliced.Release()
	sliced.Release()
}

func TestArrowDBConn_IngestSchema(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "c_jsonb", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "c_json", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	cols := iop.Columns{
		{Name: "id", Type: iop.IntegerType, DbType: "integer"},
		{Name: "c_jsonb", Type: iop.JsonType, DbType: "jsonb"},
		{Name: "c_json", Type: iop.JsonType, DbType: "json"},
	}

	pg := &ArrowDBConn{driverType: dbio.TypeDbPostgres}
	out := pg.ingestSchema(schema, cols)
	name, _ := out.Field(1).Metadata.GetValue("ARROW:extension:name")
	assert.Equal(t, "arrow.json", name, "a jsonb column needs the jsonb binary format")
	assert.Equal(t, 0, out.Field(2).Metadata.Len(), "a json column takes raw text")
	assert.Equal(t, 0, out.Field(0).Metadata.Len())

	duck := &ArrowDBConn{driverType: dbio.TypeDbDuckDb}
	assert.True(t, duck.ingestSchema(schema, cols) == schema)
}

// fakeArrowLane is a pass-through ArrowLane: it only accepts equal types and
// never rewrites a record. It stands in for the closed engine in open tests.
type fakeArrowLane struct{}

func (fakeArrowLane) CastSupported(from, to arrow.DataType) (bool, string) {
	if arrow.TypeEqual(from, to) {
		return true, ""
	}
	return false, "fake lane only accepts equal types"
}

func (fakeArrowLane) Normalize(rec arrow.RecordBatch, to *arrow.Schema) (arrow.RecordBatch, error) {
	rec.Retain()
	return rec, nil
}

func (fakeArrowLane) Project(rec arrow.RecordBatch, cols iop.Columns) (arrow.RecordBatch, error) {
	return rec, nil
}

func (fakeArrowLane) MaxOf(arr arrow.Array) (int64, bool) {
	return 0, false
}

// ClassifyTransform declines every stage: the fake evaluates no transform.
func (fakeArrowLane) ClassifyTransform(stages []map[string]string, cols iop.Columns) string {
	if len(stages) > 0 {
		return "fake lane does not evaluate transforms"
	}
	return ""
}

// NewTransform is never reached: ClassifyTransform declines every stage.
func (fakeArrowLane) NewTransform(stages []map[string]string, sp *iop.StreamProcessor) (iop.RecordTransform, error) {
	return nil, g.Error("fake lane does not evaluate transforms")
}

// TestArrowLane_StageLoaders covers the staged-parquet loaders' Arrow branch:
// the format/config decision must pick Parquet and skip the DuckDB merge only
// for an Arrow dataflow, and records must round-trip to Parquet.
func TestArrowLane_StageLoaders(t *testing.T) {
	asrt := assert.New(t)
	req := require.New(t)

	ctx := g.NewContext(context.Background())

	columns := iop.Columns{
		{Name: "name", Type: iop.StringType},
		{Name: "num", Type: iop.BigIntType},
		{Name: "ts", Type: iop.TimestampType},
	}
	schema := iop.ColumnsToArrowSchema(columns)

	// Arrow dataflow: two streams, 3 records each, built from the Sling schema.
	dss := []*iop.Datastream{}
	for s := 0; s < 2; s++ {
		rs := iop.NewRecordStream(ctx, fakeArrowLane{}, schema, iop.ArrowLaneBuffer)
		for i := 0; i < 3; i++ {
			rec := newTestRecord(t, schema, s, i)
			req.NoError(rs.Push(rec)) // ownership moves to the stream
		}
		rs.Close(nil)

		ds := iop.NewDatastreamArrow(ctx.Ctx, columns, rs)
		req.NoError(ds.Start()) // samples the first record, marks ready
		dss = append(dss, ds)
	}

	// Assemble the dataflow directly: the two streams are already pushed and
	// the channel closed, so nothing races with a producer while the sink
	// reads. (MakeDataFlow's PushStreamChan goroutine keeps pushing streams
	// while the sink runs; the loaders never hit that because the read is
	// finished before the staged copy starts.)
	arrowDf := iop.NewDataflow()
	arrowDf.Columns = columns
	arrowDf.Streams = dss
	arrowDf.StreamCh = make(chan *iop.Datastream, len(dss))
	for _, ds := range dss {
		arrowDf.StreamCh <- ds
	}
	close(arrowDf.StreamCh)
	req.True(arrowDf.ArrowOnly())

	// Row-path dataflow: a plain datastream is never ArrowOnly.
	rowDf := iop.NewDataflow()
	rowDf.Streams = []*iop.Datastream{iop.NewDatastream(columns)}
	req.False(rowDf.ArrowOnly())

	// Format choice: the lane forces Parquet, the row path keeps CSV (the
	// `format` prop wins when it is parquet).
	asrt.Equal(dbio.FileTypeParquet, stageFileFormat(arrowDf, dbio.FileTypeNone))
	asrt.Equal(dbio.FileTypeParquet, stageFileFormat(arrowDf, dbio.FileTypeCsv))
	asrt.Equal(dbio.FileTypeCsv, stageFileFormat(rowDf, dbio.FileTypeNone))
	asrt.Equal(dbio.FileTypeCsv, stageFileFormat(rowDf, dbio.FileTypeCsv))
	asrt.Equal(dbio.FileTypeParquet, stageFileFormat(rowDf, dbio.FileTypeParquet))

	// DuckDB compute: never merged on the lane, unchanged on the row path
	// (UseDuckDbCompute defaults to true).
	asrt.False(stageDuckDbCompute(arrowDf))
	asrt.True(stageDuckDbCompute(rowDf))

	// Round-trip the dataflow to Parquet through filesys.WriteDataflowReady,
	// the same call the staged loaders make with a parquet config.
	paths := writeDataflowParquet(t, arrowDf)
	req.Len(paths, 2) // one part per stream
	for s, parquetPath := range paths {
		names, nums, tss := readParquetColumns(t, parquetPath)
		wantNames, wantNums, wantTss := testRecordValues(s)
		asrt.Equal(wantNames, names)
		asrt.Equal(wantNums, nums)
		req.Len(tss, len(wantTss))
		for i := range wantTss {
			asrt.Equal(wantTss[i].UnixMicro(), tss[i].UnixMicro(), "timestamp %d of stream %d", i, s)
		}

		// the datastream counted the rows the sink took
		asrt.Equal(uint64(3), dss[s].Count)
	}

	// The Redshift parquet COPY runs from the new template; the CSV template
	// must keep rendering as before.
	t.Run("redshift s3 templates", func(t *testing.T) {
		asrt := assert.New(t)
		req := require.New(t)

		tmpl, err := dbio.TypeDbRedshift.Template()
		req.NoError(err)

		args := []string{
			"tgt_table", `"public"."t"`,
			"tgt_columns", `"name", "num", "ts"`,
			"s3_path", "s3://bucket/path/",
			"credential_expr", "CREDENTIALS=(AWS_KEY_ID='a' AWS_SECRET_KEY='b')",
		}

		parquetSQL := g.R(tmpl.Core["copy_from_s3_parquet"], args...)
		asrt.Contains(parquetSQL, `COPY "public"."t"`)
		asrt.Contains(parquetSQL, "FORMAT AS PARQUET")
		asrt.NotContains(strings.ToLower(parquetSQL), "delimiter")

		csvSQL := g.R(tmpl.Core["copy_from_s3"], args...)
		asrt.Contains(csvSQL, `COPY "public"."t" ("name", "num", "ts")`)
		asrt.Contains(csvSQL, "delimiter ','")

		// Snowflake and Databricks render their parquet COPY with the props
		// the Arrow branch passes.
		sfTmpl, err := dbio.TypeDbSnowflake.Template()
		req.NoError(err)
		sfSQL := g.R(sfTmpl.Core["copy_from_stage_parquet"], "table", `"db"."s"."t"`, "stage_path", "@stage/p/a.parquet")
		asrt.Contains(sfSQL, "TYPE = PARQUET")
		asrt.Contains(sfSQL, "@stage/p/a.parquet")

		dbxTmpl, err := dbio.TypeDbDatabricks.Template()
		req.NoError(err)
		dbxSQL := g.R(dbxTmpl.Core["copy_from_volume_parquet"], "table", `"cat"."s"."t"`, "volume_path", "/Volumes/c/s/v/p")
		asrt.Contains(dbxSQL, "PARQUET")
		asrt.Contains(dbxSQL, "/Volumes/c/s/v/p")
	})
}

// newTestRecord builds one record of the fixed test schema. The schema is the
// one ColumnsToArrowSchema produced, so the types are String, Int64 and
// Timestamp(us).
func newTestRecord(t *testing.T, schema *arrow.Schema, stream, row int) arrow.RecordBatch {
	names, nums, tss := testRecordValues(stream)

	b := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer b.Release()

	sb, ok := b.Field(0).(*array.StringBuilder)
	require.True(t, ok, "expected a string builder, got %T", b.Field(0))
	ib, ok := b.Field(1).(*array.Int64Builder)
	require.True(t, ok, "expected an int64 builder, got %T", b.Field(1))
	tb, ok := b.Field(2).(*array.TimestampBuilder)
	require.True(t, ok, "expected a timestamp builder, got %T", b.Field(2))

	sb.Append(names[row])
	ib.Append(nums[row])
	tb.Append(arrow.Timestamp(tss[row].UnixMicro()))

	return b.NewRecordBatch()
}

// testRecordValues returns the three rows of one test stream.
func testRecordValues(stream int) (names []string, nums []int64, tss []time.Time) {
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := 0; i < 3; i++ {
		names = append(names, fmt.Sprintf("s%d-row%d", stream, i))
		nums = append(nums, int64(stream*100+i))
		tss = append(tss, base.Add(time.Duration(stream*3+i)*time.Hour))
	}
	return
}

// writeDataflowParquet writes an Arrow dataflow to a local temp dir through
// filesys.WriteDataflowReady, the same call the staged loaders make with a
// parquet config, and returns the written part files (one per stream).
func writeDataflowParquet(t *testing.T, df *iop.Dataflow) []string {
	req := require.New(t)

	fs, err := filesys.NewFileSysClient(dbio.TypeFileLocal)
	req.NoError(err)

	sc := iop.LoaderStreamConfig(true)
	sc.Format = dbio.FileTypeParquet
	sc.Compression = iop.ZStandardCompressorType
	sc.FileMaxRows = 500000 // folder mode, one part per stream, like the loaders

	fileReadyChn := make(chan filesys.FileReady, 100)
	paths := []string{}
	done := make(chan struct{})
	go func() {
		for file := range fileReadyChn {
			paths = append(paths, file.Node.Path())
		}
		close(done)
	}()

	_, err = fs.WriteDataflowReady(df, t.TempDir(), fileReadyChn, sc)
	req.NoError(err)
	<-done
	sort.Strings(paths)
	return paths
}

// readParquetColumns reads a parquet file back and returns its columns as
// plain Go values (strings are cloned: the table is released before use).
func readParquetColumns(t *testing.T, parquetPath string) (names []string, nums []int64, tss []time.Time) {
	require := require.New(t)

	f, err := os.Open(parquetPath)
	require.NoError(err)
	defer f.Close()

	pqFile, err := file.NewParquetReader(f)
	require.NoError(err)
	fr, err := pqarrow.NewFileReader(pqFile, pqarrow.ArrowReadProperties{}, memory.NewGoAllocator())
	require.NoError(err)

	tbl, err := fr.ReadTable(context.Background())
	require.NoError(err)
	defer tbl.Release()

	require.Equal(int64(3), tbl.NumRows())
	require.Equal(int64(3), tbl.NumCols())

	for _, val := range tableColumnValues(tbl, 0) {
		names = append(names, strings.Clone(val.(string)))
	}
	for _, val := range tableColumnValues(tbl, 1) {
		nums = append(nums, val.(int64))
	}
	for _, val := range tableColumnValues(tbl, 2) {
		tss = append(tss, val.(time.Time))
	}
	return
}

// tableColumnValues extracts every value of one column across its chunks.
func tableColumnValues(tbl arrow.Table, colIdx int) []any {
	col := tbl.Column(colIdx)
	out := []any{}
	for _, chunk := range col.Data().Chunks() {
		for i := 0; i < chunk.Len(); i++ {
			out = append(out, iop.GetValueFromArrowArray(chunk, i))
		}
	}
	return out
}

func TestArrowDBConn_MySQLAndClickhouseURI(t *testing.T) {
	noProps := func(string) string { return "" }

	// special characters must survive the round trip through the driver
	uri := buildMySQLAdbcURI(ConnInfo{Host: "db", Port: 3306, Database: "app", User: "u", Password: "p@ss w:rd/#?"}, noProps)
	parsed, err := url.Parse(uri)
	if assert.NoError(t, err) {
		assert.Equal(t, "mysql", parsed.Scheme)
		assert.Equal(t, "db:3306", parsed.Host)
		assert.Equal(t, "/app", parsed.Path)
		pass, _ := parsed.User.Password()
		assert.Equal(t, "p@ss w:rd/#?", pass)
	}

	// http_url: credentials move to options, the path becomes the database
	props := map[string]string{"http_url": "http://admin:s3cret!@ch:8123/analytics"}
	uri, user, pass := buildClickhouseAdbcURI(ConnInfo{}, func(k string) string { return props[k] })
	assert.Equal(t, "http://ch:8123?database=analytics", uri)
	assert.Equal(t, "admin", user)
	assert.Equal(t, "s3cret!", pass)

	// native settings: the HTTP port replaces the native port
	info := ConnInfo{Host: "ch", Port: 9000, Database: "default", User: "u", Password: "p"}
	uri, user, pass = buildClickhouseAdbcURI(info, noProps)
	assert.Equal(t, "http://ch:8123?database=default", uri)
	assert.Equal(t, "u", user)
	assert.Equal(t, "p", pass)

	props = map[string]string{"secure": "true"}
	uri, _, _ = buildClickhouseAdbcURI(info, func(k string) string { return props[k] })
	assert.Equal(t, "https://ch:8443?database=default", uri)

	props = map[string]string{"http_port": "18123"}
	uri, _, _ = buildClickhouseAdbcURI(info, func(k string) string { return props[k] })
	assert.Equal(t, "http://ch:18123?database=default", uri)

	// MySQL puts the schema in the catalog, ClickHouse has no catalog
	table := Table{Schema: "sales", Name: "orders"}
	mysql := &ArrowDBConn{driverType: dbio.TypeDbMySQL}
	assert.Equal(t, adbc.IngestStreamOptions{Catalog: "sales"}, mysql.ingestOptions(table))
	ch := &ArrowDBConn{driverType: dbio.TypeDbClickhouse}
	assert.Equal(t, adbc.IngestStreamOptions{DBSchema: "sales"}, ch.ingestOptions(table))

	// the DuckDB staging table is a temp table, in the "temp" catalog
	duck := &ArrowDBConn{driverType: dbio.TypeDbDuckDb}
	tmpTable := Table{Schema: "main", Name: "orders_sling_duckdb_tmp"}
	assert.Equal(t, adbc.IngestStreamOptions{Temporary: true}, duck.ingestOptions(tmpTable))

	// DuckDB gets microsecond timestamps; other targets keep the source unit
	tsCols := iop.Columns{{Name: "ts", Type: iop.DatetimeType, Metadata: map[string]string{"timeUnit": "s"}}}
	assert.Equal(t, arrow.Microsecond, duck.normalizeSchema(tsCols).Field(0).Type.(*arrow.TimestampType).Unit)
	pgConn := &ArrowDBConn{driverType: dbio.TypeDbPostgres}
	assert.Equal(t, arrow.Second, pgConn.normalizeSchema(tsCols).Field(0).Type.(*arrow.TimestampType).Unit)

	// the native driver must not get the ADBC http_port as a setting
	nativeCh, err := NewConn("clickhouse://u:p@ch:9000/db?http_port=18123&secure=false")
	require.NoError(t, err)
	assert.NotContains(t, nativeCh.ConnString(), "http_port")
	assert.Contains(t, nativeCh.ConnString(), "secure=false")

	assert.Equal(t, dbio.TypeDbClickhouse, GetArrowDBCDriverType("clickhouse"))
}

// fakeD1 serves a table of `total` rows, and fails like D1 does
// when one response holds more than `maxRows` rows.
type fakeD1 struct {
	total   int
	maxRows int
	mux     sync.Mutex
	queries []string
}

var fakeD1PageRe = regexp.MustCompile(`limit (\d+) offset (\d+)$`)

func (f *fakeD1) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		fmt.Fprint(w, `{"result":[{"uuid":"uuid1","name":"db1"}],"success":true}`)
		return
	}

	var payload struct {
		SQL string `json:"sql"`
	}
	body, _ := io.ReadAll(r.Body)
	json.Unmarshal(body, &payload)

	f.mux.Lock()
	f.queries = append(f.queries, payload.SQL)
	f.mux.Unlock()

	start, end := 0, f.total
	if m := fakeD1PageRe.FindStringSubmatch(payload.SQL); m != nil {
		limit, _ := strconv.Atoi(m[1])
		start, _ = strconv.Atoi(m[2])
		end = min(start+limit, f.total)
	}

	if end-start > f.maxRows {
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, `{"result":null,"success":false,"errors":[{"code":7429,"message":"D1 DB's isolate exceeded its memory limit and was reset."}]}`)
		return
	}

	rows := [][]any{}
	for i := start; i < end; i++ {
		rows = append(rows, []any{i, fmt.Sprintf("name_%d", i)})
	}
	resp := map[string]any{
		"result": []any{map[string]any{
			"results": map[string]any{"columns": []string{"id", "name"}, "rows": rows},
			"success": true,
		}},
		"errors":  []any{},
		"success": true,
	}
	json.NewEncoder(w).Encode(resp)
}

func TestD1StreamRowsPaged(t *testing.T) {
	cases := []struct {
		name      string
		query     string
		pageSize  string
		total     int
		maxRows   int
		wantPaged bool
	}{
		{name: "several pages", query: "select * from t order by id;", pageSize: "40", total: 130, maxRows: 1000, wantPaged: true},
		{name: "exact multiple of page size", query: "select * from t", pageSize: "50", total: 100, maxRows: 1000, wantPaged: true},
		{name: "halves page size when too large", query: "with x as (select 1) select * from t", pageSize: "1000", total: 700, maxRows: 300, wantPaged: true},
		{name: "not a select, no pages", query: "pragma table_info(t)", total: 20, maxRows: 1000},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeD1{total: tc.total, maxRows: tc.maxRows}
			srv := httptest.NewServer(fake)
			defer srv.Close()

			props := []string{"account_id=acct1", "database=db1", "api_token=token"}
			if tc.pageSize != "" {
				props = append(props, "page_size="+tc.pageSize)
			}
			c, err := NewConn("d1://user:token@acct1/db1", props...)
			require.NoError(t, err)
			conn := c.(*D1Conn)
			conn.apiURL = srv.URL

			ds, err := conn.StreamRows(tc.query)
			require.NoError(t, err)
			data, err := ds.Collect(0)
			require.NoError(t, err)

			require.Len(t, data.Rows, tc.total)
			for i, row := range data.Rows {
				assert.EqualValues(t, i, row[0], "row order")
			}
			assert.Equal(t, []string{"id", "name"}, data.Columns.Names())

			for _, q := range fake.queries {
				assert.Equal(t, tc.wantPaged, strings.HasPrefix(q, "select * from (\n"), q)
			}
		})
	}
}

func TestCastColumnsForSelectIntegerToString(t *testing.T) {
	conn, err := NewConn("redshift://user:pass@localhost:5439/db")
	g.AssertNoError(t, err)

	srcColumns := iop.Columns{{Name: "flag", Type: iop.IntegerType, DbType: "bigint"}}
	tgtColumns := iop.Columns{{Name: "flag", Type: iop.StringType, DbType: "varchar"}}

	srcFields := conn.CastColumnsForSelect(srcColumns, tgtColumns)
	assert.Len(t, srcFields, 1)
	assert.NotContains(t, srcFields[0], "'true'")
	assert.NotContains(t, srcFields[0], "'false'")
	assert.Equal(t, `cast("flag" as varchar(100)) as "flag"`, srcFields[0])
}

func TestHanaGetURL(t *testing.T) {
	cases := []struct {
		name   string
		url    string
		props  []string
		expect map[string]string
	}{
		{
			name:   "basic",
			url:    "hana://user:pass@host:39041",
			props:  []string{"database=HXE", "schema=SLING"},
			expect: map[string]string{"databaseName": "HXE", "defaultSchema": "SLING"},
		},
		{
			name:   "hdb alias and unknown keys removed",
			url:    "hdb://user:pass@host:39041?sslmode=disable",
			expect: map[string]string{"sslmode": ""},
		},
		{
			name:   "encrypt sets server name",
			url:    "hana://user:pass@abc.hanacloud.ondemand.com:443",
			props:  []string{"encrypt=true"},
			expect: map[string]string{"TLSServerName": "abc.hanacloud.ondemand.com"},
		},
		{
			name:   "tls props",
			url:    "hana://user:pass@host:443",
			props:  []string{"encrypt=true", "tls_server_name=other", "tls_skip_verify=true", "tls_root_ca_file=/ca.pem"},
			expect: map[string]string{"TLSServerName": "other", "TLSInsecureSkipVerify": "true", "TLSRootCAFile": "/ca.pem"},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, err := NewConnContext(context.Background(), c.url, c.props...)
			require.NoError(t, err)
			hana, ok := conn.(*HanaConn)
			require.True(t, ok, "expected *HanaConn, got %T", conn)

			u, err := url.Parse(hana.GetURL())
			require.NoError(t, err)
			assert.Equal(t, "hdb", u.Scheme)
			assert.Empty(t, u.Path)
			for key, val := range c.expect {
				assert.Equal(t, val, u.Query().Get(key), key)
			}
		})
	}
}

func TestHanaGetURLTunnel(t *testing.T) {
	conn, err := NewConnContext(context.Background(), "hana://user:pass@abc.hanacloud.ondemand.com:443", "encrypt=true")
	require.NoError(t, err)

	u, err := url.Parse(conn.(*HanaConn).GetURL("hana://user:pass@127.0.0.1:50001"))
	require.NoError(t, err)
	assert.Equal(t, "127.0.0.1:50001", u.Host)
	assert.Equal(t, "abc.hanacloud.ondemand.com", u.Query().Get("TLSServerName"))
}

func TestHanaGetURLSpecialPassword(t *testing.T) {
	conn, err := NewConnContext(context.Background(), "hana://host:39041", "user=SLING", "password=p@ss:w/rd?#")
	require.NoError(t, err)

	u, err := url.Parse(conn.(*HanaConn).GetURL())
	require.NoError(t, err)
	pass, _ := u.User.Password()
	assert.Equal(t, "SLING", u.User.Username())
	assert.Equal(t, "p@ss:w/rd?#", pass)
}

func TestHanaInsertRow(t *testing.T) {
	ts := time.Date(2024, 1, 2, 3, 4, 5, 6, time.UTC)
	cols := iop.Columns{
		{Name: "s", DbType: "NVARCHAR"},
		{Name: "t", DbType: "nvarchar"},
		{Name: "j", DbType: "NCLOB"},
		{Name: "b", DbType: "BOOLEAN"},
		{Name: "bin", DbType: "VARBINARY"},
		{Name: "i", DbType: "INTEGER"},
		{Name: "n", DbType: "NVARCHAR"},
	}
	row := processHanaInsertRow(cols, []any{123, ts, map[string]any{"a": 1}, "true", "ab", 5, nil})

	assert.Equal(t, "123", row[0])
	assert.Equal(t, ts.Format(time.RFC3339Nano), row[1])
	assert.Equal(t, `{"a":1}`, row[2])
	assert.Equal(t, true, row[3])
	assert.Equal(t, []byte("ab"), row[4])
	assert.Equal(t, 5, row[5])
	assert.Nil(t, row[6])
}

func TestHanaTemplate(t *testing.T) {
	tmpl, err := dbio.TypeDbHana.Template()
	require.NoError(t, err)

	assert.Equal(t, "nvarchar()", tmpl.GeneralTypeMap["string"])
	assert.Equal(t, "nclob", tmpl.GeneralTypeMap["text"])
	assert.Equal(t, "timestamp", tmpl.GeneralTypeMap["timestampz"])
	assert.Equal(t, "decimal", tmpl.NativeTypeMap["decimal"])
	assert.Equal(t, "datetime", tmpl.NativeTypeMap["seconddate"])
	assert.Equal(t, "bool", tmpl.NativeTypeMap["boolean"])

	// drop statements are anonymous blocks: they must stay one statement
	for _, key := range []string{"drop_table", "drop_view", "drop_index"} {
		stmts := ParseSQLMultiStatements(tmpl.Core[key], dbio.TypeDbHana)
		assert.Len(t, stmts, 1, key)
	}
}

func TestProcessOracleInsertRow(t *testing.T) {
	cols := iop.Columns{
		{Name: "v", DbType: "VARCHAR2"},
		{Name: "nv", DbType: "NVARCHAR2"},
		{Name: "nc", DbType: "NCHAR"},
		{Name: "ncl", DbType: "nclob"},
		{Name: "nnull", DbType: "NVARCHAR2"},
		{Name: "nnum", DbType: "NVARCHAR2"},
	}
	row := processOracleInsertRow(cols, []any{"ł", "ł", "ł", "ł", nil, 5, "extra"})

	assert.Equal(t, "ł", row[0])
	assert.Equal(t, go_ora.NVarChar("ł"), row[1])
	assert.Equal(t, go_ora.NVarChar("ł"), row[2])
	assert.Equal(t, go_ora.NVarChar("ł"), row[3])
	assert.Nil(t, row[4])
	assert.Equal(t, 5, row[5])
	assert.Equal(t, "extra", row[6])
}

func TestOracleNationalTypes(t *testing.T) {
	conn, err := NewConn("oracle://u:p@localhost:1521/FREEPDB1")
	require.NoError(t, err)

	nativeType := func(col iop.Column) string {
		nt, err := conn.GetNativeType(col)
		require.NoError(t, err)
		return nt
	}

	str := iop.Column{Name: "s", Type: iop.StringType, DbPrecision: 40, Sourced: true}
	assert.Equal(t, "varchar(40)", nativeType(str))

	// go-ora reports VARCHAR2 result columns as NCHAR: no national type
	str.DbType = "NCHAR"
	assert.Equal(t, "varchar(40)", nativeType(str))

	str.DbType = "NVARCHAR2"
	assert.Equal(t, "nvarchar2(40)", nativeType(str))

	str.DbPrecision = 3000
	assert.Equal(t, "nclob", nativeType(str))

	text := iop.Column{Name: "t", Type: iop.TextType, DbType: "NCLOB"}
	assert.Equal(t, "nclob", nativeType(text))

	// a CLOB temp column goes into an NCLOB target without a varchar2 cast
	src := iop.Column{Name: "c", Type: iop.TextType, DbType: "CLOB"}
	assert.Equal(t, `"c"`, conn.CastColumnForSelect(src, iop.Column{Name: "c", Type: iop.TextType, DbType: "NCLOB"}))
	assert.Equal(t, `cast("c" as varchar2(100))`, conn.CastColumnForSelect(src, iop.Column{Name: "c", Type: iop.StringType, DbType: "VARCHAR2", DbPrecision: 100}))
}

func TestNormalizeMsUUID(t *testing.T) {
	cases := map[string]string{
		"6f9619ff8b86d011b42d00c04fc964ff":     "6f9619ff-8b86-d011-b42d-00c04fc964ff",
		"6F9619FF8B86D011B42D00C04FC964FF":     "6f9619ff-8b86-d011-b42d-00c04fc964ff",
		"6F9619FF-8B86-D011-B42D-00C04FC964FF": "6F9619FF-8B86-D011-B42D-00C04FC964FF",
		"zz9619ff8b86d011b42d00c04fc964ff":     "zz9619ff8b86d011b42d00c04fc964ff",
		"":                                     "",
	}
	for in, want := range cases {
		assert.Equal(t, want, normalizeMsUUID(in), in)
	}
}

func TestWriteCsvWithoutQuotesTimestampz(t *testing.T) {
	cols := iop.Columns{
		{Name: "id", Type: iop.IntegerType},
		{Name: "dto", Type: iop.TimestampzType},
		{Name: "dt2", Type: iop.DatetimeType},
	}
	local := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	rows := [][]any{
		{1, time.Date(2026, 1, 1, 10, 0, 0, 0, time.FixedZone("", 5*3600)), local},
		{2, time.Date(2026, 1, 1, 10, 0, 0, 123456700, time.FixedZone("", -(3*3600+30*60))), local},
		{3, local, local},
		{4, nil, local},
		{5, "2026-01-01 10:00:00+05:00", local},
	}

	ds := iop.NewDatastream(cols)
	batch := ds.NewBatch(cols)
	for _, row := range rows {
		batch.Push(row)
	}
	batch.Close()

	path := filepath.Join(t.TempDir(), "out.csv")
	cnt, err := writeCsvWithoutQuotes(path, batch, 0)
	require.NoError(t, err)
	assert.EqualValues(t, len(rows), cnt)

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	units := make([]uint16, len(raw)/2)
	for i := range units {
		units[i] = uint16(raw[2*i]) | uint16(raw[2*i+1])<<8
	}
	lines := strings.Split(strings.TrimSpace(string(utf16.Decode(units))), "\n")
	require.Len(t, lines, len(rows)+1) // first line is the header

	assert.Equal(t, []string{
		"1,2026-01-01 10:00:00.0000000 +05:00,2026-01-01 10:00:00.0000000",
		"2,2026-01-01 10:00:00.1234567 -03:30,2026-01-01 10:00:00.0000000",
		"3,2026-01-01 10:00:00.0000000 +00:00,2026-01-01 10:00:00.0000000",
		"4,,2026-01-01 10:00:00.0000000",
		"5,2026-01-01 10:00:00.0000000 +05:00,2026-01-01 10:00:00.0000000",
	}, lines[1:])
}

func TestSummarizeBcpOutput(t *testing.T) {
	out := "Starting copy...\n" +
		strings.Repeat("SQLState = 22018, NativeError = 0\nError = Invalid character value for cast specification\n", 1000) +
		"1000 rows sent to SQL Server. Total sent: 1000\n" +
		"#@ Row 1, Column 3: bad @#\n1,secret,a\n" +
		strings.Repeat("y", 2000) + "\n" +
		"BCP copy in failed\n"

	got := summarizeBcpOutput(out)
	assert.Equal(t, []string{
		"SQLState = 22018, NativeError = 0",
		"Error = Invalid character value for cast specification",
		"#@ Row 1, Column 3: bad @#",
		strings.Repeat("y", 500) + "...",
		"BCP copy in failed",
	}, strings.Split(got, "\n"))

	var many []string
	for i := 0; i < 25; i++ {
		many = append(many, strings.Repeat("e", i+1))
	}
	lines := strings.Split(summarizeBcpOutput(strings.Join(many, "\n")), "\n")
	assert.Len(t, lines, 21)
	assert.Equal(t, "... (5 more lines)", lines[20])
}

// A target numeric with no precision takes the type of its values, so no
// fraction digit is cut (SLING-166).
// emptyBatchStmt is an adbc.Statement whose only used method is Close.
type emptyBatchStmt struct{ adbc.Statement }

func (emptyBatchStmt) Close() error { return nil }

// A zero-row record batch is valid Arrow (issue #836: the Redis driver sends one).
func TestArrowDBConnMakeRecordNextFuncEmptyBatches(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	record := func(vals ...string) arrow.Record {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer b.Release()
		b.Field(0).(*array.StringBuilder).AppendValues(vals, nil)
		return b.NewRecord()
	}

	read := func(records ...arrow.Record) []string {
		reader, err := array.NewRecordReader(schema, records)
		require.NoError(t, err)
		queryContext := g.NewContext(context.Background())
		conn := &ArrowDBConn{}
		ds := iop.NewDatastreamIt(queryContext.Ctx, iop.ArrowSchemaToColumns(schema), conn.makeRecordNextFunc(queryContext, reader, emptyBatchStmt{}, 0))
		require.NoError(t, ds.Start())
		data, err := ds.Collect(0)
		require.NoError(t, err)
		labels := []string{}
		for _, row := range data.Rows {
			labels = append(labels, cast.ToString(row[0]))
		}
		return labels
	}

	assert.Equal(t, []string{}, read(record()))
	assert.Equal(t, []string{"a", "b", "c"}, read(record(), record("a", "b"), record(), record(), record("c"), record()))
}

func TestArrowDBConnBatchToRecordReader_OpenDecimal(t *testing.T) {
	cols := iop.Columns{{Name: "id", Type: iop.IntegerType}, {Name: "d", Type: iop.DecimalType}}
	tgtCols := iop.Columns{{Name: "id", Type: iop.IntegerType}, {Name: "d", Type: iop.DecimalType, DbType: "numeric"}}

	read := func(vals ...any) (arrow.Record, error) {
		ds := iop.NewDatastream(cols)
		batch := ds.NewBatch(cols)
		for i, v := range vals {
			batch.Push([]any{i + 1, v})
		}
		batch.Close()

		conn := &ArrowDBConn{driverType: dbio.TypeDbPostgres}
		reader, _, err := conn.batchToRecordReader(batch, tgtCols)
		if err != nil {
			return nil, err
		}
		require.True(t, reader.Next())
		rec := reader.RecordBatch()
		rec.Retain()
		reader.Release()
		return rec, nil
	}

	rec, err := read("1.12345678901234567890", "-2.25", nil)
	require.NoError(t, err)
	defer rec.Release()
	dec := rec.Column(1).(*array.Decimal128)
	assert.Equal(t, &arrow.Decimal128Type{Precision: 38, Scale: 20}, dec.DataType())
	assert.Equal(t, "1.1234567890123456789", dec.ValueStr(0)) // ValueStr drops trailing zeros
	assert.Equal(t, "-2.25", dec.ValueStr(1))
	assert.True(t, dec.IsNull(2))

	// 23 integer digits and 20 fraction digits need decimal256
	rec2, err := read("1.12345678901234567890", "12345678901234567890123.5")
	require.NoError(t, err)
	defer rec2.Release()
	assert.Equal(t, &arrow.Decimal256Type{Precision: 76, Scale: 20}, rec2.Column(1).DataType())
	assert.Equal(t, "12345678901234567890123.5", rec2.Column(1).ValueStr(1))

	_, err = read(strings.Repeat("9", 70) + "." + strings.Repeat("1", 10))
	assert.ErrorContains(t, err, "column d does not fit a decimal type")
}

func TestSnowflakeStage(t *testing.T) {
	t.Run("parseStageURL", func(t *testing.T) {
		assert.Equal(t, "s3://bucket/path/", parseStageURL(`["s3://bucket/path/"]`))
		assert.Equal(t, "gcs://bucket/", parseStageURL(`gcs://bucket/`))
		assert.Equal(t, "", parseStageURL(``))
		assert.Equal(t, "", parseStageURL(`[]`))
	})

	t.Run("internal", func(t *testing.T) {
		assert.False(t, SnowflakeStage{Name: "DB.SCH.STG"}.IsExternal())
	})

	connProps := []string{
		"url=snowflake://user@acct/db", "account=acct", "region=us-east-2.aws", "aws_bucket=other",
		"aws_access_key_id=AK", "key_file=/key.json", "sas_svc_url=https://sas",
	}

	cases := []struct {
		url      string
		fileURL  string
		expected map[string]string
		absent   []string
	}{
		{
			url:      "s3://bucket-a/stage/dir",
			fileURL:  "s3://bucket-a/stage/dir/sling_temp/123",
			expected: map[string]string{"bucket": "bucket-a", "aws_access_key_id": "AK"},
			absent:   []string{"url", "account", "region", "aws_bucket"},
		},
		{
			url:      "gcs://bucket-b/stage/",
			fileURL:  "gs://bucket-b/stage/sling_temp/123",
			expected: map[string]string{"bucket": "bucket-b", "key_file": "/key.json"},
			absent:   []string{"url", "region"},
		},
		{
			url:      "azure://myacct.blob.core.windows.net/mycontainer/stage/",
			fileURL:  "https://myacct.blob.core.windows.net/mycontainer/stage/sling_temp/123",
			expected: map[string]string{"account": "myacct", "container": "mycontainer", "sas_svc_url": "https://sas"},
			absent:   []string{"url", "region"},
		},
	}

	for _, c := range cases {
		t.Run(c.url, func(t *testing.T) {
			stage := SnowflakeStage{Name: "DB.SCH.STG", URL: c.url}
			assert.True(t, stage.IsExternal())

			fileURL, err := stage.FileURL("sling_temp/123")
			assert.NoError(t, err)
			assert.Equal(t, c.fileURL, fileURL)

			props, err := stage.FileSysProps(connProps)
			assert.NoError(t, err)
			m := g.KVArrToMap(props...)
			for k, v := range c.expected {
				assert.Equal(t, v, m[k], k)
			}
			for _, k := range c.absent {
				assert.NotContains(t, m, k)
			}
		})
	}

	t.Run("unsupported", func(t *testing.T) {
		_, err := SnowflakeStage{Name: "STG", URL: "ftp://host/x"}.FileURL("a")
		assert.Error(t, err)
	})
}

// `~` does a full match before DuckDB 2.0 and a partial match after it.
// regexp_matches gives the same count in both versions.
func TestDuckDbConnAnalysisChars(t *testing.T) {
	for _, version := range []string{"1.5.5", "2.0.0"} {
		t.Run(version, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "chars.duckdb")
			conn, err := NewConn("duckdb://"+dbPath, "duckdb_version="+version)
			require.NoError(t, err)
			require.NoError(t, conn.Connect())
			defer conn.Close()

			_, err = conn.Exec("create table main.t as select 'a' || chr(10) || 'b' as v union all select 'c'")
			require.NoError(t, err)

			data, err := conn.RunAnalysis("chars", map[string]any{"schema": "main", "table": "t", "field": "v"})
			require.NoError(t, err)
			require.Len(t, data.Rows, 1)
			assert.Equal(t, int64(1), cast.ToInt64(data.Records()[0]["cnt_nline"]))
		})
	}
}

// DuckDB 2.0 gives a NULL-type column for CTAS of SELECT NULL.
func TestDuckDbConnNullAndVariantTypes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "types.duckdb")
	conn, err := NewConn("duckdb://"+dbPath, "duckdb_version=2.0.0")
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	_, err = conn.Exec(`create table main.t as select NULL as n, '{"a": 1}'::JSON::VARIANT as v`)
	require.NoError(t, err)

	cols, err := conn.GetColumns("main.t")
	require.NoError(t, err)
	require.Len(t, cols, 2)
	assert.Equal(t, iop.StringType, cols[0].Type)
	assert.Equal(t, iop.JsonType, cols[1].Type)
}

func TestDuckLakeConnAttachErrorRedacted(t *testing.T) {
	connStr := "host=127.0.0.1 port=1 user=sling password=secretpw_313 dbname=lake"
	conn, err := NewConn("ducklake://",
		"catalog_type=postgres",
		"catalog_conn_string="+connStr,
		"data_path="+t.TempDir(),
	)
	require.NoError(t, err)
	defer conn.Close()

	err = conn.Connect()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "secretpw_313")
}

func TestDuckDbConnQuackVersionGate(t *testing.T) {
	conn, err := NewConn("duckdb://quack:localhost:9", "instance=quack:localhost:9", "duckdb_version=1.5.5")
	require.NoError(t, err)
	defer conn.Close()

	err = conn.Connect()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "quack connections need DuckDB 2.0 or later (duckdb_version is 1.5.5)")
}

// The 'extensions' property loads core and community extensions (#866).
func TestDuckDbConnExtensions(t *testing.T) {
	t.Run("invalid name", func(t *testing.T) {
		_, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "x.duckdb"), `extensions=["spatial; select 1"]`)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `invalid duckdb extension name in the 'extensions' property: "spatial; select 1"`)

		_, err = NewConn("ducklake://", "catalog_conn_string="+filepath.Join(t.TempDir(), "c.ducklake"), "extensions=h3 from core")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `"h3 from core"`)
	})

	t.Run("loads in each session", func(t *testing.T) {
		conn, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "ext.duckdb"), "extensions=spatial, h3 from community")
		require.NoError(t, err)
		defer conn.Close()
		require.NoError(t, conn.Connect())

		sql := "select ST_AsText(ST_Point(1, 2)) as p, h3_latlng_to_cell(37.77, -122.41, 9)::varchar as c"
		check := func(data iop.Dataset, err error) {
			require.NoError(t, err)
			require.Len(t, data.Rows, 1)
			assert.Equal(t, "POINT (1 2)", cast.ToString(data.Rows[0][0]))
			assert.Equal(t, "617700169970876415", cast.ToString(data.Rows[0][1]))
		}
		check(conn.Query(sql))

		// a new sidecar session loads the extensions again
		duck := conn.(*DuckDbConn).DuckDb()
		require.NoError(t, duck.Close())
		check(duck.Query(sql))
	})

	t.Run("load error names the property", func(t *testing.T) {
		conn, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "bad.duckdb"), "extensions=no_such_ext_866")
		require.NoError(t, err)
		defer conn.Close()
		t.Setenv("DUCKDB_USE_INSTALLED_EXTENSIONS", "true") // no download
		err = conn.Connect()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "could not load duckdb extension 'no_such_ext_866' from the 'extensions' property")
		assert.Contains(t, err.Error(), "no_such_ext_866")
	})
}

// use_adbc runs the session of the DuckDB instance (settings, extensions,
// session SQL) on the ADBC connection, as the CLI sidecar does.
func TestDuckDbConnADBCSession(t *testing.T) {
	t.Setenv("TZ", "America/Sao_Paulo")
	conn, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "adbc.duckdb"), "use_adbc=true", "memory_limit=1GB", "extensions=spatial")
	if err != nil {
		t.Skipf("ADBC duckdb driver is not available: %s", err)
	}
	defer conn.Close()
	require.NoError(t, conn.Connect())

	value := func(sql string) string {
		data, err := conn.Query(sql)
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
		return cast.ToString(data.Rows[0][0])
	}
	assert.Equal(t, "UTC", value("select current_setting('TimeZone') as v"))
	assert.Equal(t, "953.6 MiB", value("select current_setting('memory_limit') as v"))
	assert.Equal(t, "POINT (1 2)", value("select ST_AsText(ST_Point(1, 2)) as v"))

	// session SQL added after Connect runs before the next query
	conn.(*DuckDbConn).DuckDb().AddSessionSQL("create or replace temp view v as select 1 a")
	assert.Equal(t, "1", value("select a from v"))

	// a new ADBC connection gets the session again
	require.NoError(t, conn.Close())
	require.NoError(t, conn.Connect())
	assert.Equal(t, "1", value("select a from v"))
}

// use_adbc loads libduckdb of the CLI version. Each leg runs in its own process,
// because a process loads only one libduckdb version.
func TestDuckDbConnADBCVersion(t *testing.T) {
	leg := os.Getenv("SLING_TEST_ADBC_VERSION_LEG")
	if leg == "" {
		for _, leg := range []string{"pin", "storage"} {
			cmd := exec.Command(os.Args[0], "-test.run", "^TestDuckDbConnADBCVersion$", "-test.count=1", "-test.v")
			cmd.Env = append(os.Environ(), "SLING_TEST_ADBC_VERSION_LEG="+leg, "DUCKDB_VERSION=", "DUCKDB_LIB_PATH=")
			out, err := cmd.CombinedOutput()
			if strings.Contains(string(out), "--- SKIP") {
				t.Skipf("leg %s skipped:\n%s", leg, out)
			}
			require.NoError(t, err, "leg %s:\n%s", leg, out)
		}
		return
	}

	newConn := func(path string, props ...string) Connection {
		conn, err := NewConn("duckdb://"+path, append([]string{"use_adbc=true"}, props...)...)
		if err != nil && strings.Contains(err.Error(), "Unable to download") {
			t.Skipf("no network: %s", err)
		}
		require.NoError(t, err)
		require.NoError(t, conn.Connect())
		return conn
	}
	value := func(conn Connection, sql string) string {
		data, err := conn.Query(sql)
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
		return cast.ToString(data.Rows[0][0])
	}
	dir := t.TempDir()

	switch leg {
	case "pin":
		conn := newConn(filepath.Join(dir, "a.duckdb"), "duckdb_version=1.5.5")
		defer conn.Close()
		assert.Equal(t, "v1.5.5", value(conn, "select version() as v"))
		driver := filepath.ToSlash(conn.(*DuckDbConn).adbc.GetProp("driver"))
		assert.Contains(t, driver, "/bin/duckdb/1.5.5/")

		_, err := NewConn("duckdb://"+filepath.Join(dir, "b.duckdb"), "use_adbc=true", "duckdb_version=2.0.1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "libduckdb 1.5.5 is already loaded in this process; set the same duckdb_version on each use_adbc connection")

	case "storage":
		path := filepath.Join(dir, "s.duckdb")
		conn := newConn(path, "duckdb_version=2.0.1", "storage_version=v1.5.0")
		assert.Equal(t, "v2.0.1", value(conn, "select version() as v"))
		_, err := conn.Exec("create table t as select 1 as a")
		require.NoError(t, err)
		require.NoError(t, conn.Close())

		header := make([]byte, 20)
		f, err := os.Open(path)
		require.NoError(t, err)
		_, err = io.ReadFull(f, header)
		f.Close()
		require.NoError(t, err)
		assert.Equal(t, "DUCK", string(header[8:12]))
		assert.EqualValues(t, 68, binary.LittleEndian.Uint64(header[12:20]), "DuckDB 1.5.x opens a 68 file")
	}
}

// duckLaneSeedSQL is a select of the seed types, n rows, with nulls.
func duckLaneSeedSQL(n int) string {
	return g.F(`select i::bigint as c_id, (i %% 2 = 0) as c_bool, (i * 1.25)::decimal(18,4) as c_dec,
		timestamp '2026-01-01 00:00:00' + to_seconds(i) as c_ts,
		timestamptz '2026-01-01 00:00:00+00' + to_seconds(i) as c_tstz,
		time '01:02:03' as c_time, ('{"k": ' || i || '}')::json as c_json,
		'\xAA'::blob as c_bin, case when i %% 10 = 0 then null else 'v' || i end as c_str
		from range(%d) t(i)`, n)
}

// checkDuckLaneRead reads table on the arrow lane of the CLI sidecar: an
// accepting check gives records, a declining check gives rows.
func checkDuckLaneRead(t *testing.T, conn Connection, table Table, rows int) {
	accept := func(ok bool) (LaneSchemaCheck, *int) {
		calls := 0
		return func(src *arrow.Schema, cols iop.Columns) (bool, string, int) {
			calls++
			if !ok {
				return false, "declined by the test", -1
			}
			return true, "", -1
		}, &calls
	}

	duckConn := conn.(interface{ DuckDb() *iop.DuckDb })
	conn.SetProp("arrow_lane", "candidate")

	// records
	check, calls := accept(true)
	conn.SetArrowLane(fakeArrowLane{}, check)
	require.True(t, conn.HasArrowLane())
	ds, err := conn.BulkExportStream(table)
	require.NoError(t, err)
	require.NotNil(t, ds.RecordStream(), "expected an arrow-only datastream")
	assert.Equal(t, 2, *calls) // the run with no rows, then the query
	assert.Equal(t, iop.JsonType, ds.Columns.GetColumn("c_json").Type)
	count := int64(0)
	for {
		rec, ok := ds.RecordStream().Next()
		if !ok {
			break
		}
		count += rec.NumRows()
		rec.Release()
	}
	require.NoError(t, ds.RecordStream().Err())
	assert.EqualValues(t, rows, count)

	// a decline before the query reads the rows, and leaves the session free
	check, calls = accept(false)
	conn.SetArrowLane(fakeArrowLane{}, check)
	ds, err = conn.BulkExportStream(table)
	require.NoError(t, err)
	assert.Nil(t, ds.RecordStream())
	assert.Equal(t, 1, *calls)
	data, err := ds.Collect(0)
	require.NoError(t, err)
	assert.Len(t, data.Rows, rows)

	data, err = duckConn.DuckDb().Query("select 1 as n")
	require.NoError(t, err)
	assert.Len(t, data.Rows, 1)

	conn.SetArrowLane(nil, nil)
	assert.False(t, conn.HasArrowLane())
}

// The CLI sidecar gives the arrow lane its records (FORMAT ARROWS), with no
// Go rows.
func TestDuckDbConnArrowLaneRead(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "lane.duckdb")
	conn, err := NewConn("duckdb://" + dbPath)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.Connect())

	_, err = conn.Exec("create table main.t1 as " + duckLaneSeedSQL(20000))
	require.NoError(t, err)

	duck := conn.(*DuckDbConn)
	assert.Equal(t, "", duck.ArrowRecordReadReason())

	checkDuckLaneRead(t, conn, Table{Schema: "main", Name: "t1", Dialect: dbio.TypeDbDuckDb}, 20000)

	// custom SQL, with no catalog columns
	checkDuckLaneRead(t, conn, Table{SQL: "select * from main.t1 where c_id < 500", Dialect: dbio.TypeDbDuckDb}, 500)

	// the task reads a geometry column as hex WKB (GeometryWKBFields). The
	// column reaches the check with its type, so the check declines.
	_, err = conn.Exec("create table main.t_geom as select 1::bigint as id, 'POINT(1 2)'::geometry as geom")
	require.NoError(t, err)
	geomTable := Table{SQL: `select "id", hex(st_aswkb("geom")) as "geom" from main.t_geom`, Dialect: dbio.TypeDbDuckDb, Columns: iop.Columns{
		{Name: "id", Type: iop.BigIntType}, {Name: "geom", Type: iop.GeometryType},
	}}
	var geomType iop.ColumnType
	conn.SetProp("arrow_lane", "candidate")
	conn.SetArrowLane(fakeArrowLane{}, func(src *arrow.Schema, cols iop.Columns) (bool, string, int) {
		geomType = cols.GetColumn("geom").Type
		return false, "geometry", -1
	})
	ds, err := conn.BulkExportStream(geomTable)
	require.NoError(t, err)
	assert.Equal(t, iop.GeometryType, geomType)
	assert.Nil(t, ds.RecordStream())
	data, err := ds.Collect(0)
	require.NoError(t, err)
	assert.Len(t, data.Rows, 1)
	conn.SetArrowLane(nil, nil)

	csvConn, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "csv.duckdb"), "copy_format=csv")
	require.NoError(t, err)
	defer csvConn.Close()
	assert.Contains(t, csvConn.(*DuckDbConn).ArrowRecordReadReason(), "moves data as csv")
}

// DuckLake reads on the arrow lane through the CLI sidecar too.
func TestDuckLakeConnArrowLaneRead(t *testing.T) {
	dir := t.TempDir()
	conn, err := NewConn("ducklake://",
		"catalog_conn_string="+filepath.Join(dir, "catalog.ducklake"),
		"data_path="+filepath.Join(dir, "data"),
	)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.Connect())

	_, err = conn.Exec("create table main.t1 as " + duckLaneSeedSQL(5000))
	require.NoError(t, err)

	assert.Equal(t, "", conn.(*DuckLakeConn).ArrowRecordReadReason())
	checkDuckLaneRead(t, conn, Table{Schema: "main", Name: "t1", Dialect: dbio.TypeDbDuckLake}, 5000)
}

// DuckLake on use_adbc: the ADBC handle is in memory and attaches the catalog
// with the session SQL. No sidecar opens the catalog file.
func TestDuckLakeConnADBC(t *testing.T) {
	dir := t.TempDir()
	conn, err := NewConn("ducklake://",
		"catalog_conn_string="+filepath.Join(dir, "catalog.ducklake"),
		"data_path="+filepath.Join(dir, "data"),
		"use_adbc=true",
	)
	if err != nil {
		t.Skipf("ADBC duckdb driver is not available: %s", err)
	}
	defer conn.Close()
	require.NoError(t, conn.Connect())

	lake := conn.(*DuckLakeConn)
	assert.Equal(t, ":memory:", lake.adbc.GetProp("path"))

	_, err = conn.ExecMulti("create table main.t1 (id bigint, name varchar); create view main.v1 as select id, name from main.t1")
	require.NoError(t, err)

	data := iop.NewDataset(iop.NewColumnsFromFields("id", "name"))
	data.Columns[0].Type = iop.BigIntType
	data.Columns[1].Type = iop.StringType
	for i := 0; i < 10000; i++ {
		data.Append([]any{int64(i), fmt.Sprintf("n%d", i)})
	}
	df, err := iop.MakeDataFlow(data.Stream())
	require.NoError(t, err)
	count, err := conn.BulkImportFlow("main.t1", df)
	require.NoError(t, err)
	assert.EqualValues(t, 10000, count)

	res, err := conn.Query("select count(*) as cnt, max(name) as mx from ducklake.main.t1")
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	assert.EqualValues(t, 10000, cast.ToInt64(res.Rows[0][0]))
	assert.Equal(t, "n9999", cast.ToString(res.Rows[0][1]))

	// view columns (columns and schemata templates) come from DESCRIBE on ADBC
	cols, err := conn.GetColumns("main.v1")
	require.NoError(t, err)
	require.Len(t, cols, 2)
	assert.Equal(t, "id", cols[0].Name)
	assert.Equal(t, iop.BigIntType, cols[0].Type)
	assert.True(t, cols[1].Type.IsString())

	viewData, err := lake.SubmitTemplate("single", conn.Template().Metadata, "schemata", g.M("schema", "main", "tables", "'v1'"))
	require.NoError(t, err)
	viewCols := lo.Filter(viewData.Records(), func(rec map[string]any, _ int) bool { return rec["table_name"] == "v1" })
	require.Len(t, viewCols, 2)
	assert.Equal(t, "name", viewCols[1]["column_name"])
	assert.Equal(t, true, viewCols[1]["is_view"])
	assert.Nil(t, lake.duck.Proc, "no sidecar must open the catalog file")
}

// startQuackServer starts a DuckDB 2.0 Quack server on a free local port. It
// returns the instance URI. The server stops at the end of the test.
func startQuackServer(t *testing.T, token string) string {
	t.Helper()
	bin, err := iop.NewDuckDb(context.Background()).EnsureBinDuckDB("2.0.0")
	require.NoError(t, err)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	cmd := exec.Command(bin, "-no-agent", filepath.Join(t.TempDir(), "server.duckdb"))
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		stdin.Close()
		cmd.Process.Kill()
		cmd.Wait()
	})

	uri := fmt.Sprintf("quack:localhost:%d", port)
	_, err = io.WriteString(stdin, fmt.Sprintf("CALL quack_serve('%s', token = '%s');\n", uri, token))
	require.NoError(t, err)

	for i := 0; i < 100; i++ {
		if c, err := net.Dial("tcp", fmt.Sprintf("localhost:%d", port)); err == nil {
			c.Close()
			return uri
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("quack server did not start on %s", uri)
	return ""
}

func newQuackConn(t *testing.T, uri, token string) Connection {
	t.Helper()
	conn, err := NewConn("duckdb://"+uri, "instance="+uri, "token="+token, "duckdb_version=2.0.0")
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestQuackLive(t *testing.T) {
	uri := startQuackServer(t, "t313")

	// a wrong token fails at connect time, with no token in the error
	bad, err := NewConn("duckdb://"+uri, "instance="+uri, "token=wrong_tok", "duckdb_version=2.0.0")
	require.NoError(t, err)
	err = bad.Connect()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Authentication failed")
	assert.NotContains(t, err.Error(), "wrong_tok")
	bad.Close()

	conn := newQuackConn(t, uri, "t313")

	_, err = conn.Exec("create table main.t1 (id integer, name varchar)")
	require.NoError(t, err)

	data := iop.NewDataset(iop.NewColumnsFromFields("id", "name"))
	data.Columns[0].Type = iop.IntegerType
	data.Columns[1].Type = iop.StringType
	for i := 0; i < 500; i++ {
		data.Append([]any{i, fmt.Sprintf("n%d", i)})
	}
	df, err := iop.MakeDataFlow(data.Stream())
	require.NoError(t, err)
	count, err := conn.BulkImportFlow("main.t1", df)
	require.NoError(t, err)
	assert.EqualValues(t, 500, count)

	ds, err := conn.StreamRows("select * from main.t1 order by id")
	require.NoError(t, err)
	rows, err := ds.Collect(0)
	require.NoError(t, err)
	require.Len(t, rows.Rows, 500)
	assert.Equal(t, "n499", rows.Rows[499][1])

	schemata, err := conn.GetSchemata(SchemataLevelColumn, "main", "t1")
	require.NoError(t, err)
	assert.Len(t, schemata.Databases, 1, "only the remote catalog")
	tables := schemata.Tables()
	require.Len(t, tables, 1)
	for _, table := range tables {
		assert.Equal(t, "t1", strings.ToLower(table.Name))
		assert.Len(t, table.Columns, 2)
	}

	// a second client sees the data on the server
	other := newQuackConn(t, uri, "t313")
	res, err := other.Query("select count(*) as cnt from main.t1")
	require.NoError(t, err)
	assert.EqualValues(t, 500, cast.ToInt(res.Rows[0][0]))
	// a remote view has no rows in information_schema.columns
	_, err = conn.Exec("create view main.v1 as select id from main.t1")
	require.NoError(t, err)
	cols, err := conn.GetColumns("main.v1")
	require.NoError(t, err)
	require.Len(t, cols, 1)
	assert.Equal(t, "id", strings.ToLower(cols[0].Name))

	// a missing table gives an error, with no error log from the fallback
	prevHooks := g.LogHooks
	t.Cleanup(func() { g.LogHooks = prevHooks })
	var errLogs []string
	g.LogHooks = []*g.LogHook{{Level: zerolog.ErrorLevel, Func: func(ll *g.LogLine) { errLogs = append(errLogs, ll.Text) }}}
	_, err = conn.GetColumns("missing_schema.missing_table")
	assert.Error(t, err)
	assert.Empty(t, errLogs)
}

func TestQuackLiveConcurrentWriters(t *testing.T) {
	uri := startQuackServer(t, "t313")

	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := NewConn("duckdb://"+uri, "instance="+uri, "token=t313", "duckdb_version=2.0.0")
			if err == nil {
				err = conn.Connect()
			}
			if err != nil {
				errs[i] = err
				return
			}
			defer conn.Close()
			_, errs[i] = conn.Exec(fmt.Sprintf("create table main.w%d as select range as i from range(1000)", i))
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		assert.NoError(t, err)
	}

	// Quack 2.0.0 allows one remote scan per query
	conn := newQuackConn(t, uri, "t313")
	for _, table := range []string{"main.w0", "main.w1"} {
		res, err := conn.Query("select count(*) as cnt from " + table)
		require.NoError(t, err)
		assert.EqualValues(t, 1000, cast.ToInt(res.Rows[0][0]), table)
	}
}

func TestQuackLiveReconnect(t *testing.T) {
	uri := startQuackServer(t, "t313")
	conn := newQuackConn(t, uri, "t313")

	_, err := conn.Exec("create table main.r as select 7 as v")
	require.NoError(t, err)

	duck := conn.(*DuckDbConn).DuckDb()
	// the same steps as a query cancel: the next query opens a new sidecar
	duck.SetProp("connected", "false")
	require.NoError(t, duck.Proc.Cmd.Process.Kill())
	duck.Proc.Cmd.Wait()

	res, err := conn.Query("select v from main.r")
	require.NoError(t, err, "the session SQL must attach the server again")
	assert.EqualValues(t, 7, cast.ToInt(res.Rows[0][0]))
}

// DuckLake stays on DuckDB 1.5.5 by default, so a write does not upgrade a shared catalog file.
// The DuckDB CLI version of a DuckLake connection follows its duckdb catalog
// file: a 1.x catalog stays on 1.x, so a run does not upgrade it.
func TestDuckLakeConnDefaultVersion(t *testing.T) {
	dir := t.TempDir()
	catalog := filepath.Join(dir, "c.ducklake")
	version := func(props ...string) string {
		conn, err := NewConn("ducklake://", append([]string{"catalog_conn_string=" + catalog, "data_path=" + filepath.Join(dir, "lake")}, props...)...)
		require.NoError(t, err)
		return conn.(*DuckLakeConn).duck.GetProp("duckdb_version")
	}

	t.Setenv("DUCKDB_VERSION", "")
	t.Setenv("DUCKDB_PATH", "")
	assert.Equal(t, "", version(), "no catalog file: the default (%s)", iop.DuckDbVersion)

	duck := iop.NewDuckDb(context.Background(), "duckdb_version="+iop.DuckDbVersionV1)
	_, err := duck.Exec(g.F("install ducklake; load ducklake; attach 'ducklake:%s' as lake (DATA_PATH '%s'); create table lake.t as select 1 as a", catalog, filepath.Join(dir, "lake")))
	duck.Close()
	if err != nil && strings.Contains(err.Error(), "extension") {
		t.Skipf("the ducklake extension did not load: %s", err)
	}
	require.NoError(t, err)

	assert.Equal(t, iop.DuckDbVersionV1, version(), "a 1.x catalog file stays on 1.x")
	assert.Equal(t, "", version("catalog_type=sqlite", "catalog_conn_string="+filepath.Join(dir, "c.sqlite")), "sqlite catalog: the default")
	assert.Equal(t, "2.0.0", version("duckdb_version=2.0.0"))

	t.Setenv("DUCKDB_VERSION", "2.0.0")
	assert.Equal(t, "", version(), "the env var wins over the file")
}

// The DuckDB CLI version of a DuckDB connection follows its file.
func TestDuckDbConnVersionFromFile(t *testing.T) {
	t.Setenv("DUCKDB_VERSION", "")
	t.Setenv("DUCKDB_PATH", "")
	dir := t.TempDir()
	makeFile := func(name, version string) string {
		path := filepath.Join(dir, name)
		duck := iop.NewDuckDb(context.Background(), "instance="+path, "duckdb_version="+version)
		_, err := duck.Exec("create table t as select 1 as a")
		require.NoError(t, err)
		require.NoError(t, duck.Close())
		return path
	}
	version := func(path string, props ...string) string {
		conn, err := NewConn("duckdb://"+path, append(props, "instance="+path)...)
		require.NoError(t, err)
		return conn.(*DuckDbConn).duck.GetProp("duckdb_version")
	}

	v1 := makeFile("v1.duckdb", iop.DuckDbVersionV1)
	v2 := makeFile("v2.duckdb", iop.DuckDbVersion)
	assert.Equal(t, iop.DuckDbVersionV1, version(v1))
	assert.Equal(t, iop.DuckDbVersion, version(v2))
	assert.Equal(t, "", version(filepath.Join(dir, "new.duckdb")), "a new file gets the default")
	assert.Equal(t, "", version(":memory:"))
	assert.Equal(t, iop.DuckDbVersion, version(v1, "duckdb_version="+iop.DuckDbVersion), "the prop wins")

	// the run opens a 1.x file with the 1.x CLI and keeps it readable by 1.x
	conn, err := NewConn("duckdb://"+v1, "instance="+v1)
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	data, err := conn.Query("select version() as v")
	require.NoError(t, err)
	assert.Equal(t, "v"+iop.DuckDbVersionV1, cast.ToString(data.Rows[0][0]))
	_, err = conn.Exec("insert into t values (2)")
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	h, err := iop.ReadDuckDbFileHeader(v1)
	require.NoError(t, err)
	assert.False(t, h.NeedsV2())

	t.Setenv("DUCKDB_VERSION", iop.DuckDbVersion)
	assert.Equal(t, "", version(v1), "the env var wins")
}

type fakeResult struct{ rows int64 }

func (r fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakeResult) RowsAffected() (int64, error) { return r.rows, nil }

func TestStatementRunner(t *testing.T) {
	ctx := context.Background()
	fakeErr := fmt.Errorf("fake failure")

	newRunner := func(failOn string, ran *[]string) statementRunner {
		return statementRunner{exec: func(ctx context.Context, q string) (sql.Result, error) {
			*ran = append(*ran, q)
			if failOn != "" && strings.Contains(q, failOn) {
				return nil, fakeErr
			}
			return fakeResult{rows: 5}, nil
		}}
	}

	t.Run("first fails", func(t *testing.T) {
		ran := []string{}
		res, err := newRunner("a", &ran).run(ctx, []string{"a", "b", "c"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "fake failure")
		assert.Contains(t, err.Error(), "statement 1 of 3")
		assert.Equal(t, []string{"a"}, ran)
		ra, _ := res.RowsAffected()
		assert.Equal(t, int64(0), ra)
	})

	t.Run("second fails", func(t *testing.T) {
		ran := []string{}
		res, err := newRunner("b", &ran).run(ctx, []string{"a", "b", "c"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "statement 2 of 3")
		assert.Equal(t, []string{"a", "b"}, ran)
		ra, _ := res.RowsAffected()
		assert.Equal(t, int64(5), ra)
	})

	t.Run("one statement has no number", func(t *testing.T) {
		ran := []string{}
		_, err := newRunner("a", &ran).run(ctx, []string{"a"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "fake failure")
		assert.NotContains(t, err.Error(), "statement 1 of 1")
	})

	t.Run("session closes after the first statement", func(t *testing.T) {
		runner := statementRunner{exec: func(ctx context.Context, q string) (sql.Result, error) {
			if q == "b" {
				return nil, driver.ErrBadConn
			}
			return fakeResult{rows: 1}, nil
		}}
		_, err := runner.run(ctx, []string{"a", "b", "c"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "the database session closed at statement 2 of 3")
		assert.NotContains(t, err.Error(), "bad connection")

		// nothing ran before, so the caller can try again
		_, err = runner.run(ctx, []string{"b", "c"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "bad connection")
	})

	t.Run("all pass", func(t *testing.T) {
		ran := []string{}
		res, err := newRunner("", &ran).run(ctx, []string{"a", "b", "c"})
		require.NoError(t, err)
		assert.Len(t, ran, 3)
		ra, _ := res.RowsAffected()
		assert.Equal(t, int64(15), ra)
	})

	t.Run("blank statements and nil result", func(t *testing.T) {
		ran := []string{}
		runner := statementRunner{exec: func(ctx context.Context, q string) (sql.Result, error) {
			ran = append(ran, q)
			return nil, nil
		}}
		res, err := runner.run(ctx, []string{"", "a", "  \n", "b"})
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, ran)
		ra, _ := res.RowsAffected()
		assert.Equal(t, int64(0), ra)
	})
}

// failingExecConn fails the statements that contain failOn
type failingExecConn struct {
	*PostgresConn
	failOn string
	ran    []string
}

func (c *failingExecConn) ExecContext(ctx context.Context, q string, args ...interface{}) (sql.Result, error) {
	c.ran = append(c.ran, q)
	if strings.Contains(q, c.failOn) {
		return nil, fmt.Errorf("fake failure")
	}
	return fakeResult{rows: 1}, nil
}

func TestBaseConnExecMultiStopsAtFirstError(t *testing.T) {
	newFake := func(t *testing.T) *failingExecConn {
		conn, err := NewConn("postgres://u:p@localhost:5432/db")
		require.NoError(t, err)
		pg := conn.(*PostgresConn)
		fake := &failingExecConn{PostgresConn: pg, failOn: "DELETE"}
		var c Connection = fake
		pg.BaseConn.instance = &c
		pg.SetProp("connected", "true") // there is no server
		return fake
	}

	t.Run("one element", func(t *testing.T) {
		fake := newFake(t)
		_, err := fake.ExecMultiContext(context.Background(), "DELETE FROM t WHERE 1=1;\nINSERT INTO t SELECT 1")
		require.Error(t, err)
		require.Len(t, fake.ran, 1)
		assert.Contains(t, fake.ran[0], "DELETE")
	})

	t.Run("two elements", func(t *testing.T) {
		fake := newFake(t)
		_, err := fake.ExecMultiContext(context.Background(), "DELETE FROM t WHERE 1=1", "INSERT INTO t SELECT 1")
		require.Error(t, err)
		require.Len(t, fake.ran, 1)
		assert.Contains(t, fake.ran[0], "DELETE")
	})
}

func TestBaseConnPinSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := NewConn("sqlite://" + filepath.Join(t.TempDir(), "pin.db"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()
	conn.Db().SetMaxIdleConns(0) // each checkout is a new session

	count := func(ctx context.Context, table string) (int, error) {
		ds, err := conn.StreamRowsContext(ctx, "select v from "+table)
		if err != nil {
			return 0, err
		}
		data, err := ds.Collect(0)
		return len(data.Rows), err
	}

	t.Run("pinned context keeps the session", func(t *testing.T) {
		pinned, release, err := conn.Base().PinSession(ctx)
		require.NoError(t, err)
		defer release()

		_, err = conn.ExecContext(pinned, "create temp table tmp_a as select 1 as v")
		require.NoError(t, err)
		n, err := count(pinned, "tmp_a")
		require.NoError(t, err)
		assert.Equal(t, 1, n)

		_, err = count(ctx, "tmp_a")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no such table")

		again, releaseAgain, err := conn.Base().PinSession(pinned)
		require.NoError(t, err)
		releaseAgain()
		assert.Equal(t, pinned, again)
		_, err = count(pinned, "tmp_a")
		assert.NoError(t, err, "the second release does not close the session")
	})

	t.Run("ExecMulti", func(t *testing.T) {
		res, err := conn.ExecMulti("create temp table tmp_b (v int); insert into tmp_b values (1), (2)")
		require.NoError(t, err)
		n, _ := res.RowsAffected()
		assert.EqualValues(t, 2, n)
	})

	t.Run("Query", func(t *testing.T) {
		data, err := conn.Query("create temp table tmp_c (v int); insert into tmp_c values (1), (2); select count(*) as cnt from tmp_c")
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
		assert.EqualValues(t, 2, cast.ToInt(data.Rows[0][0]))
	})

	t.Run("rollback", func(t *testing.T) {
		_, err := conn.Exec("create table t (v int)")
		require.NoError(t, err)
		_, err = conn.ExecMulti("begin; insert into t values (1); rollback")
		require.NoError(t, err)
		n, err := count(ctx, "t")
		require.NoError(t, err)
		assert.Equal(t, 0, n)
	})

	t.Run("open transaction", func(t *testing.T) {
		require.NoError(t, conn.Begin())
		defer conn.Rollback()
		same, release, err := conn.Base().PinSession(ctx)
		require.NoError(t, err)
		defer release()
		assert.Equal(t, ctx, same)
	})

	t.Run("nested with one connection", func(t *testing.T) {
		conn.Db().SetMaxOpenConns(1)
		pinned, release, err := conn.Base().PinSession(ctx)
		require.NoError(t, err)
		defer release()
		_, err = conn.ExecMultiContext(pinned, "create temp table tmp_d (v int); insert into tmp_d values (1)")
		require.NoError(t, err)
		n, err := count(pinned, "tmp_d")
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})
}

func TestBaseConnStreamRowsContextIterator(t *testing.T) {
	conn, err := NewConn("sqlite://" + filepath.Join(t.TempDir(), "iter.db"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	sql := `with recursive seq(n) as (select 1 union all select n+1 from seq where n < 5000)
		select n, 'v' || n as txt from seq`

	t.Run("all rows", func(t *testing.T) {
		ds, err := conn.StreamRowsContext(context.Background(), sql)
		require.NoError(t, err)
		data, err := ds.Collect(0)
		require.NoError(t, err)
		assert.Len(t, data.Rows, 5000)
	})

	t.Run("limit", func(t *testing.T) {
		ds, err := conn.StreamRowsContext(context.Background(), sql, g.M("limit", 10))
		require.NoError(t, err)
		data, err := ds.Collect(0)
		require.NoError(t, err)
		assert.Len(t, data.Rows, 10)
	})
}

func TestDuckDbConnExecMultiStopsAtFirstError(t *testing.T) {
	conn, err := NewConn("duckdb://" + filepath.Join(t.TempDir(), "x.duckdb"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	_, err = conn.ExecMulti("create table t (id int);\ninsert into missing values (1);\ninsert into t values (1)")
	require.Error(t, err)

	data, err := conn.Query("select count(*) as cnt from t")
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	assert.Equal(t, int64(0), cast.ToInt64(data.Rows[0][0]))
}

// The merge templates must rank all events of a key first and filter the last
// one. A filter before the rank lets an older U win over a later D.
var (
	cdcPreFilterRe = regexp.MustCompile(`\{src_table\}( src)? where _sling_synced_op != 'd'`)
	cdcLatestDRe   = regexp.MustCompile(`_rn = 1 and (\w+\.)?_sling_synced_op = 'd'`)
	cdcGuardRe     = regexp.MustCompile(`not in \(|not exists`)
)

func TestChangeCaptureTemplatesRankBeforeFilter(t *testing.T) {
	normalize := func(sql string) string {
		sql = strings.NewReplacer(`"`, "", "`", "").Replace(strings.ToLower(sql))
		return strings.Join(strings.Fields(sql), " ")
	}

	checked := 0
	for _, entry := range dbio.AllType {
		template, err := entry.Value.Template()
		if err != nil {
			continue
		}
		for _, key := range []string{"merge_change_capture", "merge_change_capture_soft"} {
			tmpl := template.Core[key]
			if tmpl == "" {
				continue
			}
			checked++
			t.Run(string(entry.Value)+"/"+key, func(t *testing.T) {
				latestDDeleted := false
				for _, stmt := range strings.Split(tmpl, ";") {
					s := normalize(stmt)
					if s == "" {
						continue
					}

					// a pre-filtered source is valid only if the keys with a last D are excluded,
					// or if the statement cannot insert and those keys were deleted before
					if cdcPreFilterRe.MatchString(s) {
						guarded := cdcLatestDRe.MatchString(s) && cdcGuardRe.MatchString(s)
						cannotInsert := !strings.Contains(s, "insert") && !strings.Contains(s, "merge")
						assert.True(t, guarded || (latestDDeleted && cannotInsert), "pre-filtered source drops the last D event of a key: %s", s)
					}

					// the soft-mark update must only mark keys whose last event is D
					if strings.HasPrefix(s, "update") && strings.Contains(s, "_sling_synced_op = 'd'") && strings.Contains(s, "{src_table}") {
						assert.True(t, cdcLatestDRe.MatchString(s), "soft-mark update does not filter on the last D event: %s", s)
					}

					if strings.HasPrefix(s, "delete") && cdcLatestDRe.MatchString(s) {
						latestDDeleted = true
					}
				}
			})
		}
	}
	require.Greater(t, checked, 10)
}

const cdcFixtureEvents = `(1,'Alice U1','U',1),(2,'Bob','D',2),(4,'Dave','I',3),(1,'Alice Final','U',4),
(3,'Charlie U','U',5),(3,'Charlie U','D',6),(5,'Eve','I',7),(5,'Eve Updated','U',8),
(6,'Frank','I',9),(6,'Frank','D',10)`

// cdcFixtureSetup seeds tgt with ids 1-3 and src with the CDC events.
func cdcFixtureSetup(schema string) []string {
	return []string{
		g.F("drop table if exists %s.tgt", schema),
		g.F("drop table if exists %s.src", schema),
		g.F("create table %s.tgt (id int, val varchar, _sling_synced_at timestamp, _sling_synced_op varchar, _sling_cdc_seq bigint)", schema),
		g.F("insert into %s.tgt values (1,'Alice',null,'I',0),(2,'Bob',null,'I',0),(3,'Charlie',null,'I',0)", schema),
		g.F("create table %s.src (id int, val varchar, _sling_synced_op varchar, _sling_cdc_seq bigint)", schema),
		g.F("insert into %s.src values %s", schema, cdcFixtureEvents),
	}
}

// assertCDCFixtureState checks tgt after the events: ids 1, 4, 5 live; with
// soft deletes ids 2 and 3 stay as D rows; id 6 never shows up.
func assertCDCFixtureState(t *testing.T, conn Connection, tgt string, soft bool) {
	t.Helper()
	data, err := conn.Query(g.F("select id, val, _sling_synced_op from %s order by id", tgt))
	require.NoError(t, err)

	type row struct{ val, op string }
	got := map[int]row{}
	for _, r := range data.Rows {
		got[cast.ToInt(r[0])] = row{cast.ToString(r[1]), cast.ToString(r[2])}
	}

	expected := map[int]row{
		1: {"Alice Final", "U"},
		4: {"Dave", "I"},
		5: {"Eve Updated", "U"},
	}
	if soft {
		expected[2] = row{"Bob", "D"}
		expected[3] = row{"Charlie", "D"}
	}
	assert.Equal(t, expected, got)
	assert.Len(t, data.Rows, len(expected), "no duplicate rows")
}

// runCDCMergeSQL renders the merge SQL with tmpl (the connection template when empty) and runs it.
func runCDCMergeSQL(t *testing.T, conn Connection, tmpl string, strategy MergeStrategy) {
	t.Helper()
	mc, err := conn.GenerateMergeConfigWithStrategy("main.src", "main.tgt", []string{"id"}, &strategy)
	require.NoError(t, err)
	if tmpl == "" {
		tmpl = mc.Template
	}
	sql := g.R(tmpl,
		"src_table", "main.src",
		"tgt_table", "main.tgt",
		"src_tgt_pk_equal", mc.Map["src_tgt_pk_equal"],
		"pk_fields", mc.Map["pk_fields"],
		"set_fields", mc.Map["set_fields"],
		"insert_fields", mc.Map["insert_fields"],
		"src_insert_fields", mc.Map["src_insert_fields"],
		"src_fields", mc.Map["src_fields"],
	)
	_, err = conn.ExecMulti(sql)
	require.NoError(t, err)
}

func TestDuckDbConnChangeCaptureUpdateThenDelete(t *testing.T) {
	conn, err := NewConn("duckdb://" + filepath.Join(t.TempDir(), "x.duckdb"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	baseTemplate, err := dbio.TypeDbMotherDuck.Template() // no override: base.yaml
	require.NoError(t, err)

	templates := map[string]string{"duckdb": ""}
	for _, key := range []string{"merge_change_capture", "merge_change_capture_soft"} {
		require.NotEmpty(t, baseTemplate.Core[key])
	}

	for name, soft := range map[string]bool{"hard": false, "soft": true} {
		strategy := MergeStrategyChangeCapture
		key := "merge_change_capture"
		if soft {
			strategy = MergeStrategyChangeCaptureSoft
			key = "merge_change_capture_soft"
		}
		templates = map[string]string{"duckdb": "", "base": baseTemplate.Core[key]}
		for tmplName, tmpl := range templates {
			t.Run(tmplName+"/"+name, func(t *testing.T) {
				for _, sql := range cdcFixtureSetup("main") {
					_, err := conn.Exec(sql)
					require.NoError(t, err)
				}
				runCDCMergeSQL(t, conn, tmpl, strategy)
				assertCDCFixtureState(t, conn, "main.tgt", soft)
			})
		}
	}
}

func TestDuckLakeConnChangeCaptureUpdateThenDelete(t *testing.T) {
	tmp := t.TempDir()
	conn, err := NewConn("ducklake://", "catalog_conn_string="+filepath.Join(tmp, "meta.ducklake"), "data_path="+filepath.Join(tmp, "data")+"/")
	require.NoError(t, err)
	if err = conn.Connect(); err != nil {
		t.Skipf("ducklake not available: %v", err)
	}
	defer conn.Close()

	for name, strategy := range map[string]MergeStrategy{"hard": MergeStrategyChangeCapture, "soft": MergeStrategyChangeCaptureSoft} {
		t.Run(name, func(t *testing.T) {
			for _, sql := range cdcFixtureSetup("main") {
				_, err := conn.Exec(sql)
				require.NoError(t, err)
			}
			_, err := conn.MergeWithStrategy("main.src", "main.tgt", []string{"id"}, &strategy)
			require.NoError(t, err)
			assertCDCFixtureState(t, conn, "main.tgt", strategy == MergeStrategyChangeCaptureSoft)
		})
	}
}

// The DuckDB merge engine of Iceberg is not routed today. Run the rendered SQL on plain tables.
func TestIcebergDuckMergeSQLUpdateThenDelete(t *testing.T) {
	conn, err := NewConn("duckdb://" + filepath.Join(t.TempDir(), "x.duckdb"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	for name, strategy := range map[string]MergeStrategy{"hard": MergeStrategyChangeCapture, "soft": MergeStrategyChangeCaptureSoft} {
		t.Run(name, func(t *testing.T) {
			for _, sql := range cdcFixtureSetup("main") {
				_, err := conn.Exec(sql)
				require.NoError(t, err)
			}
			cols := iop.NewColumnsFromFields("id", "val", "_sling_synced_op", "_sling_cdc_seq")
			sqls, err := newTestIcebergConn(t).duckMergeSQL("main.tgt", "main.src", cols, []string{"id"}, strategy)
			require.NoError(t, err)
			for _, sql := range sqls {
				_, err = conn.Exec(sql)
				require.NoError(t, err, sql)
			}
			// the iceberg templates delete and re-insert the rows: the soft D row keeps the old values
			assertCDCFixtureState(t, conn, "main.tgt", strategy == MergeStrategyChangeCaptureSoft)
		})
	}
}

// duckArrowImportFile writes a CDC cache style Arrow file (zstd, lower-case
// names, a timestampz column) and returns a dataflow on it. The columns get
// upper-case names, as the target typing does.
func duckArrowImportFile(t *testing.T, dir string, rows int, expected int64) (df *iop.Dataflow, path string) {
	t.Helper()

	cols := iop.NewColumns(
		iop.Column{Name: "id", Type: iop.IntegerType},
		iop.Column{Name: "amount", Type: iop.IntegerType},
		iop.Column{Name: "note", Type: iop.StringType},
		iop.Column{Name: "_sling_synced_at", Type: iop.TimestampzType},
	)

	require.NoError(t, os.MkdirAll(dir, 0755))
	path = filepath.Join(dir, "cache.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	writer, err := iop.NewArrowWriter(f, cols, ipc.WithZstd())
	require.NoError(t, err)
	for i := 1; i <= rows; i++ {
		require.NoError(t, writer.WriteRow([]any{i, i * 10, g.F("note %d", i), time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}))
	}
	require.NoError(t, writer.Close())
	require.NoError(t, f.Close())

	ds := iop.NewDatastreamContext(context.Background(), nil)
	require.NoError(t, ds.ConsumeArrowFile(path, expected))
	df, err = iop.MakeDataFlow(ds)
	require.NoError(t, err)
	for i := range df.Columns {
		df.Columns[i].Name = strings.ToUpper(df.Columns[i].Name)
	}
	return df, path
}

const duckArrowImportDDL = `create table main.tmp_cdc ("ID" integer, "AMOUNT" bigint, "NOTE" varchar, "_SLING_SYNCED_AT" timestamp)`

func TestDuckDbConnImportArrowFile(t *testing.T) {
	// the quote in the directory name checks the escape in read_arrow
	dir := filepath.Join(t.TempDir(), "it's")

	newConn := func(t *testing.T) Connection {
		dbPath := filepath.Join(t.TempDir(), "x.duckdb")
		conn, err := NewConn("duckdb://"+dbPath, "instance="+dbPath)
		require.NoError(t, err)
		require.NoError(t, conn.Connect())
		t.Cleanup(func() { conn.Close() })
		_, err = conn.Exec(duckArrowImportDDL)
		require.NoError(t, err)
		return conn
	}

	t.Run("loads the rows by position", func(t *testing.T) {
		conn := newConn(t)
		df, _ := duckArrowImportFile(t, dir, 25, 25)

		count, err := conn.BulkImportFlow("main.tmp_cdc", df)
		require.NoError(t, err)
		assert.EqualValues(t, 25, count)
		assert.EqualValues(t, 25, df.Count())

		data, err := conn.Query(`select count(*), sum("AMOUNT"), min("NOTE"), max("_SLING_SYNCED_AT")::varchar from main.tmp_cdc`)
		require.NoError(t, err)
		assert.EqualValues(t, 25, cast.ToInt(data.Rows[0][0]))
		assert.EqualValues(t, 3250, cast.ToInt(data.Rows[0][1]))
		assert.Equal(t, "note 1", cast.ToString(data.Rows[0][2]))
		assert.Contains(t, cast.ToString(data.Rows[0][3]), "2026-01-02 03:04:05")
	})

	t.Run("a second load adds the rows once", func(t *testing.T) {
		conn := newConn(t)
		for range 2 {
			df, _ := duckArrowImportFile(t, dir, 7, 7)
			count, err := conn.BulkImportFlow("main.tmp_cdc", df)
			require.NoError(t, err)
			assert.EqualValues(t, 7, count)
		}
		data, err := conn.Query(`select count(*) from main.tmp_cdc`)
		require.NoError(t, err)
		assert.EqualValues(t, 14, cast.ToInt(data.Rows[0][0]))
	})

	t.Run("unknown row count loads", func(t *testing.T) {
		conn := newConn(t)
		df, _ := duckArrowImportFile(t, dir, 4, -1)
		count, err := conn.BulkImportFlow("main.tmp_cdc", df)
		require.NoError(t, err)
		assert.EqualValues(t, 4, count)
	})

	t.Run("a wrong row count is an error", func(t *testing.T) {
		conn := newConn(t)
		df, _ := duckArrowImportFile(t, dir, 5, 6)
		_, err := conn.BulkImportFlow("main.tmp_cdc", df)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "loaded 5 rows, expected 6")
	})

	t.Run("fewer fields than columns is an error", func(t *testing.T) {
		conn := newConn(t)
		df, _ := duckArrowImportFile(t, dir, 5, 5)
		df.Columns = append(df.Columns, iop.Column{Name: "EXTRA", Type: iop.StringType})
		_, err := conn.BulkImportFlow("main.tmp_cdc", df)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "has 4 fields, the stream has 5")
	})
}

func TestDuckLakeConnImportArrowFile(t *testing.T) {
	dir := t.TempDir()
	conn, err := NewConn("ducklake://",
		"catalog_conn_string="+filepath.Join(dir, "cat.ducklake"),
		"data_path="+filepath.Join(dir, "data"),
	)
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	assert.Empty(t, conn.(interface{ ArrowFileImportReason() string }).ArrowFileImportReason())

	_, err = conn.Exec(`create temp table tmp_cdc ("ID" integer, "AMOUNT" bigint, "NOTE" varchar, "_SLING_SYNCED_AT" timestamp)`)
	require.NoError(t, err)
	_, err = conn.Exec(`create table main.tgt ("ID" integer, "AMOUNT" bigint, "NOTE" varchar, "_SLING_SYNCED_AT" timestamp)`)
	require.NoError(t, err)

	df, _ := duckArrowImportFile(t, filepath.Join(dir, "it's"), 12, 12)
	count, err := conn.BulkImportFlow("tmp_cdc", df)
	require.NoError(t, err)
	assert.EqualValues(t, 12, count)

	_, err = conn.Exec(`insert into main.tgt select * from tmp_cdc`)
	require.NoError(t, err)
	data, err := conn.Query(`select count(*), sum("AMOUNT") from main.tgt`)
	require.NoError(t, err)
	assert.EqualValues(t, 12, cast.ToInt(data.Rows[0][0]))
	assert.EqualValues(t, 780, cast.ToInt(data.Rows[0][1]))
}

func TestDuckDbConnArrowFileImportReason(t *testing.T) {
	newReason := func(t *testing.T, url string, props ...string) string {
		conn, err := NewConn(url, props...)
		require.NoError(t, err)
		defer conn.Close()
		target, ok := conn.(interface{ ArrowFileImportReason() string })
		require.True(t, ok)
		return target.ArrowFileImportReason()
	}

	dbURL := "duckdb://" + filepath.Join(t.TempDir(), "x.duckdb")

	t.Run("duckdb loads arrow files", func(t *testing.T) {
		assert.Empty(t, newReason(t, dbURL))
	})
	t.Run("copy_format csv declines", func(t *testing.T) {
		assert.Equal(t, "copy_format is csv", newReason(t, dbURL, "copy_format=csv"))
		assert.Equal(t, "copy_format is csv", newReason(t, dbURL, "copy_method=csv_http"))
	})
	t.Run("use_adbc declines", func(t *testing.T) {
		assert.Contains(t, newReason(t, dbURL, "use_adbc=true"), "use_adbc is on")
	})
	t.Run("lancedb declines on the type", func(t *testing.T) {
		assert.Contains(t, newReason(t, "lancedb://", "path="+t.TempDir()), "target type lancedb")
	})
}

// duckLaneColumns are the columns of the arrow lane import test, in the stream
// order. The target table has them in the reverse order.
var duckLaneColumns = iop.Columns{
	{Name: "c_bool", Type: iop.BoolType},
	{Name: "c_small", Type: iop.SmallIntType},
	{Name: "c_int", Type: iop.IntegerType},
	{Name: "c_big", Type: iop.BigIntType},
	{Name: "c_float", Type: iop.FloatType},
	{Name: "c_dec", Type: iop.DecimalType, DbPrecision: 18, DbScale: 4},
	{Name: "c_date", Type: iop.DateType},
	{Name: "c_dt", Type: iop.DatetimeType},
	{Name: "c_ts", Type: iop.TimestampType},
	{Name: "c_tsz", Type: iop.TimestampzType},
	{Name: "c_time", Type: iop.TimeType},
	{Name: "c_str", Type: iop.StringType},
	{Name: "c_json", Type: iop.JsonType},
	{Name: "c_bin", Type: iop.BinaryType},
}

var duckLaneBaseTime = time.Date(2024, 3, 10, 1, 2, 3, 123456000, time.UTC)

// duckLaneValue gives the Go value of row i in column k, nil for a null.
func duckLaneValue(i, k int) any {
	if (i+k)%11 == 0 {
		return nil
	}
	switch duckLaneColumns[k].Name {
	case "c_bool":
		return i%3 == 0
	case "c_small":
		return int16(i%20000 - 10000)
	case "c_int":
		return int32(i*7 - 100000)
	case "c_big":
		return int64(i) * 1_000_000_007
	case "c_float":
		return float64(i) / 4
	case "c_dec":
		return int64(i)*12345 - 99999 // the unscaled value, scale 4
	case "c_date":
		return time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%5000)
	case "c_dt", "c_ts", "c_tsz":
		return duckLaneBaseTime.Add(time.Duration(i) * 1000003 * time.Microsecond)
	case "c_time":
		return int64(i*37%86400) * 1_000_000 // microseconds of the day
	case "c_str":
		return fmt.Sprintf("s%05d", i)
	case "c_json":
		return fmt.Sprintf(`{"k": %d}`, i)
	case "c_bin":
		return bytes.Repeat([]byte{byte(i)}, i%5+1)
	}
	return nil
}

func duckLaneRecord(schema *arrow.Schema, from, rows int) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer b.Release()
	for i := from; i < from+rows; i++ {
		for k := range duckLaneColumns {
			val := duckLaneValue(i, k)
			if val == nil {
				b.Field(k).AppendNull()
				continue
			}
			switch fb := b.Field(k).(type) {
			case *array.BooleanBuilder:
				fb.Append(val.(bool))
			case *array.Int16Builder:
				fb.Append(val.(int16))
			case *array.Int32Builder:
				fb.Append(val.(int32))
			case *array.Int64Builder:
				fb.Append(val.(int64))
			case *array.Float64Builder:
				fb.Append(val.(float64))
			case *array.Decimal128Builder:
				fb.Append(decimal128.FromI64(val.(int64)))
			case *array.Date32Builder:
				fb.Append(arrow.Date32FromTime(val.(time.Time)))
			case *array.TimestampBuilder:
				fb.Append(arrow.Timestamp(val.(time.Time).UnixMicro()))
			case *array.Time64Builder:
				fb.Append(arrow.Time64(val.(int64)))
			case *array.StringBuilder:
				fb.Append(val.(string))
			case *array.BinaryBuilder:
				fb.Append(val.([]byte))
			default:
				panic(fmt.Sprintf("duckLaneRecord: builder %T", fb))
			}
		}
	}
	return b.NewRecordBatch()
}

// duckLaneDataflow is an Arrow-only dataflow of rows rows, in records of 1000.
func duckLaneDataflow(t *testing.T, rows int) *iop.Dataflow {
	ctx := g.NewContext(context.Background())
	t.Cleanup(ctx.Cancel) // unblocks a producer that nobody reads

	schema := iop.ColumnsToArrowSchema(duckLaneColumns)
	rs := iop.NewRecordStream(ctx, fakeArrowLane{}, schema, 0)
	go func() {
		for from := 0; from < rows; from += 1000 {
			if err := rs.Push(duckLaneRecord(schema, from, min(1000, rows-from))); err != nil {
				rs.Close(err)
				return
			}
		}
		rs.Close(nil)
	}()

	ds := iop.NewDatastreamArrow(ctx.Ctx, duckLaneColumns, rs)
	require.NoError(t, ds.Start())
	df, err := iop.MakeDataFlow(ds)
	require.NoError(t, err)
	require.True(t, df.ArrowOnly())
	return df
}

// TestDuckDbConnImportArrowLane loads the records of the arrow lane into a
// DuckDB temp table with each Arrow transport (SLING-799).
func TestDuckDbConnImportArrowLane(t *testing.T) {
	const rows = 30000

	newConn := func(t *testing.T, props ...string) Connection {
		dbPath := filepath.Join(t.TempDir(), "lane.duckdb")
		conn, err := NewConn("duckdb://"+dbPath, append([]string{"instance=" + dbPath, "file_max_rows=7000"}, props...)...)
		require.NoError(t, err)
		require.NoError(t, conn.Connect())
		t.Cleanup(func() { conn.Close() })
		// the reverse column order, upper-case names, and one extra column
		_, err = conn.Exec(`create temp table tmp_lane ("C_EXTRA" varchar, "C_BIN" blob, "C_JSON" json, "C_STR" varchar, "C_TIME" time, "C_TSZ" timestamptz, "C_TS" timestamp, "C_DT" timestamp, "C_DATE" date, "C_DEC" decimal(18,4), "C_FLOAT" double, "C_BIG" bigint, "C_INT" integer, "C_SMALL" smallint, "C_BOOL" boolean)`)
		require.NoError(t, err)
		return conn
	}

	// the Go side of each check: null count, and an aggregate of the values
	type colCheck struct {
		nulls int
		agg   string // the SQL aggregate of the column
		want  any
	}
	expected := func() map[string]*colCheck {
		checks := map[string]*colCheck{}
		var sumBool, sumSmall, sumInt, sumDec, sumTime, sumStrLen, sumJSON, sumBin int64
		var sumBig float64
		var sumFloat float64
		var minDate, maxDate, minTs, maxTs time.Time
		for k, col := range duckLaneColumns {
			checks[col.Name] = &colCheck{}
			for i := 0; i < rows; i++ {
				val := duckLaneValue(i, k)
				if val == nil {
					checks[col.Name].nulls++
					continue
				}
				switch col.Name {
				case "c_bool":
					if val.(bool) {
						sumBool++
					}
				case "c_small":
					sumSmall += int64(val.(int16))
				case "c_int":
					sumInt += int64(val.(int32))
				case "c_big":
					sumBig += float64(val.(int64))
				case "c_float":
					sumFloat += val.(float64)
				case "c_dec":
					sumDec += val.(int64)
				case "c_date":
					if d := val.(time.Time); minDate.IsZero() || d.Before(minDate) {
						minDate = d
					} else if d.After(maxDate) {
						maxDate = d
					}
				case "c_ts":
					if ts := val.(time.Time); minTs.IsZero() || ts.Before(minTs) {
						minTs = ts
					} else if ts.After(maxTs) {
						maxTs = ts
					}
				case "c_time":
					sumTime += val.(int64)
				case "c_str":
					sumStrLen += int64(len(val.(string)))
				case "c_json":
					sumJSON += int64(i)
				case "c_bin":
					sumBin += int64(len(val.([]byte)))
				}
			}
		}
		set := func(col, agg string, want any) { checks[col].agg, checks[col].want = agg, want }
		set("c_bool", `sum("C_BOOL"::int)`, sumBool)
		set("c_small", `sum("C_SMALL")`, sumSmall)
		set("c_int", `sum("C_INT")`, sumInt)
		set("c_big", `sum("C_BIG")::double`, sumBig)
		set("c_float", `sum("C_FLOAT")`, sumFloat)
		set("c_dec", `(sum("C_DEC") * 10000)::bigint`, sumDec)
		set("c_date", `min("C_DATE")::varchar || '/' || max("C_DATE")::varchar`, minDate.Format("2006-01-02")+"/"+maxDate.Format("2006-01-02"))
		set("c_ts", `min(epoch_us("C_TS")) || '/' || max(epoch_us("C_TS"))`, g.F("%d/%d", minTs.UnixMicro(), maxTs.UnixMicro()))
		// the zone-less datetime columns get the same values, shifted by none (UTC session)
		set("c_dt", `min(epoch_us("C_DT")) || '/' || max(epoch_us("C_DT"))`, g.F("%d/%d", minTs.UnixMicro(), maxTs.UnixMicro()))
		set("c_tsz", `min(epoch_us("C_TSZ")) || '/' || max(epoch_us("C_TSZ"))`, g.F("%d/%d", minTs.UnixMicro(), maxTs.UnixMicro()))
		set("c_time", `sum(epoch_us('1970-01-01'::date + "C_TIME"))`, sumTime)
		set("c_str", `sum(length("C_STR"))`, sumStrLen)
		set("c_json", `sum(("C_JSON"->>'k')::bigint)`, sumJSON)
		set("c_bin", `sum(octet_length("C_BIN"))`, sumBin)
		return checks
	}()

	// the min and max of the datetime columns come from c_ts: they have the
	// same values, but the nulls fall on other rows, so check them apart
	for _, name := range []string{"c_dt", "c_tsz"} {
		k := lo.IndexOf(duckLaneColumns.Names(), name)
		var lo_, hi time.Time
		for i := 0; i < rows; i++ {
			if val := duckLaneValue(i, k); val != nil {
				if ts := val.(time.Time); lo_.IsZero() || ts.Before(lo_) {
					lo_ = ts
				} else if ts.After(hi) {
					hi = ts
				}
			}
		}
		expected[name].want = g.F("%d/%d", lo_.UnixMicro(), hi.UnixMicro())
	}

	noTempFiles := func(t *testing.T, dir string) {
		t.Helper()
		var left []string
		filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				left = append(left, path)
			}
			return nil
		})
		assert.Empty(t, left, "files left in the import temp folder")
	}

	legs := []struct {
		name  string
		props []string
		part  string // the debug line of a part
	}{
		{"arrow_file", nil, "duckdb arrow file"},
		{"arrow_http", []string{"copy_method=arrow_http", "http_spool=file"}, "duckdb http batch"},
	}
	for _, leg := range legs {
		t.Run(leg.name, func(t *testing.T) {
			tempDir := t.TempDir()
			t.Setenv("SLING_TEMP_DIR", tempDir)
			conn := newConn(t, leg.props...)
			df := duckLaneDataflow(t, rows)

			count, err := conn.BulkImportFlow("tmp_lane", df)
			require.NoError(t, err)
			assert.EqualValues(t, rows, count)
			assert.EqualValues(t, rows, df.Count())

			data, err := conn.Query(`select count(*) as cnt, count("C_EXTRA") as extra from tmp_lane`)
			require.NoError(t, err)
			assert.EqualValues(t, rows, cast.ToInt(data.Rows[0][0]))
			assert.EqualValues(t, 0, cast.ToInt(data.Rows[0][1]), "a column that is not in the stream stays null")

			for _, col := range duckLaneColumns {
				check := expected[col.Name]
				upper := strings.ToUpper(col.Name)
				data, err := conn.Query(g.F(`select count(*) - count("%s") as nulls, %s as agg from tmp_lane`, upper, check.agg))
				require.NoError(t, err, col.Name)
				assert.EqualValues(t, check.nulls, cast.ToInt(data.Rows[0][0]), "nulls of %s", col.Name)
				switch want := check.want.(type) {
				case float64:
					assert.InDelta(t, want, cast.ToFloat64(data.Rows[0][1]), want*1e-12, col.Name)
				case int64:
					assert.EqualValues(t, want, cast.ToInt64(data.Rows[0][1]), col.Name)
				default:
					assert.Equal(t, want, cast.ToString(data.Rows[0][1]), col.Name)
				}
			}
			noTempFiles(t, tempDir)
		})
	}

	t.Run("csv transport", func(t *testing.T) {
		conn := newConn(t, "copy_format=csv")
		_, err := conn.BulkImportFlow("tmp_lane", duckLaneDataflow(t, 3000))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "the arrow lane needs copy_method arrow_file or arrow_http (got copy_format csv)")
	})
}

// An Arrow import gets a default bound of bytes for each INSERT (SLING-780).
func TestDuckDbConnImportMaxBytes(t *testing.T) {
	t.Run("config", func(t *testing.T) {
		cases := []struct {
			props    []string
			format   dbio.FileType
			maxBytes int64
			maxRows  int64
		}{
			{format: dbio.FileTypeArrow, maxBytes: iop.DuckDbArrowImportMaxBytes, maxRows: 250000},
			{format: dbio.FileTypeCsv, maxRows: 250000},
			{props: []string{"file_max_rows=0", "file_max_bytes=0"}, format: dbio.FileTypeArrow},
			{props: []string{"file_max_rows=0", "file_max_bytes=1000"}, format: dbio.FileTypeArrow, maxBytes: 1000},
			{props: []string{"file_max_rows=0", "file_max_bytes=1000"}, format: dbio.FileTypeCsv, maxBytes: 1000},
			{props: []string{"file_max_rows=0"}, format: dbio.FileTypeArrow, maxBytes: iop.DuckDbArrowImportMaxBytes},
			{props: []string{"file_max_rows=5"}, format: dbio.FileTypeArrow, maxBytes: iop.DuckDbArrowImportMaxBytes, maxRows: 5},
		}
		for _, c := range cases {
			conn, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "x.duckdb"), c.props...)
			require.NoError(t, err)
			sc := conn.(*DuckDbConn).importConfig(c.format)
			assert.Equal(t, c.format, sc.Format, c.props)
			assert.Equal(t, c.maxBytes, sc.FileMaxBytes, c.props)
			assert.Equal(t, c.maxRows, sc.FileMaxRows, c.props)
		}
	})

	t.Run("import", func(t *testing.T) {
		defer func(v int64) { iop.DuckDbArrowImportMaxBytes = v }(iop.DuckDbArrowImportMaxBytes)
		iop.DuckDbArrowImportMaxBytes = 1 << 20

		conn, err := NewConn("duckdb://" + filepath.Join(t.TempDir(), "x.duckdb"))
		require.NoError(t, err)
		require.NoError(t, conn.Connect())
		defer conn.Close()
		_, err = conn.Exec("create table main.t (id bigint, name varchar)")
		require.NoError(t, err)

		const rows = 200000
		columns := iop.NewColumnsFromFields("id", "name")
		columns[0].Type = iop.BigIntType
		columns[1].Type = iop.StringType
		data := iop.NewDataset(columns)
		for i := 0; i < rows; i++ {
			data.Rows = append(data.Rows, []any{int64(i), "name-" + cast.ToString(i)})
		}
		df, err := iop.MakeDataFlow(data.Stream())
		require.NoError(t, err)

		count, err := conn.BulkImportFlow("main.t", df)
		require.NoError(t, err)
		assert.EqualValues(t, rows, count)

		res, err := conn.Query("select count(*) as cnt, count(distinct id) as ids from main.t")
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][0]))
		assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][1]))
	})
}

// TestDuckDbConnImportMethod loads with each Arrow copy_method, and checks that
// no temp file stays after a load or a failed INSERT (SLING-778).
func TestDuckDbConnImportMethod(t *testing.T) {
	defer func(v int64) { iop.DuckDbArrowImportMaxBytes = v }(iop.DuckDbArrowImportMaxBytes)
	iop.DuckDbArrowImportMaxBytes = 1 << 20

	const rows = 200000
	makeDf := func(t *testing.T) *iop.Dataflow {
		columns := iop.NewColumnsFromFields("id", "name")
		columns[0].Type = iop.BigIntType
		columns[1].Type = iop.StringType
		data := iop.NewDataset(columns)
		for i := 0; i < rows; i++ {
			name := any("name-" + cast.ToString(i))
			if i == rows-1 {
				name = nil // fails a not null column in the last part
			}
			data.Rows = append(data.Rows, []any{int64(i), name})
		}
		df, err := iop.MakeDataFlow(data.Stream())
		require.NoError(t, err)
		return df
	}

	for _, method := range []string{"", iop.DuckDbCopyArrowFile, iop.DuckDbCopyArrowHttp} {
		t.Run("method="+method, func(t *testing.T) {
			tempDir := t.TempDir()
			t.Setenv("SLING_TEMP_DIR", tempDir)
			conn, err := NewConn("duckdb://"+filepath.Join(t.TempDir(), "x.duckdb"), "copy_method="+method)
			require.NoError(t, err)
			require.NoError(t, conn.Connect())
			defer conn.Close()
			_, err = conn.Exec("create table main.t (id bigint, name varchar); create table main.t_nn (id bigint, name varchar not null)")
			require.NoError(t, err)

			tempFiles := func() []string {
				files, err := filepath.Glob(filepath.Join(tempDir, "duckdb-*"))
				require.NoError(t, err)
				return files
			}

			count, err := conn.BulkImportFlow("main.t", makeDf(t))
			require.NoError(t, err)
			assert.EqualValues(t, rows, count)
			res, err := conn.Query("select count(*) as cnt, count(distinct id) as ids from main.t")
			require.NoError(t, err)
			assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][0]))
			assert.EqualValues(t, rows, cast.ToInt64(res.Rows[0][1]))
			assert.Empty(t, tempFiles(), "after a load")

			_, err = conn.BulkImportFlow("main.t_nn", makeDf(t))
			require.Error(t, err)
			assert.Contains(t, strings.ToLower(err.Error()), "not null")
			assert.Empty(t, tempFiles(), "after a failed insert")
		})
	}
}

// duckTxCount gives the row count of a table, for the transaction tests.
func duckTxCount(t *testing.T, conn Connection, table string) int64 {
	t.Helper()
	data, err := conn.Query("select count(*) as cnt from " + table)
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	return cast.ToInt64(data.Rows[0][0])
}

// TestDuckDbConnTransaction checks the sidecar transactions (SLING-779).
// newDuckTxConn connects to a new DuckDB file, for the transaction tests.
func newDuckTxConn(t *testing.T, props ...string) Connection {
	path := filepath.Join(t.TempDir(), "x.duckdb")
	conn, err := NewConn("duckdb://"+path, append([]string{"instance=" + path}, props...)...)
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestDuckDbConnTransaction(t *testing.T) {
	conn := newDuckTxConn(t)
	ctx := context.Background()

	_, err := conn.Exec("create table main.t (id int); insert into main.t values (1), (2)")
	require.NoError(t, err)

	// rollback keeps the old rows
	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("insert into main.t values (3)")
	require.NoError(t, err)
	assert.EqualValues(t, 3, duckTxCount(t, conn, "main.t"))
	require.NoError(t, conn.Rollback())
	assert.EqualValues(t, 2, duckTxCount(t, conn, "main.t"))

	// drop, create and insert commit together
	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("drop table main.t; create table main.t (id int, v varchar); insert into main.t values (7, 'a'), (8, 'b'), (9, 'c')")
	require.NoError(t, err)
	require.NoError(t, conn.Commit())
	require.NoError(t, conn.Rollback(), "a rollback after the commit does nothing")
	assert.EqualValues(t, 3, duckTxCount(t, conn, "main.t"))

	// a statement after the commit runs in auto-commit mode
	_, err = conn.Exec("insert into main.t values (10, 'd')")
	require.NoError(t, err)
	require.NoError(t, conn.Rollback())
	assert.EqualValues(t, 4, duckTxCount(t, conn, "main.t"))

	// the process ends in the transaction: commit fails, nothing is kept
	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("delete from main.t")
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	err = conn.Commit()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "process ended before the commit")
	assert.EqualValues(t, 4, duckTxCount(t, conn, "main.t"))
	require.NoError(t, conn.Rollback())

	// a second connection object on the same session joins the transaction
	// and does not end it
	dc := conn.(*DuckDbConn)
	require.NoError(t, dc.BeginContext(ctx))
	otherConn, err := NewConn("duckdb://"+dc.GetProp("instance"), "instance="+dc.GetProp("instance"))
	require.NoError(t, err)
	other := otherConn.(*DuckDbConn)
	other.duck = dc.duck // as USE_POOL does
	require.NoError(t, other.BeginContext(ctx))
	assert.Zero(t, other.txID)
	_, err = conn.Exec("delete from main.t")
	require.NoError(t, err)
	require.NoError(t, other.Commit())
	require.NoError(t, dc.Rollback())
	assert.EqualValues(t, 4, duckTxCount(t, conn, "main.t"))
}

// TestDuckDbConnTransactionAbortedRollback checks that a rollback clears an
// aborted transaction, and that a commit of it fails (SLING-779).
func TestDuckDbConnTransactionAbortedRollback(t *testing.T) {
	conn := newDuckTxConn(t)
	dc := conn.(*DuckDbConn)
	ctx := context.Background()

	_, err := conn.Exec("create table main.t (id int check (id < 5)); insert into main.t values (1)")
	require.NoError(t, err)

	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("insert into main.t values (2)")
	require.NoError(t, err)
	_, err = conn.Exec("insert into main.t values (9)")
	require.Error(t, err)
	_, err = conn.Query("select 1 as a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Current transaction is aborted")

	require.NoError(t, conn.Rollback())
	assert.Zero(t, dc.txID)
	data, err := conn.Query("select 1 as a")
	require.NoError(t, err)
	assert.EqualValues(t, 1, cast.ToInt64(data.Rows[0][0]))
	assert.EqualValues(t, 1, duckTxCount(t, conn, "main.t"))

	// DuckDB rolls back an aborted transaction on COMMIT without an error
	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("insert into main.t values (3)")
	require.NoError(t, err)
	_, err = conn.Exec("insert into main.t values (9)")
	require.Error(t, err)
	err = conn.Commit()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Current transaction is aborted")
	assert.Zero(t, dc.txID)
	assert.EqualValues(t, 1, duckTxCount(t, conn, "main.t"))
}

// TestDuckDbConnTransactionImportFails loads a dataflow in parts. Without a
// transaction a failure leaves the parts before it in the table. In a
// transaction the rollback keeps the old rows only (SLING-779).
func TestDuckDbConnTransactionImportFails(t *testing.T) {
	defer func(v int64) { iop.DuckDbArrowImportMaxBytes = v }(iop.DuckDbArrowImportMaxBytes)
	iop.DuckDbArrowImportMaxBytes = 256 << 10

	const rows, failAt = 200000, 150000
	makeDf := func(t *testing.T, sourceFails bool) *iop.Dataflow {
		columns := iop.NewColumnsFromFields("id", "name")
		columns[0].Type = iop.BigIntType
		columns[1].Type = iop.StringType
		i := 0
		ds := iop.NewDatastreamIt(context.Background(), columns, func(it *iop.Iterator) bool {
			if i == failAt && sourceFails {
				it.Context.CaptureErr(g.Error("boom after %d rows", i))
				return false
			} else if i >= rows {
				return false
			}
			i++
			name := any("name-" + cast.ToString(i))
			if i == failAt && !sourceFails {
				name = nil // fails the not null column
			}
			it.Row = []any{int64(i), name}
			return true
		})
		require.NoError(t, ds.Start())
		df, err := iop.MakeDataFlow(ds)
		require.NoError(t, err)
		return df
	}

	for _, method := range []string{iop.DuckDbCopyArrowFile, iop.DuckDbCopyArrowHttp} {
		for _, sourceFails := range []bool{true, false} {
			name := g.F("method=%s/source_fails=%t", method, sourceFails)
			t.Run(name, func(t *testing.T) {
				conn := newDuckTxConn(t, "copy_method="+method)
				ctx := context.Background()

				_, err := conn.Exec("create table main.t (id bigint, name varchar not null); insert into main.t values (-1, 'old'), (-2, 'old')")
				require.NoError(t, err)

				// without a transaction, the parts before the failure stay
				_, err = conn.BulkImportFlow("main.t", makeDf(t, sourceFails))
				require.Error(t, err)
				partial := duckTxCount(t, conn, "main.t") - 2
				assert.Greater(t, partial, int64(0), "parts before the failure are loaded")
				_, err = conn.Exec("delete from main.t where id > 0")
				require.NoError(t, err)

				require.NoError(t, conn.BeginContext(ctx))
				_, err = conn.BulkImportFlow("main.t", makeDf(t, sourceFails))
				require.Error(t, err)
				require.NoError(t, conn.Rollback())

				data, err := conn.Query("select count(*) as cnt, max(name) as v from main.t")
				require.NoError(t, err)
				assert.EqualValues(t, 2, cast.ToInt64(data.Rows[0][0]))
				assert.Equal(t, "old", cast.ToString(data.Rows[0][1]))
			})
		}
	}
}

// TestDuckLakeConnTransaction checks that a full-refresh shape (drop, create,
// insert) in one transaction makes one DuckLake snapshot, and that a
// rollback makes none (SLING-779).
func TestDuckLakeConnTransaction(t *testing.T) {
	dir := t.TempDir()
	conn, err := NewConn("ducklake://",
		"catalog_conn_string="+filepath.Join(dir, "meta.ducklake"),
		"data_path="+filepath.Join(dir, "data")+"/",
	)
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()
	ctx := context.Background()

	snapshots := func() int64 {
		return duckTxCount(t, conn, "ducklake_snapshots('ducklake')")
	}

	_, err = conn.Exec("create table main.t (id int); insert into main.t values (1), (2)")
	require.NoError(t, err)

	before := snapshots()
	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("drop table main.t")
	require.NoError(t, err)
	table, err := ParseTableName("main.t", conn.GetType())
	require.NoError(t, err)
	exists, err := conn.TableExists(table)
	require.NoError(t, err)
	assert.False(t, exists, "the columns query sees the drop of the transaction")
	_, err = conn.Exec("create table main.t (id int, v varchar); insert into main.t values (7, 'a'), (8, 'b'), (9, 'c')")
	require.NoError(t, err)
	columns, err := conn.GetColumns("main.t")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "v"}, columns.Names())
	_, err = conn.Exec("insert into main.t values (10, 'd')")
	require.NoError(t, err)
	require.NoError(t, conn.Commit())
	assert.EqualValues(t, before+1, snapshots())
	assert.EqualValues(t, 4, duckTxCount(t, conn, "main.t"))

	before = snapshots()
	require.NoError(t, conn.BeginContext(ctx))
	_, err = conn.Exec("drop table main.t; create table main.t (id int); insert into main.t values (1)")
	require.NoError(t, err)
	require.NoError(t, conn.Rollback())
	assert.EqualValues(t, before, snapshots())
	assert.EqualValues(t, 4, duckTxCount(t, conn, "main.t"))
}

func TestSQLServerOrderByOffset(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		expected string
	}{
		{"plain", "select id from t order by id", "select id from t order by id offset 0 rows"},
		{"uppercase", "SELECT id FROM t ORDER BY id DESC", "SELECT id FROM t ORDER BY id DESC offset 0 rows"},
		{"semicolon", "select id from t order by id;  ", "select id from t order by id offset 0 rows"},
		{"line comment", "select id from t order by id -- sorted", "select id from t order by id offset 0 rows"},
		{"block comment", "select id from t order by id /* c */ ;", "select id from t order by id offset 0 rows"},
		{"multiline", "select id\nfrom t\norder by id\n", "select id\nfrom t\norder by id offset 0 rows"},
		{"over only", "select row_number() over (order by x) as rn from t", "select row_number() over (order by x) as rn from t"},
		{"over and order by", "select row_number() over (order by x) rn from t order by rn", "select row_number() over (order by x) rn from t order by rn offset 0 rows"},
		{"subquery only", "select * from (select top 5 * from t order by id) s", "select * from (select top 5 * from t order by id) s"},
		{"subquery and outer", "select * from (select * from t) s order by id", "select * from (select * from t) s order by id offset 0 rows"},
		{"top", "select top 5 id from t order by id", "select top 5 id from t order by id"},
		{"offset", "select id from t order by id offset 10 rows", "select id from t order by id offset 10 rows"},
		{"offset fetch", "select id from t order by id offset 10 rows fetch next 5 rows only", "select id from t order by id offset 10 rows fetch next 5 rows only"},
		{"for xml", "select id from t order by id for xml path('')", "select id from t order by id for xml path('')"},
		{"cte", "with cte as (select id from t) select id from cte order by id", "with cte as (select id from t) select id from cte order by id"},
		{"cte uppercase", "  WITH cte AS (select 1 as id) SELECT id FROM cte ORDER BY id", "  WITH cte AS (select 1 as id) SELECT id FROM cte ORDER BY id"},
		{"string literal", "select 'order by x' as a from t", "select 'order by x' as a from t"},
		{"string escape", "select 'it''s order by' as a from t", "select 'it''s order by' as a from t"},
		{"unicode string", "select N'order by' as a from t", "select N'order by' as a from t"},
		{"bracket identifier", "select [order by] from t", "select [order by] from t"},
		{"quoted identifier", `select "order by" from t`, `select "order by" from t`},
		{"order by after string", "select 'a;' as a from t order by a", "select 'a;' as a from t order by a offset 0 rows"},
		{"top in string", "select 'top' as a from t order by a", "select 'top' as a from t order by a offset 0 rows"},
		{"order by in comment", "select id from t -- order by id\n", "select id from t -- order by id\n"},
		{"union", "select id from a union all select id from b order by id", "select id from a union all select id from b order by id offset 0 rows"},
		{"option", "select id from t order by id option (recompile)", "select id from t order by id offset 0 rows option (recompile)"},
		{"option semicolon", "select id from t order by id OPTION (maxdop 1);", "select id from t order by id offset 0 rows OPTION (maxdop 1)"},
		{"no order by", "select id from t where id > 1", "select id from t where id > 1"},
		{"empty", "", ""},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.expected, sqlServerOrderByOffset(c.input))
		})
	}
}

// childCounter is a parent context that counts the live child contexts
// that register on it through AfterFunc.
type childCounter struct {
	context.Context
	done chan struct{}
	live atomic.Int64
}

func (c *childCounter) Done() <-chan struct{} { return c.done }

func (c *childCounter) AfterFunc(func()) func() bool {
	c.live.Add(1)
	var stopped atomic.Bool
	return func() bool {
		if stopped.CompareAndSwap(false, true) {
			c.live.Add(-1)
			return true
		}
		return false
	}
}

// QueryContext must cancel the contexts of its queries, so a long-lived
// parent context does not keep them as children.
func TestQueryContextCancelsChildren(t *testing.T) {
	conn, err := NewConn("sqlite://" + filepath.Join(t.TempDir(), "q.db"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	parent := &childCounter{Context: context.Background(), done: make(chan struct{})}
	for i := 0; i < 500; i++ {
		data, err := conn.QueryContext(parent, "select 1")
		require.NoError(t, err)
		require.Len(t, data.Rows, 1)
	}
	assert.Zero(t, parent.live.Load())
}

// A Databricks DDL statement gives one column "Result" and no rows.
func TestQueryContextMultiStatementColumns(t *testing.T) {
	conn, err := NewConn("sqlite://" + filepath.Join(t.TempDir(), "m.db"))
	require.NoError(t, err)
	require.NoError(t, conn.Connect())
	defer conn.Close()

	data, err := conn.Query("select 1 as result where 1 = 0; select 1 as a, 2 as b; select 3 as result where 1 = 0")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, data.Columns.Names())
	assert.Len(t, data.Rows, 1)

	data, err = conn.Query("select 1 as a; select 2 as a")
	require.NoError(t, err)
	assert.Len(t, data.Rows, 2)

	_, err = conn.Query("select 1 as a, 2 as b; select 3 as c")
	assert.ErrorContains(t, err, "different number of columns")
}

func TestSQLColumnsODBCTextAsNumeric(t *testing.T) {
	newConn := func(connType dbio.Type) Connection {
		bc := &BaseConn{Type: connType}
		var inst Connection = bc
		bc.instance = &inst
		return bc
	}
	fetched := &iop.Column{Name: "n38", Type: iop.DecimalType, DbType: "NUMERIC(38,4)", DbPrecision: 38, DbScale: 4}
	colTypes := []ColumnType{{Name: "n38", DatabaseTypeName: "VARCHAR", Length: 47, FetchedColumn: fetched}}

	t.Run("odbc uses fetched decimal", func(t *testing.T) {
		col := SQLColumns(colTypes, newConn(dbio.TypeDbODBC))[0]
		assert.Equal(t, iop.DecimalType, col.Type)
		assert.Equal(t, 38, col.DbPrecision)
		assert.Equal(t, 4, col.DbScale)
		assert.Equal(t, 0, col.Stats.MaxLen)
		assert.True(t, col.Sourced)
	})

	t.Run("odbc keeps text when fetched type is text", func(t *testing.T) {
		fetchedText := &iop.Column{Name: "n38", Type: iop.StringType}
		cts := []ColumnType{{Name: "n38", DatabaseTypeName: "VARCHAR", Length: 47, FetchedColumn: fetchedText}}
		col := SQLColumns(cts, newConn(dbio.TypeDbODBC))[0]
		assert.True(t, col.IsString())
		assert.Equal(t, 47, col.Stats.MaxLen)
	})

	t.Run("non-odbc is unchanged", func(t *testing.T) {
		col := SQLColumns(colTypes, newConn(dbio.TypeDbPostgres))[0]
		assert.True(t, col.IsString())
		assert.Equal(t, 47, col.Stats.MaxLen)
	})
}

func TestODBCTemplateTypeDetect(t *testing.T) {
	cases := []struct {
		name  string
		props map[string]string
		want  dbio.Type
	}{
		{
			name:  "firebird driver",
			props: map[string]string{"conn_string": "Driver={Firebird/InterBase(r) driver};Dbname=mpc.lan/3050:/var/lib/firebird/data/mirror.fdb;Uid=SYSDBA"},
			want:  dbio.Type("firebird"),
		},
		{
			name:  "sqlserver driver wins over database name",
			props: map[string]string{"conn_string": "Driver={ODBC Driver 18 for SQL Server};Server=x;Database=firebird_copy"},
			want:  dbio.TypeDbSQLServer,
		},
		{
			name:  "dsn only",
			props: map[string]string{"conn_string": "DSN=mydsn"},
			want:  dbio.TypeDbODBC,
		},
		{
			name:  "explicit template",
			props: map[string]string{"conn_template": "Firebird"},
			want:  dbio.Type("firebird"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn := &ODBCConn{}
			conn.BaseConn.context = g.NewContext(context.Background())
			for k, v := range tc.props {
				conn.SetProp(k, v)
			}
			assert.Equal(t, tc.want, conn.GetODBCTemplateType())
		})
	}
}

// SQL Anywhere through ODBC with the sqlserver template rejects
// "order by ... offset 0 rows" (native error -131).
func TestODBCSQLServerTemplateOrderByOffset(t *testing.T) {
	query := "SELECT WRK_PK AS k1, WRK_CPK AS k2\nFROM ecrs.Worksheets ORDER BY WRK_PK, WRK_CPK"

	cases := []struct {
		name       string
		props      map[string]string
		wantOffset bool
	}{
		{
			name:  "sql anywhere driver",
			props: map[string]string{"conn_template": "sqlserver", "conn_string": "Driver={SQL Anywhere 17};Host=ecrs:2638;DatabaseName=ecrs"},
		},
		{
			name:  "dsn only",
			props: map[string]string{"conn_template": "sqlserver", "conn_string": "DSN=ecrs_hq"},
		},
		{
			name:       "microsoft driver",
			props:      map[string]string{"conn_string": "Driver={ODBC Driver 18 for SQL Server};Server=x;Database=db"},
			wantOffset: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn := &ODBCConn{}
			conn.BaseConn.context = g.NewContext(context.Background())
			for k, v := range tc.props {
				conn.SetProp(k, v)
			}
			conn.templateType = conn.GetODBCTemplateType()
			require.Equal(t, dbio.TypeDbSQLServer, conn.GetType())
			require.NoError(t, conn.LoadTemplates())

			table, err := ParseConnTableName(query, conn)
			require.NoError(t, err)

			// as GetSQLColumns and ReadFromDB wrap the custom SQL
			for _, opts := range []SelectOptions{{Limit: g.Ptr(0)}, {Fields: []string{"k1"}}} {
				sql := table.Select(opts)
				assert.Equal(t, tc.wantOffset, strings.Contains(sql, "offset 0 rows"), sql)
			}
		})
	}

	// the cached sqlserver template stays unchanged for native connections
	tpl, err := dbio.TypeDbSQLServer.Template()
	require.NoError(t, err)
	assert.Empty(t, tpl.Variable["skip_order_by_offset"])
}

func TestLakeMaintenanceValidate(t *testing.T) {
	var nilOpts *LakeMaintenance
	assert.NoError(t, nilOpts.Validate())
	assert.False(t, nilOpts.Enabled())

	assert.ErrorContains(t, (&LakeMaintenance{MinFiles: g.Ptr(0)}).Validate(), "min_files must be >= 1")
	assert.ErrorContains(t, (&LakeMaintenance{ExpireSnapshots: g.Ptr("7x")}).Validate(), "could not parse expire_snapshots")
	assert.ErrorContains(t, (&LakeMaintenance{ExpireSnapshots: g.Ptr("0s")}).Validate(), "expire_snapshots must be > 0")
	assert.ErrorContains(t, (&LakeMaintenance{CleanupFiles: g.Ptr("1x")}).Validate(), "could not parse cleanup_files")
	assert.NoError(t, (&LakeMaintenance{CleanupFiles: g.Ptr("0s")}).Validate())

	assert.False(t, (&LakeMaintenance{Compact: g.Ptr(false)}).Enabled())
	assert.True(t, (&LakeMaintenance{Compact: g.Ptr(true)}).Enabled())
	assert.True(t, (&LakeMaintenance{CleanupFiles: g.Ptr("0s")}).Enabled())
	assert.Equal(t, LakeMaintenanceMinFilesDefault, nilOpts.MinFilesOrDefault())
	assert.Equal(t, 4, (&LakeMaintenance{MinFiles: g.Ptr(4)}).MinFilesOrDefault())
}

func TestLakeMaintenanceDurations(t *testing.T) {
	m := &LakeMaintenance{ExpireSnapshots: g.Ptr("7d"), CleanupFiles: g.Ptr("0s")}
	d, ok, err := m.ExpireAfter()
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, 168*time.Hour, d)

	d, ok, err = m.CleanupAfter()
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, time.Duration(0), d)

	for in, want := range map[string]time.Duration{"36h": 36 * time.Hour, "90m": 90 * time.Minute, "2w": 336 * time.Hour} {
		d, ok, err = (&LakeMaintenance{ExpireSnapshots: g.Ptr(in)}).ExpireAfter()
		assert.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, want, d, in)
	}

	_, ok, err = (&LakeMaintenance{}).ExpireAfter()
	assert.NoError(t, err)
	assert.False(t, ok)
}

func TestDuckLakeConnMaintenanceSQL(t *testing.T) {
	conn := &DuckLakeConn{}
	conn.Database = "ducklake"
	table := Table{Schema: "main", Name: "orders"}

	names := func(opts LakeMaintenance) (names []string, sqls []string) {
		steps, err := conn.maintenanceSQL(table, opts)
		require.NoError(t, err)
		for _, step := range steps {
			names = append(names, step.Name)
			sqls = append(sqls, step.SQL)
		}
		return
	}

	compact := LakeMaintenance{Compact: g.Ptr(true)}
	got, sqls := names(compact)
	assert.Equal(t, []string{"flush_inlined_data", "rewrite_data_files", "merge_adjacent_files"}, got)
	assert.Contains(t, sqls[1], "delete_threshold => 0.0")

	all := LakeMaintenance{Compact: g.Ptr(true), ExpireSnapshots: g.Ptr("7d"), CleanupFiles: g.Ptr("1h")}
	got, sqls = names(all)
	assert.Equal(t, []string{"flush_inlined_data", "rewrite_data_files", "merge_adjacent_files", "expire_snapshots", "cleanup_old_files"}, got)
	assert.Contains(t, sqls[3], "to_seconds(604800)")
	assert.Contains(t, sqls[4], "to_seconds(3600)")

	all.CleanupFiles = g.Ptr("0s")
	_, sqls = names(all)
	assert.Contains(t, sqls[4], "cleanup_all => true")

	for _, sql := range sqls {
		assert.True(t, strings.HasPrefix(sql, "select * from ducklake_"), sql)
		assert.Contains(t, sql, "'ducklake'")
		assert.NotContains(t, sql, "{")
	}
	assert.Contains(t, sqls[0], "schema_name => 'main'")
	assert.Contains(t, sqls[1], "schema => 'main'")

	// expire and cleanup only: no compaction steps
	got, _ = names(LakeMaintenance{ExpireSnapshots: g.Ptr("1d")})
	assert.Equal(t, []string{"expire_snapshots"}, got)

	count := conn.lakeSQL("lake_file_count", table, 0)
	assert.Contains(t, count, "ducklake_list_files('ducklake', 'orders', schema => 'main')")

	// inlined batches count as small units
	tables := conn.lakeSQL("lake_inlined_tables", table, 0)
	assert.Contains(t, tables, "__ducklake_metadata_ducklake.ducklake_inlined_data_tables")
	assert.Contains(t, tables, "s.schema_name = 'main' and ti.table_name = 'orders'")
	assert.NotContains(t, tables, "{")

	commits := conn.lakeSQL("lake_inlined_commits", table, 0, "inlined_table", "ducklake_inlined_data_3_1", "col_prefix", "")
	assert.Contains(t, commits, `__ducklake_metadata_ducklake."ducklake_inlined_data_3_1"`)
	assert.Contains(t, commits, "count(distinct begin_snapshot)")
	assert.NotContains(t, commits, "{")

	commits = conn.lakeSQL("lake_inlined_commits", table, 0, "inlined_table", "ducklake_inlined_data_3_1", "col_prefix", "_ducklake_")
	assert.Contains(t, commits, "count(distinct _ducklake_begin_snapshot)")
	assert.Contains(t, commits, "where _ducklake_end_snapshot is null")
}

func TestIcebergMaintenanceFileCount(t *testing.T) {
	assert.Equal(t, 0, icebergFileCount(nil))
	assert.Equal(t, 0, icebergFileCount(&icetable.Snapshot{}))

	snap := &icetable.Snapshot{Summary: &icetable.Summary{
		Operation:  icetable.OpAppend,
		Properties: iceberg.Properties{"total-data-files": "7", "total-delete-files": "3"},
	}}
	assert.Equal(t, 10, icebergFileCount(snap))

	snap.Summary.Properties = iceberg.Properties{"total-data-files": "2"}
	assert.Equal(t, 2, icebergFileCount(snap))
}

func TestIcebergMaintenanceSkipsS3Tables(t *testing.T) {
	conn := &IcebergConn{CatalogType: dbio.IcebergCatalogTypeREST}
	conn.Warehouse = "arn:aws:s3tables:us-east-1:123456789012:bucket/lake"

	// no catalog is set: any catalog call would panic
	res, err := conn.MaintainLake(context.Background(), Table{Schema: "main", Name: "orders"}, LakeMaintenance{Compact: g.Ptr(true)})
	require.NoError(t, err)
	assert.Equal(t, "S3 Tables manages compaction and snapshot expiry", res.Skipped)

	count, err := conn.LakeFileCount(Table{Schema: "main", Name: "orders"})
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

func TestIcebergMaintenanceExpiryKeepsRefs(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	meta, err := icetable.NewMetadata(schema, iceberg.UnpartitionedSpec, icetable.UnsortedSortOrder,
		"file:///tmp/sling-maintenance-test", iceberg.Properties{icetable.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	// five snapshots from 50s to 10s old. The builder refuses older ones.
	builder, err := icetable.MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	now := time.Now().UnixMilli()
	var parent *int64
	for i := int64(1); i <= 5; i++ {
		snap := &icetable.Snapshot{
			SnapshotID:       i,
			ParentSnapshotID: parent,
			SequenceNumber:   i,
			TimestampMs:      now - (6-i)*10_000,
			ManifestList:     g.F("file:///tmp/sling-maintenance-test/snap-%d.avro", i),
			Summary:          &icetable.Summary{Operation: icetable.OpAppend},
		}
		require.NoError(t, builder.AddSnapshot(snap))
		parent = g.Ptr(i)
	}
	require.NoError(t, builder.SetSnapshotRef(icetable.MainBranch, 5, icetable.BranchRef))
	require.NoError(t, builder.SetSnapshotRef("audit", 1, icetable.TagRef))
	require.NoError(t, builder.SetSnapshotRef("dev", 2, icetable.BranchRef))
	meta, err = builder.Build()
	require.NoError(t, err)

	fsF := func(ctx context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	tbl := icetable.New(icetable.Identifier{"main", "orders"}, meta, "file:///tmp/sling-maintenance-test/metadata/v1.json", fsF, nil)

	tx, err := icebergExpiryTx(tbl, nil, 15*time.Second, false)
	require.NoError(t, err)
	staged, err := tx.StagedTable()
	require.NoError(t, err)

	// the old tag and branch stay, the old snapshots of main go
	refs := map[string]int64{}
	for name, ref := range staged.Metadata().Refs() {
		refs[name] = ref.SnapshotID
	}
	assert.Equal(t, map[string]int64{icetable.MainBranch: 5, "audit": 1, "dev": 2}, refs)

	var kept []int64
	for _, snap := range staged.Metadata().Snapshots() {
		kept = append(kept, snap.SnapshotID)
	}
	assert.ElementsMatch(t, []int64{1, 2, 5}, kept)

	// the age is set on the copy only: the original table keeps its properties
	assert.Empty(t, tbl.Properties()[icetable.MaxSnapshotAgeMsKey])
}

// icebergStubCatalog serves one loaded table; the other methods are not used.
type icebergStubCatalog struct {
	icecatalog.Catalog
	tbl *icetable.Table
}

func (c *icebergStubCatalog) LoadTable(context.Context, icetable.Identifier) (*icetable.Table, error) {
	return c.tbl, nil
}

func TestIcebergEmptyTableNoSnapshot(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	meta, err := icetable.NewMetadata(schema, iceberg.UnpartitionedSpec, icetable.UnsortedSortOrder,
		"file:///tmp/sling-empty-test", iceberg.Properties{icetable.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	fsF := func(ctx context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	tbl := icetable.New(icetable.Identifier{"main", "orders"}, meta, "file:///tmp/sling-empty-test/metadata/v1.json", fsF, nil)
	require.Nil(t, tbl.CurrentSnapshot())

	conn := newTestIcebergConn(t)
	conn.Catalog = &icebergStubCatalog{tbl: tbl}
	conn.SetProp("connected", "true")
	table := Table{Schema: "main", Name: "orders"}

	files, err := conn.GetDataFiles(table)
	require.NoError(t, err)
	assert.Empty(t, files)

	count, err := conn.GetCount(table.FullName())
	require.NoError(t, err)
	assert.Equal(t, int64(0), count)

	value, _, err := conn.GetMaxValue(table, "id")
	require.NoError(t, err)
	assert.Nil(t, value)
}

// fakeGlueServer answers the AWS Glue JSON 1.1 API from memory.
type fakeGlueServer struct {
	mu      sync.Mutex
	dbs     map[string]map[string]any
	tables  map[string]map[string]any // "db.name" -> table input
	version int
}

func (f *fakeGlueServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AWSGlue.")
	body, _ := io.ReadAll(r.Body)
	in := map[string]any{}
	_ = json.Unmarshal(body, &in)

	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	fail := func(errType string) {
		w.Header().Set("X-Amzn-ErrorType", errType)
		w.WriteHeader(http.StatusBadRequest)
		reply(map[string]any{"__type": errType, "Message": errType})
	}
	key := func(db, name any) string { return cast.ToString(db) + "." + cast.ToString(name) }

	switch op {
	case "GetDatabase":
		db, ok := f.dbs[cast.ToString(in["Name"])]
		if !ok {
			fail("EntityNotFoundException")
			return
		}
		reply(map[string]any{"Database": db})
	case "CreateDatabase":
		input, _ := in["DatabaseInput"].(map[string]any)
		f.dbs[cast.ToString(input["Name"])] = input
		reply(map[string]any{})
	case "CreateTable", "UpdateTable":
		input, _ := in["TableInput"].(map[string]any)
		f.version++
		input["DatabaseName"] = in["DatabaseName"]
		input["VersionId"] = strconv.Itoa(f.version)
		input["CreateTime"] = float64(time.Now().Unix())
		f.tables[key(in["DatabaseName"], input["Name"])] = input
		reply(map[string]any{})
	case "GetTable":
		tbl, ok := f.tables[key(in["DatabaseName"], in["Name"])]
		if !ok {
			fail("EntityNotFoundException")
			return
		}
		reply(map[string]any{"Table": tbl})
	case "GetTables":
		list := []any{}
		for k, tbl := range f.tables {
			if strings.HasPrefix(k, cast.ToString(in["DatabaseName"])+".") {
				list = append(list, tbl)
			}
		}
		reply(map[string]any{"TableList": list})
	case "DeleteTable":
		delete(f.tables, key(in["DatabaseName"], in["Name"]))
		reply(map[string]any{})
	default:
		fail("InvalidInputException")
	}
}

func (f *fakeGlueServer) setTableParam(db, name, key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	params, _ := f.tables[db+"."+name]["Parameters"].(map[string]any)
	params[key] = value
}

func (f *fakeGlueServer) tableParam(db, name, key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	params, _ := f.tables[db+"."+name]["Parameters"].(map[string]any)
	return cast.ToString(params[key])
}

// newFakeGlueIcebergConn connects an Iceberg Glue connection to a fake Glue server.
func newFakeGlueIcebergConn(t *testing.T) (*IcebergConn, *fakeGlueServer) {
	t.Helper()
	fake := &fakeGlueServer{dbs: map[string]map[string]any{}, tables: map[string]map[string]any{}}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_GLUE", srv.URL)

	c, err := NewConn("iceberg://",
		"catalog_type=glue",
		"glue_warehouse=file://"+t.TempDir(),
		"s3_region=us-east-1",
		"s3_access_key_id=key",
		"s3_secret_access_key=secret",
	)
	require.NoError(t, err)
	require.NoError(t, c.Connect())
	t.Cleanup(func() { c.Close() })
	return c.(*IcebergConn), fake
}

func icebergGlueTestColumns() iop.Columns {
	cols := iop.NewColumnsFromFields("id", "name", "amount")
	cols[0].Type = iop.BigIntType
	cols[0].SetMetadata(iop.ColMetaIsPrimaryKey.String(), "true")
	cols[1].Type = iop.StringType
	cols[2].Type = iop.DecimalType
	cols[2].DbPrecision, cols[2].DbScale = 24, 6
	return cols
}

func icebergGlueTestStream(cols iop.Columns, rows ...[]any) *iop.Datastream {
	data := iop.NewDataset(cols)
	data.Rows = rows
	return data.Stream()
}

func icebergReadAll(t *testing.T, conn *IcebergConn, schema, name string) iop.Dataset {
	t.Helper()
	ds, err := conn.StreamRowsContext(context.Background(), "select * from "+schema+"."+name,
		map[string]any{"table_schema": schema, "table_name": name})
	require.NoError(t, err)
	data, err := ds.Collect(0)
	require.NoError(t, err)
	return data
}

func TestIcebergGlueLowercaseTableType(t *testing.T) {
	conn, fake := newFakeGlueIcebergConn(t)
	cols := icebergGlueTestColumns()

	require.NoError(t, conn.CreateTable("db.t", cols, ""))
	_, err := conn.BulkImportStream("db.t", icebergGlueTestStream(cols,
		[]any{int64(1), "a", "1.5"}, []any{int64(2), "b", "2.5"}, []any{int64(3), "c", "3.5"}))
	require.NoError(t, err)
	assert.Equal(t, "ICEBERG", fake.tableParam("db", "t", "table_type"))

	// DuckDB writes the marker in lowercase
	fake.setTableParam("db", "t", "table_type", "iceberg")

	exists, err := conn.TableExists(Table{Schema: "db", Name: "t"})
	require.NoError(t, err)
	assert.True(t, exists)

	got, err := conn.GetColumns("db.t")
	require.NoError(t, err)
	assert.Len(t, got, 3)

	_, err = conn.MergeStream("db.t", icebergGlueTestStream(cols,
		[]any{int64(2), "b2", "20.5"}, []any{int64(4), "d", "4.5"}),
		IcebergMergeOptions{PKFields: []string{"id"}})
	require.NoError(t, err)
	assert.Equal(t, "ICEBERG", fake.tableParam("db", "t", "table_type"))

	data := icebergReadAll(t, conn, "db", "t")
	names := map[int64]string{}
	for _, row := range data.Rows {
		names[cast.ToInt64(row[0])] = cast.ToString(row[1])
	}
	assert.Equal(t, map[int64]string{1: "a", 2: "b2", 3: "c", 4: "d"}, names)
}

func TestIcebergBulkImportDecimalWider(t *testing.T) {
	conn, _ := newFakeGlueIcebergConn(t)

	// the table column is wider (24,6) than the stream column (4,2)
	cols := iop.NewColumnsFromFields("id", "amount")
	cols[0].Type = iop.BigIntType
	cols[1].Type = iop.DecimalType
	cols[1].DbPrecision, cols[1].DbScale = 24, 6
	require.NoError(t, conn.CreateTable("db.d", cols, ""))

	streamCols := iop.NewColumnsFromFields("id", "amount")
	streamCols[0].Type = iop.BigIntType
	streamCols[1].Type = iop.DecimalType
	streamCols[1].DbPrecision, streamCols[1].DbScale = 4, 2
	_, err := conn.BulkImportStream("db.d", icebergGlueTestStream(streamCols,
		[]any{int64(1), "3.5"}, []any{int64(2), "20.25"}))
	require.NoError(t, err)

	data := icebergReadAll(t, conn, "db", "d")
	require.Len(t, data.Rows, 2)
}

func TestIcebergArrowWriteSchemaUsesTableTypes(t *testing.T) {
	conn := newTestIcebergConn(t)

	cols := iop.NewColumnsFromFields("amount", "id", "extra")
	cols[0].Type = iop.DecimalType
	cols[0].DbPrecision, cols[0].DbScale = 3, 1
	cols[1].Type = iop.BigIntType
	cols[1].SetMetadata(iop.ColMetaIsPrimaryKey.String(), "true")
	cols[2].Type = iop.StringType

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "amount", Type: iceberg.DecimalTypeOf(24, 6)},
	)

	sc, err := conn.arrowWriteSchema(cols, iceSchema)
	require.NoError(t, err)
	require.Equal(t, 3, sc.NumFields())

	fieldID := func(f arrow.Field) string {
		v, _ := f.Metadata.GetValue(icetable.ArrowParquetFieldIDKey)
		return v
	}
	assert.Equal(t, "amount", sc.Field(0).Name)
	assert.True(t, arrow.TypeEqual(&arrow.Decimal128Type{Precision: 24, Scale: 6}, sc.Field(0).Type))
	assert.Equal(t, "2", fieldID(sc.Field(0)))

	assert.Equal(t, "id", sc.Field(1).Name)
	assert.Equal(t, arrow.INT64, sc.Field(1).Type.ID())
	assert.False(t, sc.Field(1).Nullable)
	assert.Equal(t, "1", fieldID(sc.Field(1)))

	assert.Equal(t, "extra", sc.Field(2).Name)
	assert.Equal(t, conn.icebergArrowSchema(cols).Field(2).Type, sc.Field(2).Type)
	assert.Empty(t, fieldID(sc.Field(2)))

	// no table schema: the stream schema
	sc, err = conn.arrowWriteSchema(cols, nil)
	require.NoError(t, err)
	assert.True(t, sc.Equal(conn.icebergArrowSchema(cols)))
}

func TestIcebergMissingColumns(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)

	cols := iop.NewColumnsFromFields("id", "NAME", "notes", "_sling_synced_at")
	assert.Equal(t, []string{"notes", "_sling_synced_at"}, icebergMissingColumns(schema, cols).Names())
	assert.Empty(t, icebergMissingColumns(schema, cols[:2]))
	assert.Nil(t, icebergMissingColumns(nil, cols))
}

func TestIcebergColumnsInSchemaDropped(t *testing.T) {
	conn := newTestIcebergConn(t)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)

	kept, dropped := conn.columnsInSchema(iop.NewColumnsFromFields("id", "name", "notes"), schema)
	assert.Equal(t, []string{"id", "name"}, kept.Names())
	assert.Equal(t, []string{"notes"}, dropped)

	// no matching column: keep all, as before
	kept, dropped = conn.columnsInSchema(iop.NewColumnsFromFields("a", "b"), schema)
	assert.Equal(t, []string{"a", "b"}, kept.Names())
	assert.Nil(t, dropped)

	kept, dropped = conn.columnsInSchema(iop.NewColumnsFromFields("a"), nil)
	assert.Equal(t, []string{"a"}, kept.Names())
	assert.Nil(t, dropped)
}

func TestIcebergAddMissingColumns(t *testing.T) {
	conn, _ := newFakeGlueIcebergConn(t)
	conn.SetProp("connected", "true")
	tbl := Table{Schema: "db", Name: "addcol"}

	cols := icebergGlueTestColumns()[:2]
	require.NoError(t, conn.CreateTable(tbl.FullName(), cols, ""))

	newCols := append(iop.Columns{}, cols...)
	newCols = append(newCols, iop.Column{Name: "notes", Type: iop.StringType})
	newCols = append(newCols, iop.Column{Name: "priority", Type: iop.IntegerType, Constraint: &iop.ColumnConstraint{Expression: "not null"}})

	ok, err := conn.AddMissingColumns(tbl, newCols)
	require.NoError(t, err)
	assert.True(t, ok)

	loaded, err := conn.Catalog.LoadTable(context.Background(), icetable.Identifier{"db", "addcol"})
	require.NoError(t, err)
	schema := loaded.Schema()
	require.Equal(t, 4, len(schema.Fields()))

	notes, found := schema.FindFieldByName("notes")
	require.True(t, found)
	assert.Equal(t, iceberg.PrimitiveTypes.String, notes.Type)
	assert.False(t, notes.Required)

	priority, found := schema.FindFieldByName("priority")
	require.True(t, found)
	assert.Equal(t, iceberg.PrimitiveTypes.Int32, priority.Type)
	assert.False(t, priority.Required)
	assert.Greater(t, priority.ID, notes.ID)

	idField, _ := schema.FindFieldByName("id")
	assert.Equal(t, []int{idField.ID}, schema.IdentifierFieldIDs)

	// a second call changes nothing
	schemaID := schema.ID
	ok, err = conn.AddMissingColumns(tbl, newCols)
	require.NoError(t, err)
	assert.False(t, ok)
	loaded, err = conn.Catalog.LoadTable(context.Background(), icetable.Identifier{"db", "addcol"})
	require.NoError(t, err)
	assert.Equal(t, schemaID, loaded.Schema().ID)
}

func TestIcebergMergeWritesNewColumn(t *testing.T) {
	conn, _ := newFakeGlueIcebergConn(t)
	conn.SetProp("connected", "true")
	tbl := Table{Schema: "db", Name: "newcol"}
	opts := IcebergMergeOptions{PKFields: []string{"id"}}

	cols := icebergGlueTestColumns()[:2]
	require.NoError(t, conn.CreateTable(tbl.FullName(), cols, ""))
	_, err := conn.MergeStream(tbl.FullName(), icebergGlueTestStream(cols,
		[]any{int64(1), "a"}, []any{int64(2), "b"}), opts)
	require.NoError(t, err)

	newCols := append(iop.Columns{}, cols...)
	newCols = append(newCols, iop.Column{Name: "notes", Type: iop.StringType})
	ok, err := conn.AddMissingColumns(tbl, newCols)
	require.NoError(t, err)
	require.True(t, ok)

	_, err = conn.MergeStream(tbl.FullName(), icebergGlueTestStream(newCols,
		[]any{int64(2), "b", "note-2"}, []any{int64(3), "c", "note-3"}), opts)
	require.NoError(t, err)

	data := icebergReadAll(t, conn, "db", "newcol")
	require.Equal(t, []string{"id", "name", "notes"}, data.Columns.Names())
	notes := map[int64]any{}
	for _, row := range data.Rows {
		notes[cast.ToInt64(row[0])] = row[2]
	}
	require.Len(t, notes, 3)
	assert.Nil(t, notes[1])
	assert.Equal(t, "note-2", notes[2])
	assert.Equal(t, "note-3", notes[3])
}

func TestIcebergReadManifestListWithoutFormatVersion(t *testing.T) {
	snapID := int64(100)
	dataMf := iceberg.NewManifestFile(2, "s3://b/data.avro", 1000, 0, snapID).
		SequenceNum(1, 1).Content(iceberg.ManifestContentData).AddedFiles(1).AddedRows(3).Build()
	delMf := iceberg.NewManifestFile(2, "s3://b/delete.avro", 500, 0, snapID).
		SequenceNum(2, 2).Content(iceberg.ManifestContentDeletes).AddedFiles(1).AddedRows(1).Build()

	var v2 bytes.Buffer
	seq := int64(2)
	require.NoError(t, iceberg.WriteManifestList(2, &v2, snapID, nil, &seq, 0, []iceberg.ManifestFile{dataMf, delMf}))

	// copy the file without the format-version key: the DuckDB form
	rd, err := goavro.NewOCFReader(bytes.NewReader(v2.Bytes()))
	require.NoError(t, err)
	var records []any
	for rd.Scan() {
		rec, err := rd.Read()
		require.NoError(t, err)
		records = append(records, rec)
	}
	require.NoError(t, rd.Err())

	var duck bytes.Buffer
	wr, err := goavro.NewOCFWriter(goavro.OCFConfig{W: &duck, Schema: rd.Codec().Schema()})
	require.NoError(t, err)
	require.NoError(t, wr.Append(records))

	got, err := iceberg.ReadManifestList(bytes.NewReader(duck.Bytes()))
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, iceberg.ManifestContentData, got[0].ManifestContent())
	assert.Equal(t, iceberg.ManifestContentDeletes, got[1].ManifestContent())
	assert.Equal(t, int64(2), got[1].SequenceNum())
}
