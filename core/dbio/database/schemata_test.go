package database

import (
	"strings"
	"testing"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
)

func TestParseTableName(t *testing.T) {
	/*
		schema.table
		"ScheMa".table
		"ScheMa Name".table
		schema."Table Name"
		"ScheMa Name"."Table Name"
	*/
	type testCase struct {
		input   string
		dialect dbio.Type
		output  Table
	}
	cases := []testCase{
		{
			input:   `schema.table`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Schema: "SCHEMA", Name: "TABLE"},
		},
		{
			input:   `schema.*`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Schema: "SCHEMA", Name: "*"},
		},
		{
			input:   `*`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Name: "*"},
		},
		{
			input:   `"ScheMa".table`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Schema: "ScheMa", Name: "TABLE"},
		},
		{
			input:   `"ScheMa Name".table`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Schema: "ScheMa Name", Name: "TABLE"},
		},
		{
			input:   "`db-4`.table",
			dialect: dbio.TypeDbMySQL,
			output:  Table{Schema: "db-4", Name: "table"},
		},
		{
			input:   "DB-4.table",
			dialect: dbio.TypeDbMySQL,
			output:  Table{Schema: "DB-4", Name: "table"},
		},
		{
			input:   "`DB-4`.table",
			dialect: dbio.TypeDbMySQL,
			output:  Table{Schema: "DB-4", Name: "table"},
		},
		{
			input:   "schema.`Table Name`",
			dialect: dbio.TypeDbMySQL,
			output:  Table{Schema: "schema", Name: "Table Name"},
		},
		{
			input:   `"ScheMa Name"."Table Name"`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Schema: "ScheMa Name", Name: "Table Name"},
		},
		{
			input:   `ScheMa-Name."Table Name"`,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{Schema: "ScheMa-Name", Name: "Table Name"},
		},
		{
			input:   `select 1 from table `,
			dialect: dbio.TypeDbSnowflake,
			output:  Table{SQL: `select 1 from table`},
		},
	}

	for _, c := range cases {
		table, err := ParseTableName(c.input, c.dialect)
		if !assert.NoError(t, err, c) {
			return
		}
		assert.Equal(t, c.output.Name, table.Name, c)
		assert.Equal(t, c.output.Schema, table.Schema, c)
		assert.Equal(t, c.output.Database, table.Database, c)
		assert.Equal(t, c.output.SQL, table.SQL, c)
	}
}

func TestRegexMatch(t *testing.T) {

	table, err := ParseTableName(`with () select id, created, type from "dbo"."biz" where "created" >= '2021-01-01 01:40:00' order by "created" asc`, dbio.TypeDbSQLServer)
	if !assert.NoError(t, err) {
		return
	}
	sql := table.Select(SelectOptions{Limit: g.Ptr(10)})
	assert.True(t, strings.HasPrefix(sql, `with () select id`), sql)
}

func TestParseColumnName(t *testing.T) {
	type testCase struct {
		input   string
		dialect dbio.Type
		output  string
	}
	cases := []testCase{
		{
			input:   `schema.table.col1`,
			dialect: dbio.TypeDbSnowflake,
			output:  "COL1",
		},
		{
			input:   `schema.*`,
			dialect: dbio.TypeDbSnowflake,
			output:  "*",
		},
		{
			input:   `*`,
			dialect: dbio.TypeDbSnowflake,
			output:  "*",
		},
		{
			input:   `"ScheMa".table`,
			dialect: dbio.TypeDbSnowflake,
			output:  "TABLE",
		},
		{
			input:   `table`,
			dialect: dbio.TypeDbSnowflake,
			output:  "TABLE",
		},
		{
			input:   `table`,
			dialect: dbio.TypeDbMySQL,
			output:  "table",
		},
		{
			input:   `TABLE`,
			dialect: dbio.TypeDbMySQL,
			output:  "table",
		},
		{
			input:   `TaBLE`,
			dialect: dbio.TypeDbMySQL,
			output:  "TaBLE",
		},
		{
			input:   `"ScheMa Name".table`,
			dialect: dbio.TypeDbSnowflake,
			output:  "TABLE",
		},
		{
			input:   "`table-4`",
			dialect: dbio.TypeDbMySQL,
			output:  "table-4",
		},
		{
			input:   "TABLE-4",
			dialect: dbio.TypeDbMySQL,
			output:  "table-4",
		},
		{
			input:   "TABLe-4",
			dialect: dbio.TypeDbMySQL,
			output:  "TABLe-4",
		},
		{
			input:   "schema.`Table Name`",
			dialect: dbio.TypeDbMySQL,
			output:  "Table Name",
		},
		{
			input:   `"ScheMa Name"."Table Name"`,
			dialect: dbio.TypeDbSnowflake,
			output:  "Table Name",
		},
		{
			input:   `ScheMa-Name.Table-Name`,
			dialect: dbio.TypeDbSnowflake,
			output:  "Table-Name",
		},
	}

	for _, c := range cases {
		column, err := ParseColumnName(c.input, c.dialect)
		if !assert.NoError(t, err, c) {
			return
		}
		assert.Equal(t, c.output, column, c)
	}
}

func TestParseSQLMultiStatements(t *testing.T) {
	type testCase struct {
		name     string
		input    string
		dialect  dbio.Type
		expected []string
	}

	cases := []testCase{
		{
			name:     "simple single statement",
			input:    "SELECT * FROM users",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users"},
		},
		{
			name:     "simple multiple statements",
			input:    "SELECT * FROM users; INSERT INTO logs VALUES (1);",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users", "INSERT INTO logs VALUES (1)"},
		},
		{
			name:     "with trailing whitespace",
			input:    "SELECT * FROM users;  \n  ",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users"},
		},
		{
			name:     "statements with comments",
			input:    "SELECT * FROM users; -- Get all users\nINSERT INTO logs VALUES (1); /* Add log */",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users", "-- Get all users\nINSERT INTO logs VALUES (1)", "/* Add log */"},
		},
		{
			name:     "semicolon in quoted string",
			input:    "SELECT * FROM users WHERE name = 'user;name';",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users WHERE name = 'user;name'"},
		},
		{
			name:     "semicolon in comments",
			input:    "SELECT * FROM users /* ; */ WHERE id = 1;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users /* ; */ WHERE id = 1"},
		},
		{
			name:     "sql server with trailing semicolon",
			input:    "SELECT * FROM users;",
			dialect:  dbio.TypeDbSQLServer,
			expected: []string{"SELECT * FROM users;"},
		},
		{
			name:     "begin end block",
			input:    "BEGIN UPDATE users SET active = 1; INSERT INTO logs VALUES (1); END;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"BEGIN UPDATE users SET active = 1; INSERT INTO logs VALUES (1); END;"},
		},
		{
			name:     "declare begin end block",
			input:    "DECLARE v_x NUMBER; BEGIN v_x := 1; INSERT INTO logs VALUES (v_x); END;",
			dialect:  dbio.TypeDbOracle,
			expected: []string{"DECLARE v_x NUMBER; BEGIN v_x := 1; INSERT INTO logs VALUES (v_x); END;"},
		},
		{
			name:     "prepare execute statement",
			input:    "PREPARE stmt AS SELECT * FROM users; EXECUTE stmt;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"PREPARE stmt AS SELECT * FROM users; EXECUTE stmt;"},
		},
		{
			name:     "create procedure",
			input:    "CREATE PROCEDURE get_users() BEGIN SELECT * FROM users; END;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"CREATE PROCEDURE get_users() BEGIN SELECT * FROM users; END;"},
		},
		{
			name:     "create function",
			input:    "CREATE FUNCTION get_user_count() RETURNS INT BEGIN RETURN (SELECT COUNT(*) FROM users); END;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"CREATE FUNCTION get_user_count() RETURNS INT BEGIN RETURN (SELECT COUNT(*) FROM users); END;"},
		},
		{
			name:     "single quotes with escape",
			input:    "SELECT * FROM users WHERE name = 'O''Connor'; SELECT * FROM logs;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users WHERE name = 'O''Connor'", "SELECT * FROM logs"},
		},
		{
			name:     "empty statements should be skipped",
			input:    ";;SELECT * FROM users;;;;SELECT * FROM logs;;;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT * FROM users", "SELECT * FROM logs"},
		},
		{
			name:     "postgres do $$ block",
			input:    "DO $$ BEGIN IF EXISTS (SELECT 1) THEN ANALYZE \"s\".\"t\"; END IF; END $$;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"DO $$ BEGIN IF EXISTS (SELECT 1) THEN ANALYZE \"s\".\"t\"; END IF; END $$"},
		},
		{
			name:     "tagged dollar quote with inner $$ and quote",
			input:    "DO $body$ BEGIN PERFORM 'it''s $$;'; END $body$; SELECT 1;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"DO $body$ BEGIN PERFORM 'it''s $$;'; END $body$", "SELECT 1"},
		},
		{
			name:     "dollar quote after statements",
			input:    "ANALYZE t; DO $$ BEGIN NULL; END $$; SELECT 2",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"ANALYZE t", "DO $$ BEGIN NULL; END $$", "SELECT 2"},
		},
		{
			name:     "dollar not a quote: params, identifiers, quoted",
			input:    "SELECT $1, a$b$ FROM t; SELECT '$$'; SELECT 3",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT $1, a$b$ FROM t", "SELECT '$$'", "SELECT 3"},
		},
		{
			name:     "dollar quote in comment is ignored",
			input:    "SELECT 1; -- $$ x\nSELECT 2;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT 1", "-- $$ x\nSELECT 2"},
		},
		{
			name:     "postgres create function with $$ body, then a call",
			input:    "CREATE OR REPLACE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql; SELECT f();",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"CREATE OR REPLACE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql", "SELECT f()"},
		},
		{
			name:     "postgres begin atomic body",
			input:    "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; SELECT 2; END; SELECT f();",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; SELECT 2; END;", "SELECT f()"},
		},
		{
			name:     "postgres transaction begin is not a block",
			input:    "BEGIN; INSERT INTO t VALUES (1); COMMIT;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"},
		},
		{
			name:     "postgres E string with backslash quote",
			input:    `SELECT E'a\';b'; SELECT 2`,
			dialect:  dbio.TypeDbPostgres,
			expected: []string{`SELECT E'a\';b'`, "SELECT 2"},
		},
		{
			name:     "postgres declare cursor is a statement",
			input:    "DECLARE c CURSOR FOR SELECT 1; FETCH c;",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"DECLARE c CURSOR FOR SELECT 1", "FETCH c"},
		},
		{
			name:     "double quoted identifier with semicolon",
			input:    `SELECT "a;b" FROM t; SELECT 2`,
			dialect:  dbio.TypeDbPostgres,
			expected: []string{`SELECT "a;b" FROM t`, "SELECT 2"},
		},
		{
			name:     "case expression and end as a column",
			input:    "SELECT CASE WHEN a THEN 1 ELSE 2 END, t.end FROM t; SELECT 2",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT CASE WHEN a THEN 1 ELSE 2 END, t.end FROM t", "SELECT 2"},
		},
		{
			name:     "begin as a column is not a block",
			input:    "SELECT begin, x FROM t WHERE begin > 1; SELECT 2",
			dialect:  dbio.TypeDbPostgres,
			expected: []string{"SELECT begin, x FROM t WHERE begin > 1", "SELECT 2"},
		},
		{
			name:     "snowflake scripting block with declare, loop and case",
			input:    "DECLARE x INT DEFAULT 0; BEGIN FOR i IN 1 TO 3 DO x := x + i; END FOR; CASE WHEN x > 1 THEN RETURN x; END CASE; IF (x > 0) THEN RETURN 1; END IF; END; SELECT 2;",
			dialect:  dbio.TypeDbSnowflake,
			expected: []string{"DECLARE x INT DEFAULT 0; BEGIN FOR i IN 1 TO 3 DO x := x + i; END FOR; CASE WHEN x > 1 THEN RETURN x; END CASE; IF (x > 0) THEN RETURN 1; END IF; END;", "SELECT 2"},
		},
		{
			name:     "snowflake procedure with sql body and declare",
			input:    "CREATE OR REPLACE PROCEDURE p() RETURNS INT LANGUAGE SQL AS DECLARE x INT; BEGIN x := 1; RETURN x; END; CALL p();",
			dialect:  dbio.TypeDbSnowflake,
			expected: []string{"CREATE OR REPLACE PROCEDURE p() RETURNS INT LANGUAGE SQL AS DECLARE x INT; BEGIN x := 1; RETURN x; END;", "CALL p()"},
		},
		{
			name:     "snowflake execute immediate $$ and begin transaction",
			input:    "BEGIN TRANSACTION; EXECUTE IMMEDIATE $$ BEGIN SELECT 1; END; $$; COMMIT;",
			dialect:  dbio.TypeDbSnowflake,
			expected: []string{"BEGIN TRANSACTION", "EXECUTE IMMEDIATE $$ BEGIN SELECT 1; END; $$", "COMMIT"},
		},
		{
			name:     "mysql procedure with nested blocks, then a call",
			input:    "CREATE PROCEDURE p() BEGIN DECLARE x INT; lbl: LOOP SET x = x + 1; IF x > 3 THEN LEAVE lbl; END IF; END LOOP lbl; CASE x WHEN 1 THEN SELECT 1; END CASE; END; CALL p();",
			dialect:  dbio.TypeDbMySQL,
			expected: []string{"CREATE PROCEDURE p() BEGIN DECLARE x INT; lbl: LOOP SET x = x + 1; IF x > 3 THEN LEAVE lbl; END IF; END LOOP lbl; CASE x WHEN 1 THEN SELECT 1; END CASE; END;", "CALL p()"},
		},
		{
			name:     "mysql delimiter lines",
			input:    "DROP PROCEDURE IF EXISTS p;\nDELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 1; END //\nDELIMITER ;\nCALL p();",
			dialect:  dbio.TypeDbMySQL,
			expected: []string{"DROP PROCEDURE IF EXISTS p", "CREATE PROCEDURE p() BEGIN SELECT 1; END", "CALL p()"},
		},
		{
			name:     "mysql delimiter $$",
			input:    "DELIMITER $$\nCREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW BEGIN SET NEW.a = 1; END$$\nDELIMITER ;\nSELECT 1;",
			dialect:  dbio.TypeDbMySQL,
			expected: []string{"CREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW BEGIN SET NEW.a = 1; END", "SELECT 1"},
		},
		{
			name:     "mysql backslash escape, backtick and hash comment",
			input:    "SELECT 'it\\'s;' AS `a;b`; # c;\nSELECT 2;",
			dialect:  dbio.TypeDbMySQL,
			expected: []string{"SELECT 'it\\'s;' AS `a;b`", "# c;\nSELECT 2"},
		},
		{
			name:     "mysql transaction begin is not a block",
			input:    "BEGIN WORK; UPDATE t SET a = 1; COMMIT;",
			dialect:  dbio.TypeDbMySQL,
			expected: []string{"BEGIN WORK", "UPDATE t SET a = 1", "COMMIT"},
		},
		{
			name:     "sql server if begin end and try catch",
			input:    "IF OBJECT_ID('t') IS NULL BEGIN CREATE TABLE t (a int); INSERT INTO t VALUES (1); END; BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH; SELECT 3;",
			dialect:  dbio.TypeDbSQLServer,
			expected: []string{"IF OBJECT_ID('t') IS NULL BEGIN CREATE TABLE t (a int); INSERT INTO t VALUES (1); END;", "BEGIN TRY SELECT 1; END TRY BEGIN CATCH SELECT 2; END CATCH;", "SELECT 3;"},
		},
		{
			name:     "sql server end followed by if",
			input:    "IF 1 = 1 BEGIN SELECT 1; END\nIF 2 = 2 BEGIN SELECT 2; END; SELECT 3;",
			dialect:  dbio.TypeDbSQLServer,
			expected: []string{"IF 1 = 1 BEGIN SELECT 1; END\nIF 2 = 2 BEGIN SELECT 2; END;", "SELECT 3;"},
		},
		{
			name:     "sql server declare keeps the batch, go splits",
			input:    "SELECT 0;\nDECLARE @x int = 1; SELECT @x; SELECT @x + 1;\nGO\nSELECT 2;",
			dialect:  dbio.TypeDbSQLServer,
			expected: []string{"SELECT 0;", "DECLARE @x int = 1; SELECT @x; SELECT @x + 1;", "SELECT 2;"},
		},
		{
			name:     "sql server procedure runs to go, brackets",
			input:    "CREATE OR ALTER PROCEDURE p AS SELECT [a;b] FROM t; SELECT 2;\ngo\nEXEC p;",
			dialect:  dbio.TypeDbSQLServer,
			expected: []string{"CREATE OR ALTER PROCEDURE p AS SELECT [a;b] FROM t; SELECT 2;", "EXEC p;"},
		},
		{
			name:     "sql server begin tran is not a block",
			input:    "BEGIN TRAN; UPDATE t SET a = 1; COMMIT;",
			dialect:  dbio.TypeDbSQLServer,
			expected: []string{"BEGIN TRAN;", "UPDATE t SET a = 1;", "COMMIT;"},
		},
		{
			name:     "oracle blocks after a statement keep end semicolon",
			input:    "DROP TABLE x; BEGIN EXECUTE IMMEDIATE 'DROP TABLE y'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END; SELECT 1 FROM dual;",
			dialect:  dbio.TypeDbOracle,
			expected: []string{"DROP TABLE x", "BEGIN EXECUTE IMMEDIATE 'DROP TABLE y'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;", "SELECT 1 FROM dual"},
		},
		{
			name:     "oracle procedure with declarations before begin",
			input:    "CREATE OR REPLACE PROCEDURE p IS v NUMBER; CURSOR c IS SELECT 1 FROM dual; BEGIN FOR r IN c LOOP v := 1; END LOOP; END p; SELECT 1 FROM dual;",
			dialect:  dbio.TypeDbOracle,
			expected: []string{"CREATE OR REPLACE PROCEDURE p IS v NUMBER; CURSOR c IS SELECT 1 FROM dual; BEGIN FOR r IN c LOOP v := 1; END LOOP; END p;", "SELECT 1 FROM dual"},
		},
		{
			name:     "oracle package body ends at slash line",
			input:    "CREATE OR REPLACE PACKAGE BODY pk AS PROCEDURE a IS BEGIN NULL; END a; END pk;\n/\nSELECT 1 FROM dual",
			dialect:  dbio.TypeDbOracle,
			expected: []string{"CREATE OR REPLACE PACKAGE BODY pk AS PROCEDURE a IS BEGIN NULL; END a; END pk;", "SELECT 1 FROM dual"},
		},
		{
			name:     "oracle q quote and nested labeled block",
			input:    "BEGIN <<inner>> BEGIN INSERT INTO t VALUES (q'[a;'b]'); END; END; SELECT 1 FROM dual",
			dialect:  dbio.TypeDbOracle,
			expected: []string{"BEGIN <<inner>> BEGIN INSERT INTO t VALUES (q'[a;'b]'); END; END;", "SELECT 1 FROM dual"},
		},
		{
			name:     "hana do begin block",
			input:    "DO BEGIN DECLARE x INT; SELECT 1 FROM dummy; END; SELECT 2 FROM dummy",
			dialect:  dbio.TypeDbHana,
			expected: []string{"DO BEGIN DECLARE x INT; SELECT 1 FROM dummy; END;", "SELECT 2 FROM dummy"},
		},
		{
			name:     "bigquery script with declare stays whole",
			input:    "DECLARE x INT64 DEFAULT 1; SET x = x + 1; SELECT x;",
			dialect:  dbio.TypeDbBigQuery,
			expected: []string{"DECLARE x INT64 DEFAULT 1; SET x = x + 1; SELECT x;"},
		},
		{
			name:     "bigquery begin exception block",
			input:    "BEGIN SELECT 1/0; EXCEPTION WHEN ERROR THEN SELECT 'x;y'; END; SELECT 2",
			dialect:  dbio.TypeDbBigQuery,
			expected: []string{"BEGIN SELECT 1/0; EXCEPTION WHEN ERROR THEN SELECT 'x;y'; END;", "SELECT 2"},
		},
		{
			name:     "databricks declare variable is a statement",
			input:    "DECLARE VARIABLE x INT DEFAULT 1; SELECT x;",
			dialect:  dbio.TypeDbDatabricks,
			expected: []string{"DECLARE VARIABLE x INT DEFAULT 1", "SELECT x"},
		},
		{
			name:     "sqlite trigger and begin immediate",
			input:    "BEGIN IMMEDIATE; CREATE TRIGGER t AFTER INSERT ON x BEGIN UPDATE y SET a = 1; END; COMMIT;",
			dialect:  dbio.TypeDbSQLite,
			expected: []string{"BEGIN IMMEDIATE", "CREATE TRIGGER t AFTER INSERT ON x BEGIN UPDATE y SET a = 1; END;", "COMMIT"},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result := ParseSQLMultiStatements(c.input, c.dialect)
			assert.Equal(t, c.expected, result)

			// "conns exec" gives each statement to a method that splits it again
			for _, stmt := range result {
				assert.Equal(t, []string{stmt}, ParseSQLMultiStatements(stmt, c.dialect))
			}
		})
	}
}

func TestTableStatementKind(t *testing.T) {
	const (
		pg     = dbio.TypeDbPostgres
		mysql  = dbio.TypeDbMySQL
		mssql  = dbio.TypeDbSQLServer
		oracle = dbio.TypeDbOracle
		snow   = dbio.TypeDbSnowflake
		sqlite = dbio.TypeDbSQLite
		duck   = dbio.TypeDbDuckDb
	)
	all := []dbio.Type{pg, mysql, mssql, oracle, snow, sqlite, duck, dbio.TypeDbBigQuery, dbio.TypeDbClickhouse, dbio.TypeDbRedshift}
	ducks := []dbio.Type{duck, dbio.TypeDbDuckLake, dbio.TypeDbMotherDuck}
	noMSSQL := []dbio.Type{pg, mysql, oracle, snow, sqlite, duck}

	cases := []struct {
		dialects []dbio.Type
		sql      string
		expected StatementKind
	}{
		// table names
		{all, "my_table", StatementSelect},
		{all, "schema.my_table", StatementSelect},
		{all, "returning_id", StatementSelect},
		{[]dbio.Type{pg}, `"commit"`, StatementSelect},

		// queries
		{all, "select a, b from t", StatementSelect},
		{all, "SELECT a FROM t;", StatementSelect},
		{all, "(select 1) union (select 2)", StatementSelect},
		{all, "select 1 as inserted_at", StatementSelect},
		{all, "select 'insert into x'", StatementSelect},
		{all, "/* insert */ select 1", StatementSelect},
		{all, "-- update\nselect 1", StatementSelect},
		{all, "with a as (select 1 as v) select * from a", StatementSelect},
		{all, "with a as (select replace(x, 'a', 'b') from t) select (v) from a", StatementSelect},
		{[]dbio.Type{dbio.TypeDbClickhouse}, "with replace('ins_ert', '_', '') as k select k", StatementSelect},
		{ducks, "from t", StatementSelect},
		{[]dbio.Type{pg}, `select E'it\'s; insert into t'`, StatementSelect},
		{[]dbio.Type{pg}, "select $$insert into t$$", StatementSelect},
		{[]dbio.Type{pg}, `select "update", t.delete from t`, StatementSelect},
		{[]dbio.Type{oracle}, "select q'[insert]' from dual", StatementSelect},
		{[]dbio.Type{mssql}, "select [update] from t", StatementSelect},
		{[]dbio.Type{mssql}, "select a from t where b in (select set_id from s);", StatementSelect},

		// T-SQL statements with no ";" between them
		{[]dbio.Type{mssql}, "select 1 as a\ninsert into t values (1)", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nupdate t set v = 1", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\ndelete from t", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nmerge into t using s on t.a = s.a when matched then delete", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nexec p", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\ncreate table t (v int)", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nalter table t add v int", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\ndrop table t", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\ntruncate table t", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\ndeclare @a int", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nset nocount on", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nif 1 = 1 select 2", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nwhile 1 = 0 select 2", StatementRows},
		{[]dbio.Type{mssql}, "select 1 as a\nbegin tran", StatementRows},

		// queries that write
		{[]dbio.Type{mssql}, "select * into #t from s", StatementExec},
		{[]dbio.Type{pg, dbio.TypeDbRedshift}, "select * into t from s", StatementExec},
		{[]dbio.Type{mysql, dbio.TypeDbMariaDB, dbio.TypeDbStarRocks}, "select 1 into @x", StatementExec},
		{[]dbio.Type{mysql}, "select * from t into outfile '/tmp/a'", StatementExec},
		{all, "with a as (select 1 as v) insert into t select * from a", StatementExec},
		{[]dbio.Type{pg, sqlite}, "with a as (select 1 as v) insert into t select * from a returning id", StatementReturning},
		{append(ducks, dbio.TypeDbD1), "with a as (select 1 as v) insert into t select * from a returning id", StatementExec},
		{[]dbio.Type{pg}, "with d as (delete from t returning *) select * from d", StatementRows},
		{[]dbio.Type{pg}, "with d as (delete from t) select 1", StatementRows},

		// DML
		{all, "insert into t values (1)", StatementExec},
		{all, "insert into t select * from s", StatementExec},
		{all, "INSERT INTO t VALUES ('returning')", StatementExec},
		{all, "update t set returning_id = 1", StatementExec},
		{all, "delete from t where a = 1", StatementExec},
		{all, "merge into t using s on (t.a = s.a) when matched then update set b = s.b", StatementExec},
		{all, "replace into t values (1)", StatementExec},
		{noMSSQL, "insert into t values (1) returning id", StatementReturning},
		{noMSSQL, "UPDATE t SET a = 1 RETURNING *", StatementReturning},
		{noMSSQL, "delete from t returning id", StatementReturning},
		{noMSSQL, "merge into t using s on (t.a = s.a) when matched then delete returning id", StatementReturning},
		{[]dbio.Type{mssql}, "insert into t (a) output inserted.id values (1)", StatementReturning},
		{[]dbio.Type{mssql}, "delete from t output deleted.*;", StatementReturning},
		{[]dbio.Type{mssql}, "insert into t (a) output inserted.id into @t values (1)", StatementExec},

		// other statements with rows
		{all, "show tables", StatementRows},
		{all, "describe t", StatementRows},
		{all, "desc t", StatementRows},
		{all, "explain select 1", StatementRows},
		{all, "values (1), (2)", StatementRows},
		{all, "table t", StatementRows},
		{all, "fetch all from c", StatementRows},
		{all, "call p()", StatementRows},
		{[]dbio.Type{pg, mysql}, "explain analyze delete from t", StatementRows},
		{append(ducks, sqlite), "pragma table_info(t)", StatementRows},
		{ducks, "summarize t", StatementRows},
		{ducks, "pivot t on a using sum(b)", StatementRows},
		{[]dbio.Type{snow}, "list @stage", StatementRows},
		{[]dbio.Type{snow}, "ls @stage", StatementRows},
		{[]dbio.Type{mssql}, "exec p", StatementRows},
		{[]dbio.Type{mssql}, "execute p", StatementRows},
		{[]dbio.Type{mssql}, "sp_who", StatementRows},
		{[]dbio.Type{mssql}, "sp_help 't'", StatementRows},
		{[]dbio.Type{mssql}, "declare @a int = 1; select @a", StatementRows},
		{all, "/* sling-procedural-sql */ begin p(); end;", StatementRows},
		{all, "declare c cursor for select 1", StatementRows},

		// blocks and transactions
		{[]dbio.Type{mssql}, "if 1 = 1 select 1", StatementExec},
		{[]dbio.Type{mssql}, "while 1 = 0 select 1", StatementExec},
		{[]dbio.Type{mssql}, "begin select 1 end", StatementExec},
		{[]dbio.Type{oracle, snow, dbio.TypeDbBigQuery}, "begin delete from t; end;", StatementExec},
		{[]dbio.Type{oracle, snow, dbio.TypeDbBigQuery}, "declare x int; begin delete from t; end;", StatementExec},
		{[]dbio.Type{pg}, "do $$ begin delete from t; end $$", StatementExec},
		{all, "begin", StatementExec},
		{all, "commit;", StatementExec},
		{all, "ROLLBACK", StatementExec},
		{all, "end", StatementExec},
		{all, "abort", StatementExec},
		{all, "vacuum", StatementExec},
		{all, "checkpoint", StatementExec},
		{all, "analyze", StatementExec},
		{all, "vacuum t", StatementExec},
		{[]dbio.Type{mssql}, "begin tran", StatementExec},

		// DDL and session
		{all, "create table t as select 1 as a", StatementExec},
		{all, "create table t (id int)", StatementExec},
		{all, "create procedure p as declare c cursor for select 1", StatementExec},
		{all, "alter table t add v int", StatementExec},
		{all, "drop table t", StatementExec},
		{all, "truncate table t", StatementExec},
		{all, "rename table t to s", StatementExec},
		{all, "grant select on t to r", StatementExec},
		{all, "revoke select on t from r", StatementExec},
		{all, "comment on table t is 'select'", StatementExec},
		{all, "set a = 1", StatementExec},
		{all, "use db", StatementExec},
		{all, "copy t from 'select.csv'", StatementExec},
		{all, "system flush logs", StatementExec},
		{all, "load data", StatementExec},
		{all, "install json", StatementExec},
		{all, "prepare s from 'select 1'; execute s", StatementExec},
		{all, "optimize table t", StatementExec},

		// comments
		{all, "-- done", ""},
		{all, "/* x */", ""},
		{[]dbio.Type{mysql}, "# done", ""},
		{[]dbio.Type{mysql}, "/*!40101 SET NAMES utf8 */", StatementExec},
	}

	for _, c := range cases {
		for _, dialect := range c.dialects {
			table := Table{Raw: c.sql, Dialect: dialect}
			assert.Equal(t, c.expected, table.StatementKind(), "%s: %s", dialect, c.sql)
		}
	}
}

func TestGetSchemataAll(t *testing.T) {
	ef := env.LoadSlingEnvFile()

	url := cast.ToStringMap(ef.Connections["POSTGRES"])["url"]
	if url == nil {
		t.Skip("POSTGRES env var not set")
	}

	conn, err := NewConn(cast.ToString(url))
	if !assert.NoError(t, err) {
		return
	}
	defer conn.Close()

	schemata, err := GetSchemataAll(conn)
	if !assert.NoError(t, err) {
		return
	}

	// Count all tables from all databases
	tableCount := 0
	for _, db := range schemata.Databases {
		tableCount += len(db.Tables())
	}

	assert.Greater(t, tableCount, 0, "expected at least one table across all databases")
}

func TestAddPrimaryKeyToDDL(t *testing.T) {
	// Verifies that primary key is placed correctly in column definitions
	// when table_ddl contains WITH clause or other suffixes after ({col_types})

	type testCase struct {
		name     string
		dialect  dbio.Type
		ddl      string
		pkCols   []string
		expected string
	}

	cases := []testCase{
		{
			name:     "simple DDL without WITH clause",
			dialect:  dbio.TypeDbSQLServer,
			ddl:      `create table "dbo"."test" ("col1" nvarchar(10), "col2" nvarchar(6))`,
			pkCols:   []string{"col1", "col2"},
			expected: `create table "dbo"."test" ("col1" nvarchar(10), "col2" nvarchar(6), primary key ("col1", "col2"))`,
		},
		{
			name:     "DDL with WITH clause (GitHub issue #694)",
			dialect:  dbio.TypeDbSQLServer,
			ddl:      `create table "dbo"."test" ("col1" nvarchar(10), "col2" nvarchar(6)) WITH (data_compression=page)`,
			pkCols:   []string{"col1", "col2"},
			expected: `create table "dbo"."test" ("col1" nvarchar(10), "col2" nvarchar(6), primary key ("col1", "col2")) WITH (data_compression=page)`,
		},
		{
			name:     "DDL with multiple WITH options",
			dialect:  dbio.TypeDbSQLServer,
			ddl:      `create table "dbo"."test" ("col1" int, "col2" int) WITH (PAD_INDEX = ON, FILLFACTOR = 90)`,
			pkCols:   []string{"col1"},
			expected: `create table "dbo"."test" ("col1" int, "col2" int, primary key ("col1")) WITH (PAD_INDEX = ON, FILLFACTOR = 90)`,
		},
		{
			name:     "DDL with nested parentheses in column type",
			dialect:  dbio.TypeDbSQLServer,
			ddl:      `create table "dbo"."test" ("col1" decimal(10,2), "col2" varchar(100)) WITH (LOCK_ESCALATION = TABLE)`,
			pkCols:   []string{"col1"},
			expected: `create table "dbo"."test" ("col1" decimal(10,2), "col2" varchar(100), primary key ("col1")) WITH (LOCK_ESCALATION = TABLE)`,
		},
		{
			name:     "Postgres DDL without suffix",
			dialect:  dbio.TypeDbPostgres,
			ddl:      `create table if not exists "public"."test" ("col1" integer, "col2" text)`,
			pkCols:   []string{"col1"},
			expected: `create table if not exists "public"."test" ("col1" integer, "col2" text, primary key ("col1"))`,
		},
		{
			name:     "Postgres DDL with PARTITION BY clause",
			dialect:  dbio.TypeDbPostgres,
			ddl:      `create table if not exists "public"."test" ("col1" integer, "col2" date) PARTITION BY RANGE (col2)`,
			pkCols:   []string{"col1"},
			expected: `create table if not exists "public"."test" ("col1" integer, "col2" date, primary key ("col1")) PARTITION BY RANGE (col2)`,
		},
		{
			name:     "Oracle DDL with named constraint",
			dialect:  dbio.TypeDbOracle,
			ddl:      `create table "SCHEMA"."TEST" ("COL1" NUMBER, "COL2" VARCHAR2(100))`,
			pkCols:   []string{"COL1"},
			expected: `create table "SCHEMA"."TEST" ("COL1" NUMBER, "COL2" VARCHAR2(100), constraint test_pkey primary key ("COL1"))`,
		},
		{
			name:     "no primary key columns",
			dialect:  dbio.TypeDbSQLServer,
			ddl:      `create table "dbo"."test" ("col1" int, "col2" int) WITH (FILLFACTOR = 90)`,
			pkCols:   []string{},
			expected: `create table "dbo"."test" ("col1" int, "col2" int) WITH (FILLFACTOR = 90)`,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			table := &Table{
				Name:    "test",
				Dialect: c.dialect,
			}

			// Create columns with primary key flag
			var cols iop.Columns
			for _, name := range c.pkCols {
				col := iop.Column{Name: name}
				col.SetMetadata(iop.PrimaryKey.MetadataKey(), "true")
				cols = append(cols, col)
			}

			result, err := table.AddPrimaryKeyToDDL(c.ddl, cols)
			assert.NoError(t, err)
			assert.Equal(t, c.expected, result)
		})
	}
}

func TestTrimSQLComments(t *testing.T) {
	type testCase struct {
		name     string
		input    string
		expected string
		hasError bool
	}

	cases := []testCase{
		{
			name:     "no comments",
			input:    "SELECT * FROM users WHERE id = 1",
			expected: "SELECT * FROM users WHERE id = 1",
			hasError: false,
		},
		{
			name:     "line comment at end",
			input:    "SELECT * FROM users -- This is a comment",
			expected: "SELECT * FROM users ",
			hasError: false,
		},
		{
			name:     "line comment in middle",
			input:    "SELECT * -- Get all users\nFROM users",
			expected: "SELECT * \nFROM users",
			hasError: false,
		},
		{
			name:     "block comment at end",
			input:    "SELECT * FROM users /* This is a block comment */",
			expected: "SELECT * FROM users ",
			hasError: false,
		},
		{
			name:     "block comment in middle",
			input:    "SELECT * /* Get all users */ FROM users",
			expected: "SELECT *  FROM users",
			hasError: false,
		},
		{
			name:     "mixed comments",
			input:    "SELECT * /* Block comment */ FROM users -- Line comment\nWHERE id = 1",
			expected: "SELECT *  FROM users \nWHERE id = 1",
			hasError: false,
		},
		{
			name:     "comment inside quoted string",
			input:    "SELECT * FROM users WHERE comment = '-- Not a comment'",
			expected: "SELECT * FROM users WHERE comment = '-- Not a comment'",
			hasError: false,
		},
		{
			name:     "escaped quotes",
			input:    "SELECT * FROM users WHERE name = 'O''Connor' -- Comment",
			expected: "SELECT * FROM users WHERE name = 'O''Connor' ",
			hasError: false,
		},
		{
			name:     "unterminated quote",
			input:    "SELECT * FROM users WHERE name = 'O",
			expected: "",
			hasError: true,
		},
		{
			name:     "unterminated block comment",
			input:    "SELECT * FROM users /* Comment without end",
			expected: "",
			hasError: true,
		},
		{
			name:     "nested-looking comments",
			input:    "SELECT * /* outer /* inner */ comment */ FROM users",
			expected: "SELECT *  comment */ FROM users",
			hasError: false,
		},
		{
			name:     "empty input",
			input:    "",
			expected: "",
			hasError: false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result, err := TrimSQLComments(c.input)
			if c.hasError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, c.expected, result)
			}
		})
	}
}

func TestSelectSQLServerOrderBy(t *testing.T) {
	query := "select id, name from dbo.t order by id"

	table, err := ParseTableName(query, dbio.TypeDbSQLServer)
	assert.NoError(t, err)

	sql := table.Select(SelectOptions{Limit: g.Ptr(10)})
	assert.Contains(t, sql, "select top 10 * from (")
	assert.Contains(t, sql, "order by id offset 0 rows")

	sql = table.Select(SelectOptions{Limit: g.Ptr(10), Fields: []string{"id"}})
	assert.Contains(t, sql, "top 10")
	assert.Contains(t, sql, "order by id offset 0 rows\n) t")

	sql = table.Select(SelectOptions{Fields: []string{"id"}})
	assert.Contains(t, sql, "order by id offset 0 rows\n) t")

	// no wrap, no change
	assert.Equal(t, query, table.Select())

	// postgres is unchanged
	table, err = ParseTableName(query, dbio.TypeDbPostgres)
	assert.NoError(t, err)
	sql = table.Select(SelectOptions{Limit: g.Ptr(10), Fields: []string{"id"}})
	assert.NotContains(t, sql, "offset 0 rows")
	assert.Contains(t, sql, "order by id")
}

func TestTableSelectLimitOffset(t *testing.T) {
	cases := []struct {
		name     string
		dialect  dbio.Type
		offset   int
		where    string
		equal    string
		prefix   string
		suffix   string
		contains string
	}{
		{name: "postgres limit", dialect: dbio.TypeDbPostgres, equal: `select * from "public"."t" limit 5`},
		{name: "postgres offset", dialect: dbio.TypeDbPostgres, offset: 10, equal: `select * from "public"."t" limit 5 offset 10`},
		{name: "postgres where", dialect: dbio.TypeDbPostgres, offset: 10, where: "id > 1", equal: `select * from "public"."t" where (id > 1) limit 5 offset 10`},
		{name: "duckdb limit", dialect: dbio.TypeDbDuckDb, equal: `select * from "public"."t" limit 5`},
		{name: "duckdb offset", dialect: dbio.TypeDbDuckDb, offset: 10, equal: `select * from "public"."t" limit 5 offset 10`},
		{name: "duckdb where", dialect: dbio.TypeDbDuckDb, offset: 10, where: "id > 1", equal: `select * from "public"."t" where (id > 1) limit 5 offset 10`},
		{name: "odbc offset", dialect: dbio.TypeDbODBC, offset: 10, suffix: " limit 5 offset 10"},
		{name: "adbc offset", dialect: dbio.TypeDbArrowDBC, offset: 10, suffix: " limit 5 offset 10"},
		{name: "athena limit", dialect: dbio.TypeDbAthena, suffix: " limit 5"},
		{name: "athena offset", dialect: dbio.TypeDbAthena, offset: 10, suffix: " offset 10 limit 5"},
		{name: "trino limit", dialect: dbio.TypeDbTrino, where: "id > 1", suffix: " where (id > 1) limit 5"},
		{name: "trino offset", dialect: dbio.TypeDbTrino, offset: 10, where: "id > 1", suffix: " where (id > 1) offset 10 limit 5"},
		{name: "sqlserver limit", dialect: dbio.TypeDbSQLServer, prefix: "select top 5 "},
		{name: "sqlserver offset", dialect: dbio.TypeDbSQLServer, offset: 10, contains: "offset 10 rows) as t"},
		{name: "oracle offset", dialect: dbio.TypeDbOracle, offset: 10, contains: "offset 10 rows fetch next 5 rows only"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			table := Table{Name: "t", Schema: "public", Dialect: c.dialect}
			sql := table.Select(SelectOptions{Limit: g.Ptr(5), Offset: c.offset, Where: c.where})
			if c.equal != "" {
				assert.Equal(t, c.equal, sql)
			}
			if c.prefix != "" {
				assert.True(t, strings.HasPrefix(sql, c.prefix), sql)
			}
			if c.suffix != "" {
				assert.True(t, strings.HasSuffix(sql, c.suffix), sql)
			}
			if c.contains != "" {
				assert.Contains(t, sql, c.contains)
			}
		})
	}
}

func TestTableSelectOffsetAllDialects(t *testing.T) {
	// these dialects return before they read the template
	noTemplate := []dbio.Type{
		dbio.TypeDbPrometheus, dbio.TypeDbIceberg, dbio.TypeDbDynamoDB, dbio.TypeDbMongoDB,
		dbio.TypeDbElasticsearch, dbio.TypeDbOpenSearch, dbio.TypeDbAzureTable,
	}

	types := []dbio.Type{
		dbio.TypeDbAzureDWH, dbio.Type("db2"), dbio.Type("firebird"),
		dbio.Type("hive"), dbio.Type("spark"), dbio.Type("vertica"),
	}
	for _, td := range dbio.AllType {
		if td.Value.IsDb() {
			types = append(types, td.Value)
		}
	}

	for _, dialect := range types {
		if g.In(dialect, noTemplate...) {
			continue
		}
		if _, err := dialect.Template(); err != nil {
			continue
		}
		t.Run(string(dialect), func(t *testing.T) {
			table := Table{Name: "t", Schema: "public", Dialect: dialect}
			sql := table.Select(SelectOptions{Limit: g.Ptr(5), Offset: 10})
			assert.Contains(t, sql, "10", "offset is lost for %s: %s", dialect, sql)
		})
	}
}

func TestTableFinalizeAggregateFields(t *testing.T) {
	newTable := func(dialect dbio.Type) Table {
		return Table{
			Name:    "agg",
			Schema:  "db",
			Dialect: dialect,
			Columns: iop.Columns{
				{Name: "id", DbType: "UInt32"},
				{Name: "min_ts", DbType: "AggregateFunction(min, Nullable(DateTime64(6, 'Asia/Jakarta')))"},
				{Name: "cnt", DbType: "AggregateFunction(count)"},
				{Name: "mx", DbType: "SimpleAggregateFunction(max, UInt32)"},
			},
		}
	}
	table := newTable(dbio.TypeDbClickhouse)

	all := []string{"id", "finalizeAggregation(`min_ts`) as `min_ts`", "finalizeAggregation(`cnt`) as `cnt`", "mx"}
	assert.Equal(t, all, table.FinalizeAggregateFields([]string{"*"}))
	assert.Equal(t, all, table.FinalizeAggregateFields(nil))

	assert.Equal(t,
		[]string{"id", "finalizeAggregation(`min_ts`) as `first_ts`"},
		table.FinalizeAggregateFields([]string{"id", "min_ts as first_ts"}),
	)
	assert.Equal(t,
		[]string{"finalizeAggregation(`min_ts`) as `min_ts`"},
		table.FinalizeAggregateFields([]string{"MIN_TS"}),
	)
	assert.Equal(t, []string{"-cnt"}, table.FinalizeAggregateFields([]string{"-cnt"}))

	// no AggregateFunction column
	plain := newTable(dbio.TypeDbClickhouse)
	plain.Columns = plain.Columns[:1]
	assert.Equal(t, []string{"*"}, plain.FinalizeAggregateFields([]string{"*"}))
	assert.Nil(t, plain.FinalizeAggregateFields(nil))

	// other dialects are unchanged
	pg := newTable(dbio.TypeDbPostgres)
	assert.Equal(t, []string{"*"}, pg.FinalizeAggregateFields([]string{"*"}))

	sql := table.Select(SelectOptions{Fields: table.FinalizeAggregateFields([]string{"*"})})
	assert.Equal(t, "select `id`, finalizeAggregation(`min_ts`) as `min_ts`, finalizeAggregation(`cnt`) as `cnt`, `mx` from `db`.`agg`", sql)
}

func TestTableSelectCastColumns(t *testing.T) {
	// SQL Server (issue #856): spatial columns as hex WKB, hierarchyid as text
	for _, dialect := range []dbio.Type{dbio.TypeDbSQLServer, dbio.TypeDbAzure} {
		table := Table{
			Name:    "t",
			Schema:  "dbo",
			Dialect: dialect,
			Columns: iop.Columns{
				{Name: "id", Type: iop.IntegerType, DbType: "int"},
				{Name: "Shape", Type: iop.GeometryType, DbType: "geometry"},
				{Name: "geo", Type: iop.GeometryType, DbType: "geography"},
				{Name: "node", Type: iop.TextType, DbType: "hierarchyid"},
			},
		}

		sql := table.Select(SelectOptions{Fields: table.GeometryWKBFields([]string{"*"})})
		assert.Equal(t, `select "id", convert(varchar(max), ("Shape").AsBinaryZM(), 2) as "Shape", convert(varchar(max), ("geo").AsBinaryZM(), 2) as "geo", ("node").ToString() as "node" from "dbo"."t"`, sql, dialect)

		// a table stream with no field list
		assert.Equal(t, `select "id", "Shape", "geo", ("node").ToString() as "node" from "dbo"."t"`, table.Select(), dialect)

		sql = table.Select(SelectOptions{Fields: table.GeometryWKBFields([]string{"id", "SHAPE as s", "node as path"})})
		assert.Equal(t, `select "id", convert(varchar(max), ("Shape").AsBinaryZM(), 2) as "s", ("node").ToString() as "path" from "dbo"."t"`, sql, dialect)
	}

	// a custom SQL stream is wrapped with the casts of the task
	query, err := ParseTableName("select id, shape, node from dbo.t", dbio.TypeDbSQLServer)
	assert.NoError(t, err)
	query.Columns = iop.Columns{
		{Name: "id", DbType: "int"},
		{Name: "shape", Type: iop.GeometryType, DbType: "geometry"},
		{Name: "node", DbType: "hierarchyid"},
	}
	fields := query.TextCastFields(query.GeometryWKBFields([]string{"*"}))
	assert.Equal(t, "select \"id\", convert(varchar(max), (\"shape\").AsBinaryZM(), 2) as \"shape\", (\"node\").ToString() as \"node\" from (\nselect id, shape, node from dbo.t\n) t", query.Select(SelectOptions{Fields: fields}))
	// a query keeps `*`, so the SQL of an earlier Select is not cast twice
	assert.Equal(t, "select id, shape, node from dbo.t", query.Select(SelectOptions{Fields: []string{"*"}}))

	// other dialects do not cast hierarchyid
	pg := Table{Name: "t", Schema: "public", Dialect: dbio.TypeDbPostgres, Columns: iop.Columns{{Name: "node", DbType: "hierarchyid"}}}
	assert.Equal(t, `select * from "public"."t"`, pg.Select())

	// Oracle XMLTYPE as CLOB
	ora := Table{
		Name:    "T",
		Schema:  "S",
		Dialect: dbio.TypeDbOracle,
		Columns: iop.Columns{{Name: "ID", DbType: "NUMBER"}, {Name: "DOC", DbType: "XMLTYPE"}},
	}
	assert.Equal(t, `select "ID", ("DOC").getclobval() as "DOC" from "S"."T"`, ora.Select())
	assert.Equal(t, `select ("DOC").getclobval() as "X" from "S"."T"`, ora.Select(SelectOptions{Fields: []string{"doc as X"}}))
	ora.SQL = "select id, doc from S.T"
	assert.Equal(t, "select \"ID\", (\"DOC\").getclobval() as \"DOC\" from (\nselect id, doc from S.T\n) t", ora.Select(SelectOptions{Fields: ora.TextCastFields(nil)}))
	assert.Equal(t, "select id, doc from S.T", ora.Select())

	// MySQL and BigQuery geometry
	my := Table{Name: "t", Schema: "db", Dialect: dbio.TypeDbMySQL, Columns: iop.Columns{{Name: "id"}, {Name: "g", Type: iop.GeometryType}}}
	assert.Equal(t, []string{"id", "hex(st_aswkb(`g`)) as `g`"}, my.GeometryWKBFields(nil))
	assert.Equal(t, []string{"-id"}, my.GeometryWKBFields([]string{"-id"}))
	bq := Table{Name: "t", Schema: "ds", Dialect: dbio.TypeDbBigQuery, Columns: iop.Columns{{Name: "id"}, {Name: "g", Type: iop.GeometryType}}}
	assert.Equal(t, []string{"* replace(to_hex(st_asbinary(`g`)) as `g`)"}, bq.GeometryWKBFields([]string{"*"}))
	bq.Columns = bq.Columns[:1]
	assert.Equal(t, []string{"*"}, bq.GeometryWKBFields([]string{"*"}))
}

func TestSelectFirebirdLimit(t *testing.T) {
	fb := dbio.Type("firebird")

	table, err := ParseTableName("TBL", fb)
	assert.NoError(t, err)

	sql := table.Select(SelectOptions{Limit: g.Ptr(5)})
	assert.Contains(t, sql, "select first 5")
	assert.Contains(t, sql, `from "TBL"`)
	assert.NotContains(t, sql, "limit 5")
	assert.NotContains(t, sql, `"main"`)

	sql = table.Select(SelectOptions{Limit: g.Ptr(5), Offset: 10})
	assert.Contains(t, sql, "first 5 skip 10")
	assert.NotContains(t, sql, "limit")

	table, err = ParseTableName("select a from TBL", fb)
	assert.NoError(t, err)
	sql = table.Select(SelectOptions{Limit: g.Ptr(5)})
	assert.Contains(t, sql, "select first 5 skip 0 * from (")
}

func TestTableDropUnsupportedSchema(t *testing.T) {
	fb := dbio.Type("firebird")

	table, _ := ParseTableName("dbo.TBL", fb)
	assert.Equal(t, "DBO", table.DropUnsupportedSchema())
	assert.Equal(t, `"TBL"`, table.FullName())

	table, _ = ParseTableName("TBL", fb)
	assert.Empty(t, table.DropUnsupportedSchema())

	table, _ = ParseTableName("select 1 from rdb$database", fb)
	assert.Empty(t, table.DropUnsupportedSchema())

	for _, typ := range []dbio.Type{dbio.TypeDbPostgres, dbio.TypeDbSQLite} {
		table, _ = ParseTableName("main.tbl", typ)
		assert.Empty(t, table.DropUnsupportedSchema())
		assert.Equal(t, "main", table.Schema)
	}
}

func TestFilterTablesEmptySchema(t *testing.T) {
	newSchemata := func(schema string, names ...string) Schemata {
		tables := map[string]Table{}
		for _, name := range names {
			tables[strings.ToLower(name)] = Table{
				Name:   name,
				Schema: schema,
				Columns: iop.Columns{
					{Name: "id", Table: name, Schema: schema, Type: iop.IntegerType},
					{Name: "val", Table: name, Schema: schema, Type: iop.StringType},
				},
			}
		}
		return Schemata{Databases: map[string]Database{
			"": {Schemas: map[string]Schema{strings.ToLower(schema): {Name: schema, Tables: tables}}},
		}}
	}

	s := newSchemata("", "TBL_A", "TBL_B", "OTHER")

	ns := s.Filtered(false, "TBL_*")
	assert.Len(t, ns.Tables(), 2)
	ns = s.Filtered(false, "*")
	assert.Len(t, ns.Tables(), 3)

	ns = s.Filtered(true, "TBL_A.*")
	cols := ns.Columns()
	assert.Len(t, cols, 2)
	for _, col := range cols {
		assert.Equal(t, "TBL_A", col.Table)
	}

	// schema-qualified keys are unchanged
	pg := newSchemata("public", "t1", "t2")
	ns = pg.Filtered(false, "public.*")
	assert.Len(t, ns.Tables(), 2)
	ns = pg.Filtered(false, "public.t1")
	assert.Len(t, ns.Tables(), 1)
	ns = pg.Filtered(true, "public.t1.*")
	assert.Len(t, ns.Columns(), 2)
}

func TestFirebirdSelectLimit(t *testing.T) {
	firebird := dbio.Type("firebird")
	queryTable, err := ParseTableName(`select "ID" from "CUSTOMER"`, firebird)
	assert.NoError(t, err)

	cases := []struct {
		name     string
		table    Table
		opts     SelectOptions
		expected string
	}{
		{
			"limit",
			Table{Name: "CUSTOMER", Dialect: firebird},
			SelectOptions{Limit: g.Ptr(5)},
			`select first 5 * from "CUSTOMER"`,
		},
		{
			"limit and offset",
			Table{Name: "CUSTOMER", Dialect: firebird},
			SelectOptions{Limit: g.Ptr(5), Offset: 10},
			`select first 5 skip 10 * from "CUSTOMER"`,
		},
		{
			"limit and where",
			Table{Name: "CUSTOMER", Dialect: firebird},
			SelectOptions{Limit: g.Ptr(5), Where: `"ID" > 1`},
			`select first 5 * from "CUSTOMER" where ("ID" > 1)`,
		},
		{
			"query table",
			queryTable,
			SelectOptions{Limit: g.Ptr(1)},
			"select first 1 skip 0 * from (\n  select \"ID\" from \"CUSTOMER\"\n) as t\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql := tc.table.Select(tc.opts)
			assert.Equal(t, tc.expected, sql)
			assert.NotContains(t, sql, " limit ")
			assert.NotContains(t, sql, " offset ")
		})
	}
}

func TestFirebirdIncrementalSelectLimit(t *testing.T) {
	firebird := dbio.Type("firebird")
	template, err := firebird.Template()
	assert.NoError(t, err)

	const tail = `"ID", "LOGDATE" from "DELETELOG" where ("LOGDATE" > '2026-11-16 13:50:10.0000') order by "LOGDATE" asc`
	cases := []struct {
		key      string
		offset   int
		expected string
	}{
		{"incremental_select_limit", 0, "select first 5 " + tail},
		{"incremental_select_limit_offset", 10, "select first 5 skip 10 " + tail},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			sql := g.R(
				template.Core[tc.key],
				"fields", `"ID", "LOGDATE"`,
				"table", `"DELETELOG"`,
				"incremental_where_cond", `"LOGDATE" > '2026-11-16 13:50:10.0000'`,
				"update_key", `"LOGDATE"`,
			)
			table := Table{SQL: sql, Dialect: firebird}
			got := table.Select(SelectOptions{Fields: []string{"*"}, Limit: g.Ptr(5), Offset: tc.offset})
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestTranslateDefaultToGeneral(t *testing.T) {
	// values as SQL Server reports them in sys.default_constraints
	mssqlCases := map[string]string{
		"(sysutcdatetime())":          "current_timestamp_utc",
		"(SYSUTCDATETIME())":          "current_timestamp_utc",
		"sysutcdatetime()":            "current_timestamp_utc",
		"(getutcdate())":              "current_timestamp_utc",
		"(getdate())":                 "current_timestamp",
		"(sysdatetime())":             "current_timestamp",
		"(sysdatetimeoffset())":       "current_timestamp",
		"(newid())":                   "uuid()",
		"(newsequentialid())":         "uuid()",
		"(CONVERT([date],getdate()))": "current_date",
		"(CONVERT([time],getdate()))": "current_time",
	}
	for _, url := range []string{"sqlserver://u:p@localhost:1433/db", "fabric://u:p@localhost:1433/db"} {
		conn, err := NewConn(url)
		if !assert.NoError(t, err) {
			continue
		}
		for value, expected := range mssqlCases {
			assert.Equal(t, expected, TranslateDefaultToGeneral(conn, value, iop.TimestampType), "%s: %s", conn.GetType(), value)
		}
	}

	// azuresql has no URL scheme: its map must match the sqlserver map
	mssqlTpl, err := dbio.TypeDbSQLServer.Template()
	assert.NoError(t, err)
	azureTpl, err := dbio.TypeDbAzure.Template()
	assert.NoError(t, err)
	assert.Equal(t, mssqlTpl.DefaultValueMap, azureTpl.DefaultValueMap)

	// values as Postgres reports them in information_schema.columns
	pg, err := NewConn("postgres://u:p@localhost:5432/db")
	assert.NoError(t, err)
	for value, expected := range map[string]string{
		"(CURRENT_TIMESTAMP AT TIME ZONE 'UTC'::text)": "current_timestamp_utc",
		"(now() AT TIME ZONE 'utc'::text)":             "current_timestamp_utc",
		"timezone('utc'::text, now())":                 "current_timestamp_utc",
		"timezone('UTC'::text, CURRENT_TIMESTAMP)":     "current_timestamp_utc",
		"CURRENT_TIMESTAMP":                            "current_timestamp",
		"now()":                                        "current_timestamp",
	} {
		assert.Equal(t, expected, TranslateDefaultToGeneral(pg, value, iop.TimestampType), value)
	}
}

func TestSchemaMigrationDefaultDDL(t *testing.T) {
	t.Setenv("SLING_SCHEMA_MIGRATION", "default_value,nullable")

	col := func(name string, colType iop.ColumnType, def string) iop.Column {
		return iop.Column{Name: name, Type: colType, Metadata: map[string]string{"default_value": def, "nullable": "false"}}
	}
	columns := iop.Columns{
		col("ts", iop.TimestampType, "current_timestamp"),
		col("ts_utc", iop.TimestampType, "current_timestamp_utc"),
		col("tsz", iop.TimestampzType, "current_timestamp"),
		col("tsz_utc", iop.TimestampzType, "current_timestamp_utc"),
		col("d", iop.DateType, "current_date"),
		col("tm", iop.TimeType, "current_time"),
		col("uid", iop.UUIDType, "uuid()"),
	}

	// each DEFAULT must be valid DDL: expressions with more than one token need parentheses
	cases := []struct {
		url      string
		expected []string
	}{
		{"postgres://u:p@localhost:5432/db", []string{
			`"ts" timestamp DEFAULT CURRENT_TIMESTAMP NOT NULL`,
			`"ts_utc" timestamp DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') NOT NULL`,
			`"tsz" timestamptz DEFAULT CURRENT_TIMESTAMP NOT NULL`,
			`"tsz_utc" timestamptz DEFAULT CURRENT_TIMESTAMP NOT NULL`,
			`"uid" uuid DEFAULT gen_random_uuid() NOT NULL`,
		}},
		{"mysql://u:p@localhost:3306/db", []string{
			"`ts_utc` datetime(6) DEFAULT (UTC_TIMESTAMP(6)) NOT NULL",
			"`d` date DEFAULT (CURRENT_DATE) NOT NULL",
			"`tm` varchar(100) DEFAULT (CURRENT_TIME) NOT NULL",
			"DEFAULT (UUID()) NOT NULL",
		}},
		{"sqlite:///tmp/sling_default_ddl.db", []string{
			`"ts_utc" text DEFAULT (datetime('now','utc')) NOT NULL`,
			`DEFAULT (lower(hex(randomblob(4)))`,
		}},
		{"sqlserver://u:p@localhost:1433/db", []string{
			`"ts_utc" datetime2 DEFAULT GETUTCDATE() NOT NULL`,
			`"tsz" datetimeoffset DEFAULT SYSDATETIMEOFFSET() NOT NULL`,
			`"tsz_utc" datetimeoffset DEFAULT GETUTCDATE() NOT NULL`,
		}},
	}
	for _, tc := range cases {
		conn, err := NewConn(tc.url)
		if !assert.NoError(t, err) {
			continue
		}
		data := iop.NewDataset(columns)
		data.Inferred = true
		ddl, err := conn.GenerateDDL(Table{Schema: "main", Name: "t1", Dialect: conn.GetType()}, data, false)
		if !assert.NoError(t, err) {
			continue
		}
		for _, expected := range tc.expected {
			assert.Contains(t, ddl, expected, conn.GetType())
		}
	}
}
