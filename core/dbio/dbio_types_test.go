package dbio

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExplainSQLPrefixKeepsCTE(t *testing.T) {
	sql := "WITH cte AS (SELECT 1 AS x) SELECT * FROM cte"
	got, err := TypeDbPostgres.ExplainSQL(sql)
	require.NoError(t, err)
	assert.Equal(t, "explain "+sql, got)
	assert.True(t, strings.HasPrefix(strings.ToLower(got), "explain with"))
	assert.NotContains(t, got, "from (\n")
}

func TestExplainSQLNestedCTEAndSubquery(t *testing.T) {
	sql := `
WITH a AS (
  SELECT id FROM users WHERE active
), b AS (
  SELECT a.id, o.total FROM a JOIN (SELECT * FROM orders) o ON o.user_id = a.id
)
SELECT * FROM b
`
	got, err := TypeDbSnowflake.ExplainSQL(sql)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(strings.ToLower(strings.TrimSpace(got)), "explain using tabular"))
	assert.Contains(t, got, "WITH a AS")
}

func TestExplainSQLDialects(t *testing.T) {
	sql := "select 1"
	cases := []struct {
		typ    Type
		substr string
	}{
		{TypeDbPostgres, "explain select 1"},
		{TypeDbMySQL, "explain select 1"},
		{TypeDbSQLite, "explain query plan select 1"},
		{TypeDbD1, "explain query plan select 1"},
		{TypeDbOracle, "explain plan for select 1"},
		{TypeDbSnowflake, "explain using tabular select 1"},
		{TypeDbDatabricks, "explain formatted select 1"},
	}
	for _, tc := range cases {
		t.Run(string(tc.typ), func(t *testing.T) {
			got, err := tc.typ.ExplainSQL(sql)
			require.NoError(t, err)
			assert.Equal(t, tc.substr, strings.TrimSpace(got))
		})
	}
}

func TestExplainSQLServerWrapsCTE(t *testing.T) {
	sql := "WITH cte AS (SELECT 1 AS x) SELECT * FROM cte"
	got, err := TypeDbSQLServer.ExplainSQL(sql)
	require.NoError(t, err)
	assert.Contains(t, got, "select top 0 * from (")
	assert.Contains(t, got, sql)
	assert.Contains(t, got, ") as _sling_explain")
	assert.False(t, strings.HasPrefix(strings.ToLower(strings.TrimSpace(got)), "explain"))
}

func TestExplainSQLBigQueryWrapsCTE(t *testing.T) {
	sql := "WITH cte AS (SELECT 1 AS x) SELECT * FROM cte"
	got, err := TypeDbBigQuery.ExplainSQL(sql)
	require.NoError(t, err)
	assert.Contains(t, got, "select * from (")
	assert.Contains(t, got, sql)
	assert.Contains(t, got, "where false")
}

func TestExplainSQLStripsSemicolonAndSkipsDouble(t *testing.T) {
	got, err := TypeDbPostgres.ExplainSQL("select 1;")
	require.NoError(t, err)
	assert.Equal(t, "explain select 1", got)

	already := "EXPLAIN SELECT 1"
	got, err = TypeDbPostgres.ExplainSQL(already)
	require.NoError(t, err)
	assert.Equal(t, already, got)
}

func TestExplainSQLUnsupported(t *testing.T) {
	_, err := TypeDbMongoDB.ExplainSQL("select 1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not supported")

	_, err = TypeDbPostgres.ExplainSQL("  ;  ")
	require.Error(t, err)

	_, err = TypeDbDBase.ExplainSQL("select 1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not supported")
}

func TestExplainTemplatePresentForSQLDatabases(t *testing.T) {
	noExplain := map[Type]bool{
		TypeDbMongoDB:       true,
		TypeDbElasticsearch: true,
		TypeDbOpenSearch:    true,
		TypeDbAzureTable:    true,
		TypeDbBigTable:      true,
		TypeDbPrometheus:    true,
		TypeDbDBase:         true, // dBase has no query engine
		TypeDbDynamoDB:      true,
	}
	for _, td := range AllType {
		if !td.Value.IsDb() {
			continue
		}
		val := strings.TrimSpace(td.Value.GetTemplateValue("core.explain"))
		if noExplain[td.Value] {
			assert.Empty(t, val, "%s should not have core.explain", td.Value)
			continue
		}
		assert.NotEmpty(t, val, "%s missing core.explain", td.Value)
		assert.Contains(t, val, "{sql}", "%s core.explain must include {sql}", td.Value)
	}
}

func TestTypeSupportsCDC(t *testing.T) {
	for _, tp := range []Type{TypeDbPostgres, TypeDbMySQL, TypeDbMariaDB, TypeDbSQLServer, TypeDbOracle, TypeDbMongoDB} {
		assert.True(t, tp.SupportsCDC(), tp)
	}
	for _, tp := range []Type{TypeDbSQLite, TypeDbDuckDb, TypeDbSnowflake} {
		assert.False(t, tp.SupportsCDC(), tp)
	}
}

func TestTypeSupportsSQLUpdate(t *testing.T) {
	for _, tp := range []Type{TypeDbPostgres, TypeDbSnowflake, TypeDbDuckLake, TypeDbDynamoDB} {
		assert.True(t, tp.SupportsSQLUpdate(), tp)
	}
	for _, tp := range []Type{TypeDbIceberg, TypeDbScyllaDB, TypeDbMongoDB} {
		assert.False(t, tp.SupportsSQLUpdate(), tp)
	}
}

func TestFirebirdTemplate(t *testing.T) {
	fb := Type("firebird")
	tpl, err := fb.Template(true)
	require.NoError(t, err)

	own, err := fb.Template(false) // keys that firebird.yaml defines itself
	require.NoError(t, err)
	require.NotEmpty(t, own.Metadata)
	ownKeys := map[string]map[string]string{"metadata": own.Metadata, "analysis": own.Analysis}

	reservedAlias := regexp.MustCompile(`(?i)as (position|count|value|year|month|day)\b`)
	for group, vals := range map[string]map[string]string{"metadata": tpl.Metadata, "analysis": tpl.Analysis} {
		for key, val := range vals {
			if _, ok := ownKeys[group][key]; !ok {
				continue
			}
			assert.NotContains(t, val, "'main'", "%s.%s", group, key)
			assert.False(t, reservedAlias.MatchString(val), "unquoted reserved alias in %s.%s", group, key)
		}
	}
	assert.Contains(t, tpl.Value("metadata.row_count_estimates"), `as "count"`)
	assert.Contains(t, tpl.Value("metadata.schemata"), `'false'`)

	limitKeys := []string{"limit", "limit_offset", "limit_sql", "incremental_select_limit", "incremental_select_limit_offset"}
	for _, key := range limitKeys {
		val := tpl.Value("core." + key)
		assert.Contains(t, val, "first {limit}", key)
		assert.NotContains(t, val, " limit {limit}", key)
		if strings.HasSuffix(key, "_offset") || key == "limit_sql" {
			assert.Contains(t, val, "skip {offset}", key)
		}
	}

	assert.True(t, fb.Schemaless())
	assert.True(t, fb.DBNameUpperCase())
	assert.False(t, TypeDbPostgres.Schemaless())
	assert.False(t, TypeDbSQLite.Schemaless())
}

func TestFirebirdTemplateWideTypes(t *testing.T) {
	tpl, err := Type("firebird").Template(true)
	require.NoError(t, err)

	for _, key := range []string{"columns", "columns_full", "schemata", "ddl_table"} {
		val := tpl.Metadata[key]
		for _, want := range []string{
			"when 23 then 'BOOLEAN'", "when 24 then 'DECFLOAT(16)'", "when 25 then 'DECFLOAT(34)'",
			"when 26 then", "else 'INT128'", "when 28 then 'TIME WITH TIME ZONE'",
			"when 29 then 'TIMESTAMP WITH TIME ZONE'",
			"else 'SMALLINT'", "else 'INTEGER'", "else 'BIGINT'",
		} {
			assert.Contains(t, val, want, "metadata.%s", key)
		}
		// scaled integers (types 7, 8, 16, 26) report NUMERIC/DECIMAL with precision and scale
		assert.Equal(t, 4, strings.Count(val, "when 1 then 'NUMERIC('"), "metadata.%s", key)
		assert.Equal(t, 4, strings.Count(val, "when 2 then 'DECIMAL('"), "metadata.%s", key)
	}

	assert.Contains(t, tpl.Metadata["columns"], "RDB$FIELD_TYPE = 26 and coalesce(f.RDB$FIELD_PRECISION, 0) = 0 then 38")

	assert.Equal(t, "decimal", tpl.NativeTypeMap["int128"])
	assert.Equal(t, "float", tpl.NativeTypeMap["decfloat"])
	assert.Equal(t, "bool", tpl.NativeTypeMap["boolean"])
	assert.Equal(t, "timez", tpl.NativeTypeMap["time with time zone"])
	assert.Equal(t, "timestampz", tpl.NativeTypeMap["timestamp with time zone"])
}

func TestColumnsTemplateIsGenerated(t *testing.T) {
	get := func(tp Type) map[string]string {
		tpl, err := tp.Template(true)
		require.NoError(t, err, tp)
		return tpl.Metadata
	}

	for _, tp := range []Type{TypeDbSQLServer, TypeDbAzure, TypeDbMySQL, TypeDbMariaDB, TypeDbPostgres, TypeDbOracle} {
		assert.Contains(t, get(tp)["columns"], "as is_generated", tp)
	}
	for _, tp := range []Type{TypeDbSQLServer, TypeDbOracle} {
		assert.Contains(t, get(tp)["columns_synonym"], "as is_generated", tp)
	}

	assert.NotContains(t, get(TypeDbSQLServer)["columns"], "'timestamp'")
	assert.NotContains(t, get(TypeDbMySQL)["columns"], "'%GENERATED%'")
	assert.NotContains(t, get(TypeDbMariaDB)["columns"], "'%GENERATED%'")
	assert.NotContains(t, get(TypeDbPostgres)["columns"], "attgenerated")

	for _, tp := range []Type{TypeDbStarRocks, TypeDbRedshift} {
		assert.NotContains(t, get(tp)["columns"], "is_generated", tp)
	}
}
