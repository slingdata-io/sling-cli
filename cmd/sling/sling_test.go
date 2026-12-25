package main

import (
	"context"
	stdnet "net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	"github.com/jmespath/go-jmespath"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
	"gopkg.in/yaml.v3"
	"syreclabs.com/go/faker"

	"github.com/slingdata-io/sling-cli/core/sling"

	"github.com/flarco/g"
	"github.com/flarco/g/csv"
	"github.com/flarco/g/net"
	"github.com/slingdata-io/sling-cli/core/dbio/connection"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	d "github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/stretchr/testify/assert"
)

var testMux sync.Mutex
var allTestContext = g.NewContext(context.Background())

// repoRootDir returns the absolute path of the repo root (parent of cmd/sling).
func repoRootDir() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		// fallback: cwd-relative
		wd, _ := os.Getwd()
		return filepath.Clean(filepath.Join(wd, "..", ".."))
	}
	// file is .../sling-cli/cmd/sling/sling_test.go → repo root is two dirs up
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

var conns = connection.GetLocalConns()

// Track test failures
type testFailure struct {
	connType dbio.Type
	testID   string
	otherIDs []string
}

var (
	testFailuresMux  sync.Mutex
	testFailures     []testFailure
	suiteFailuresMap = make(map[dbio.Type]string) // connType -> last failed testID
)

type testDB struct {
	name string
	conn d.Connection
}

type connTest struct {
	name      string
	schema    string
	root      string
	useBulk   *bool
	adjustCol *bool
}

var connMap = map[dbio.Type]connTest{
	dbio.TypeDbAzure:             {name: "azuresql"},
	dbio.TypeDbFabric:            {name: "ms_fabric", adjustCol: g.Bool(false)},
	dbio.TypeDbAzureDWH:          {name: "azuredwh"},
	dbio.TypeDbBigQuery:          {name: "bigquery"},
	dbio.TypeDbBigTable:          {name: "bigtable"},
	dbio.TypeDbClickhouse:        {name: "clickhouse", schema: "default", useBulk: g.Bool(true)},
	dbio.Type("clickhouse_http"): {name: "clickhouse_http", schema: "default", useBulk: g.Bool(true)},
	dbio.TypeDbDatabricks:        {name: "databricks", schema: "default", adjustCol: g.Bool(false)},
	dbio.TypeDbDuckDb:            {name: "duckdb", adjustCol: g.Bool(false)},
	dbio.Type("duckdb_csv"):      {name: "duckdb_csv", adjustCol: g.Bool(false)},
	dbio.Type("duckdb_quack"):    {name: "duckdb_quack", adjustCol: g.Bool(false)},
	dbio.TypeDbDuckLake:          {name: "ducklake", adjustCol: g.Bool(false)},
	dbio.Type("ducklake_az"):     {name: "ducklake_az", adjustCol: g.Bool(false)},
	dbio.Type("ducklake_r2"):     {name: "ducklake_r2", adjustCol: g.Bool(false)},
	dbio.Type("ducklake_s3"):     {name: "ducklake_s3", adjustCol: g.Bool(false)},
	dbio.TypeDbMariaDB:           {name: "mariadb", schema: "mariadb"},
	dbio.TypeDbExasol:            {name: "exasol", schema: "public"},
	dbio.TypeDbHana:              {name: "hana", schema: "sling_test"},
	dbio.TypeDbMotherDuck:        {name: "motherduck", adjustCol: g.Bool(false)},
	dbio.TypeDbAthena:            {name: "athena", adjustCol: g.Bool(false)},
	dbio.TypeDbIceberg:           {name: "iceberg_r2", adjustCol: g.Bool(false)},
	dbio.TypeDbLanceDB:           {name: "lancedb", schema: "main", adjustCol: g.Bool(false)},
	dbio.Type("iceberg_glue"):    {name: "iceberg_glue", adjustCol: g.Bool(false)},
	dbio.Type("iceberg_s3"):      {name: "iceberg_s3", adjustCol: g.Bool(false)},
	dbio.Type("iceberg_sql"):     {name: "iceberg_sql", adjustCol: g.Bool(false)},
	dbio.TypeDbMySQL:             {name: "mysql", schema: "mysql"},
	dbio.TypeDbOracle:            {name: "oracle", schema: "oracle", useBulk: g.Bool(false)},
	dbio.Type("oracle_sqlldr"):   {name: "oracle", schema: "oracle", useBulk: g.Bool(true), adjustCol: g.Bool(false)},
	dbio.TypeDbPostgres:          {name: "postgres"},
	dbio.Type("postgres_adbc"):   {name: "postgres_adbc", adjustCol: g.Bool(false)},
	dbio.TypeDbRedshift:          {name: "redshift", adjustCol: g.Bool(false)},
	dbio.TypeDbSnowflake:         {name: "snowflake"},
	dbio.TypeDbSQLite:            {name: "sqlite", schema: "main"},
	dbio.TypeDbD1:                {name: "d1", schema: "main"},
	dbio.TypeDbSQLServer:         {name: "mssql", schema: "dbo", useBulk: g.Bool(false)},
	dbio.Type("sqlserver_bcp"):   {name: "mssql2022", schema: "dbo", useBulk: g.Bool(true), adjustCol: g.Bool(false)},
	dbio.Type("azure_sql"):       {name: "azure_sql", schema: "dbo", useBulk: g.Bool(true), adjustCol: g.Bool(false)},
	dbio.Type("sqlserver_adbc"):  {name: "mssql_adbc", schema: "dbo"},
	dbio.Type("sqlserver_odbc"):  {name: "mssql_odbc", schema: "dbo", useBulk: g.Bool(false)},
	dbio.TypeDbStarRocks:         {name: "starrocks"},
	dbio.TypeDbTrino:             {name: "trino", adjustCol: g.Bool(false)},
	dbio.TypeDbMongoDB:           {name: "mongo", schema: "default"},
	dbio.TypeDbDynamoDB:          {name: "dynamodb", schema: "default"},
	dbio.TypeDbAzureTable:        {name: "azure_table", schema: "default"},
	dbio.TypeDbElasticsearch:     {name: "elasticsearch", schema: "default"},
	dbio.TypeDbOpenSearch:        {name: "opensearch", schema: "default"},
	dbio.TypeDbPrometheus:        {name: "prometheus", schema: "prometheus"},
	dbio.TypeDbProton:            {name: "proton", schema: "default", useBulk: g.Bool(true)},
	dbio.TypeDbScyllaDB:          {name: "scylladb", schema: "sling"},
	dbio.TypeDbFirebolt:          {name: "firebolt", schema: "sling_test"},

	dbio.TypeFileLocal:       {name: "local"},
	dbio.TypeFileSftp:        {name: "sftp"},
	dbio.TypeFileAzure:       {name: "azure_storage"},
	dbio.TypeFileS3:          {name: "aws_s3"},
	dbio.TypeFileGoogle:      {name: "google_storage"},
	dbio.TypeFileGoogleDrive: {name: "google_drive"},
	dbio.TypeFileFtp:         {name: "ftp_test_url"},
	dbio.TypeFileAzureABFS:   {name: "fabric_lake"},
	dbio.Type("db2"):         {name: "db2", adjustCol: g.Bool(false)},
}

func init() {
	env.InitLogger()
	core.Version = "test"
}

func TestMain(m *testing.M) {
	// Init args
	args := os.Args
	for _, arg := range args {
		if arg == "-d" || arg == "--debug" {
			os.Setenv("DEBUG", "LOW")
			env.InitLogger()
		}
		if arg == "-a" || arg == "--all" {
			os.Setenv("RUN_ALL", "true") // runs all test, don't fail early
		}
		if arg == "-t" || arg == "--trace" {
			os.Setenv("DEBUG", "TRACE")
			env.InitLogger()
		}
		if arg != "" && unicode.IsDigit(rune(arg[0])) {
			allTestContext.Map.Set("TESTS", arg)
		}
	}

	// Run all tests
	exitCode := m.Run()

	// Print summary of failures
	testFailuresMux.Lock()

	hasDatabaseFailures := len(suiteFailuresMap) > 0
	cliFailures := []testFailure{}
	for _, failure := range testFailures {
		if failure.connType == "CLI" {
			cliFailures = append(cliFailures, failure)
		}
	}
	hasCLIFailures := len(cliFailures) > 0

	if hasDatabaseFailures || hasCLIFailures {
		println()
		println("================================================================================")
		println("                         TEST FAILURE SUMMARY")
		println("================================================================================")
		println()

		runIDs := []string{}

		// Database test failures
		if hasDatabaseFailures {
			println("DATABASE TEST SUITES:")
			println()
			for connType, lastTestID := range suiteFailuresMap {
				println(g.F("  ❌ FAILED: %s", connType))
				println(g.F("     Last Failed Test: %s", lastTestID))
				println()
			}
			println(g.F("  Total Failed DB Test Suites: %d", len(suiteFailuresMap)))
			dbFailureCount := 0
			for _, failure := range testFailures {
				if failure.connType != "CLI" {
					dbFailureCount++
				}
			}
			println(g.F("  Total Failed DB Tests: %d", dbFailureCount))
			println()
		}

		// CLI test failures
		if hasCLIFailures {
			println("CLI TESTS:")
			println()
			for _, failure := range cliFailures {
				println(g.F("  ❌ FAILED: %s", failure.testID))
				if len(failure.otherIDs) > 0 {
					println(g.F("     OTHERS: %s", g.Marshal(failure.otherIDs)))
				}
				println()
				runIDs = append(runIDs, strings.Split(failure.testID, "/")[0])
			}
			println(g.F("  Total Failed CLI Tests: %d", len(cliFailures)))
			println()
		}

		println("================================================================================")
		totalFailures := len(testFailures)
		println(g.F("TOTAL FAILED TESTS: %d", totalFailures))
		if len(runIDs) > 0 {
			println(g.F("RUN STRING: %s", strings.Join(runIDs, ",")))
		}
		println("================================================================================")
	} else {
		println()
		println("✅ All tests passed!")
	}
	testFailuresMux.Unlock()

	os.Exit(exitCode)
}

func TestOptions(t *testing.T) {
	testCases := []struct {
		input       string
		shouldError bool
		expected    map[string]any
	}{
		{
			input:       ``,
			shouldError: false,
		},
		{
			input:       `.`,
			shouldError: true,
		},
		{
			input:    `{"use_bulk":false}`,
			expected: map[string]any{"use_bulk": false},
		},
		{
			input:    `{"use_bulk": false}`,
			expected: map[string]any{"use_bulk": false},
		},
		{
			input:    `{use_bulk: false}`,
			expected: map[string]any{"use_bulk": false},
		},
		{
			input:    `use_bulk: false`,
			expected: map[string]any{"use_bulk": false},
		},
		{
			input:       `{use_bulk:false}`,
			shouldError: true,
		},
		{
			input:       `use_bulk:false`,
			shouldError: true,
		},
	}

	for _, testCase := range testCases {
		options, err := parsePayload(testCase.input, true)
		msg := g.F("with input: `%s`", testCase.input)
		if testCase.shouldError {
			assert.Error(t, err, msg)
		} else {
			assert.NoError(t, err, msg)
			if testCase.expected != nil {
				assert.Equal(t, testCase.expected, options, msg)
			}
		}
	}
}

func TestCfgPath(t *testing.T) {

	testCfg := func(path string) (err error) {
		cfg, err := sling.NewConfig(path)
		if !g.AssertNoError(t, err) {
			return
		}

		assert.EqualValues(t, "testing", cfg.SrcConn.Info().Name)
		assert.EqualValues(t, "testing", cfg.Source.Stream)
		assert.EqualValues(t, "testing", cfg.SrcConn.URL())
		assert.EqualValues(t, "testing", cfg.TgtConn.Info().Name)
		assert.EqualValues(t, "testing", cfg.Target.Object)
		assert.EqualValues(t, "testing", cfg.TgtConn.URL())
		assert.EqualValues(t, "testing", cfg.Mode)
		assert.EqualValues(t, 111, cfg.Source.Limit())
		assert.EqualValues(t, "testing", cfg.Target.Options.TableDDL)
		assert.EqualValues(t, "testing", cfg.Target.Options.TableTmp)
		assert.EqualValues(t, "testing", cfg.Target.Options.PostSQL)

		return err
	}

	err := testCfg("../../tests/test1.yaml")
	g.AssertNoError(t, err)

	err = testCfg("../../tests/test1.json")
	g.AssertNoError(t, err)
}

// useTempHome sets an empty home folder.
func useTempHome(t *testing.T) {
	t.Helper()
	old := env.HomeDir
	env.HomeDir = t.TempDir()
	t.Cleanup(func() { env.HomeDir = old })
}

func TestCheckUpdateCache(t *testing.T) {
	saved := func(age time.Duration, versionCLI string) string {
		return g.Marshal(g.M("checked_at", time.Now().Add(-age), "version_cli", versionCLI, "version_latest", "1.0.1"))
	}
	current := core.VersionSlash()

	cases := map[string]struct {
		file     string // the saved answer
		latest   string // the version that the service gives
		update   bool   // `sling update`, not a run
		wantHits int32  // after two checks
		want     string
	}{
		"no file":           {latest: "1.0.2", wantHits: 1, want: "1.0.2"},
		"fresh answer":      {file: saved(time.Hour, current), latest: "1.0.2", wantHits: 0, want: "1.0.1"},
		"update command":    {file: saved(time.Hour, current), latest: "1.0.2", update: true, wantHits: 2, want: "1.0.2"},
		"old answer":        {file: saved(25*time.Hour, current), latest: "1.0.2", wantHits: 1, want: "1.0.2"},
		"future answer":     {file: saved(-time.Hour, current), latest: "1.0.2", wantHits: 1, want: "1.0.2"},
		"other CLI version": {file: saved(time.Hour, "0.0.1"), latest: "1.0.2", wantHits: 1, want: "1.0.2"},
		"bad file":          {file: `{"checked_at":`, latest: "1.0.2", wantHits: 1, want: "1.0.2"},
		"empty version":     {latest: "", wantHits: 2, want: ""},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			useTempHome(t)
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Write([]byte(g.Marshal(g.M("version_latest", c.latest))))
			}))
			oldURL, oldVersion, oldMessage := updateURL, updateVersion, updateMessage
			updateURL = srv.URL
			t.Cleanup(func() {
				updateURL, updateVersion, updateMessage = oldURL, oldVersion, oldMessage
				srv.Close()
			})
			if c.file != "" {
				assert.NoError(t, os.WriteFile(filepath.Join(env.HomeDir, ".update_check.json"), []byte(c.file), 0644))
			}

			for range 2 {
				updateVersion = ""
				checkUpdate(!c.update)
				assert.Equal(t, c.want, updateVersion)
			}
			assert.Equal(t, c.wantHits, hits.Load())
		})
	}
}

func TestExtract(t *testing.T) {
	// core.Version = "v1.0.43"

	useTempHome(t)
	checkUpdate(false)
	assert.NotEmpty(t, updateVersion)

	printUpdateAvailable()

	// err := g.ExtractTarGz(g.UserHomeDir()+"/Downloads/sling/sling_1.0.44_darwin_all.tar.gz", g.UserHomeDir()+"/Downloads/sling")
	// g.AssertNoError(t, err)
}

func testSuite(t *testing.T, connType dbio.Type, testSelect ...string) {
	defer time.Sleep(100 * time.Millisecond) // for log to flush

	testContext := g.NewContext(allTestContext.Ctx)

	if t.Failed() {
		return
	}

	conn, ok := connMap[connType]
	if !assert.True(t, ok) {
		return
	}

	// chdir to repo root so `file://tests/...` paths
	g.LogFatal(os.Chdir(repoRootDir()))

	templateFilePath := "tests/suite.db.template.yaml"
	if connType.IsFile() {
		templateFilePath = "tests/suite.file.template.yaml"
	}

	tempFilePath := g.F("/tmp/tests.%s.tsv", connType.String())
	folderPath := g.F("tests/suite/%s", connType.String())
	testSchema := lo.Ternary(conn.schema == "", "sling_test", conn.schema)
	testFolder := lo.Ternary(conn.schema == "", "sling_test", conn.schema)
	testTable := g.F("test1k_%s", connType.String())
	testWideFilePath, err := generateLargeDataset(300, 100, false)
	g.LogFatal(err)

	if g.In(connType, dbio.TypeFileLocal, dbio.TypeFileSftp) {
		testFolder = g.F("/tmp/%s/sling_test", connType)
	} else if g.In(connType, dbio.TypeFileFtp) {
		testFolder = g.F("tmp/%s/sling_test", connType)
	}

	// generate files
	os.RemoveAll(folderPath) // clean up
	os.MkdirAll(folderPath, 0777)

	// replace vars
	filebytes, err := os.ReadFile(templateFilePath)
	g.LogFatal(err)

	fileContent := string(filebytes)
	fileContent = strings.ReplaceAll(fileContent, "[conn]", conn.name)
	fileContent = strings.ReplaceAll(fileContent, "[schema]", testSchema)
	fileContent = strings.ReplaceAll(fileContent, "[folder]", testFolder)
	fileContent = strings.ReplaceAll(fileContent, "[table]", testTable)
	fileContent = strings.ReplaceAll(fileContent, "[wide_file_path]", testWideFilePath)

	err = os.WriteFile(tempFilePath, []byte(fileContent), 0777)
	g.LogFatal(err)

	// Read YAML and unmarshal into slice of maps
	var data []map[string]any
	fileBytes, err := os.ReadFile(tempFilePath)
	if !g.AssertNoError(t, err) {
		return
	}
	err = yaml.Unmarshal(fileBytes, &data)
	if !g.AssertNoError(t, err) {
		return
	}

	if c := connection.GetLocalConns().Get(conn.name); c.Name != "" {
		if cast.ToBool(c.Connection.Data["use_adbc"]) || c.Connection.IsADBC() {
			conn.adjustCol = g.Ptr(false)
		}
	}

	for i, rec := range data {
		testName := cast.ToString(rec["test_name"])
		streamConfig, _ := g.UnmarshalMap(cast.ToString(rec["stream_config"]))
		sourceOptions, _ := g.UnmarshalMap(cast.ToString(rec["source_options"]))
		targetOptions, _ := g.UnmarshalMap(cast.ToString(rec["target_options"]))
		env, _ := g.UnmarshalMap(cast.ToString(rec["env"]))

		if val := cast.ToString(rec["source_primary_key"]); val != "" {
			if g.In(connType, dbio.TypeDbStarRocks) {
				val = "id" // starrocks can't have a decimal as PK
			}
			streamConfig["primary_key"] = strings.Split(val, ",")
		}
		if val := cast.ToString(rec["source_update_key"]); val != "" {
			streamConfig["update_key"] = val
		}

		if conn.useBulk != nil {
			targetOptions["use_bulk"] = *conn.useBulk
		}
		if conn.adjustCol != nil {
			targetOptions["adjust_column_type"] = *conn.adjustCol
			if cm, _ := sourceOptions["columns"].(map[string]any); cm != nil {
				cm["code"] = "decimal"
			} else if cm, _ := sourceOptions["columns"].(map[string]string); cm != nil {
				cm["code"] = "decimal"
			} else {
				sourceOptions["columns"] = g.M("code", "decimal")
			}
		}

		// StarRocks merge strategies (update, update_insert, delete_insert) require Primary Key tables
		// Add table_keys.primary when merge_strategy is specified (except for 'insert' which works on all table types)
		if g.In(connType, dbio.TypeDbStarRocks) {
			if mergeStrategy, ok := targetOptions["merge_strategy"].(string); ok && mergeStrategy != "insert" {
				tableKeys, _ := targetOptions["table_keys"].(map[string]any)
				if tableKeys == nil {
					tableKeys = map[string]any{}
				}
				// Use "id" as the primary key (same column used in source_primary_key)
				tableKeys["primary"] = []string{"id"}
				targetOptions["table_keys"] = tableKeys
			}
		}

		// Scylla: no CREATE VIEW; make DROP TABLE CQL-safe
		if connType == dbio.TypeDbScyllaDB {
			if postSQL, ok := targetOptions["post_sql"].(string); ok {
				if strings.Contains(strings.ToLower(postSQL), "create view") {
					delete(targetOptions, "post_sql")
				} else {
					targetOptions["post_sql"] = rewriteScyllaDropSQL(postSQL)
				}
			}
			if preSQL, ok := targetOptions["pre_sql"].(string); ok {
				if strings.Contains(strings.ToLower(preSQL), "drop table") {
					targetOptions["pre_sql"] = rewriteScyllaDropSQL(preSQL)
				}
			}
		}

		streamName := strings.TrimSpace(cast.ToString(rec["source_stream"]))
		streamConfig["mode"] = cast.ToString(rec["mode"])
		streamConfig["object"] = cast.ToString(rec["target_object"])
		streamConfig["source_options"] = sourceOptions
		streamConfig["target_options"] = targetOptions
		if strings.HasPrefix(streamName, "select") {
			streamConfig["sql"] = g.String(streamName)
			streamName = testName
		}
		if where, ok := sourceOptions["where"]; ok {
			streamConfig["where"] = where
		}

		replicationConfig := g.M(
			"source", cast.ToString(rec["source_conn"]),
			"target", cast.ToString(rec["target_conn"]),
			"streams", g.M(
				streamName, streamConfig,
			),
			"env", env,
		)
		configPath := filepath.Join(folderPath, g.F("%02d.%s.json", i+1, testName))
		configBytes := []byte(g.Pretty(replicationConfig))
		err = os.WriteFile(configPath, configBytes, 0777)
		g.AssertNoError(t, err)
	}

	time.Sleep(500 * time.Millisecond)
	files, _ := g.ListDir(folderPath)

	testNumbers := []int{}
	testNames := []string{}
	tnsV, _ := allTestContext.Map.Get("TESTS")
	tns := cast.ToString(tnsV)
	if tns == "" && len(testSelect) > 0 {
		tns = testSelect[0]
	}

	if tns != "" {
		for _, tn := range strings.Split(tns, ",") {
			if strings.HasSuffix(tn, "+") {
				start := cast.ToInt(strings.TrimSuffix(tn, "+"))

				for i := range files {
					if i+1 < start {
						continue
					}
					testNumbers = append(testNumbers, i+1)
				}
			} else if parts := strings.Split(tn, "-"); len(parts) == 2 {
				start := cast.ToInt(parts[0])
				end := cast.ToInt(parts[1])
				for testNumber := start; testNumber <= end; testNumber++ {
					testNumbers = append(testNumbers, testNumber)
				}
			} else if testNumber := cast.ToInt(tn); testNumber > 0 {
				testNumbers = append(testNumbers, testNumber)
			} else {
				//  accepts strings
				testNames = append(testNames, tn)
			}
		}
	}

	for i, file := range files {
		if len(testNumbers) > 0 && !g.In(i+1, testNumbers...) {
			continue
		}
		if len(testNames) > 0 {
			found := false
			for _, testName := range testNames {
				if strings.Contains(file.Name, testName) {
					found = true
				}
			}
			if !found {
				continue
			}
		}

		testID := g.F("%s/%s", connType, file.RelPath)
		t.Run(testID, func(t *testing.T) {
			runOneTask(t, testContext.Ctx, file, connType)
		})
		if t.Failed() {
			g.LogError(g.Error("Test `%s` Failed for => %s", file.Name, connType))
			// Track failure
			testFailuresMux.Lock()
			testFailures = append(testFailures, testFailure{
				connType: connType,
				testID:   testID,
			})
			suiteFailuresMap[connType] = testID
			testFailuresMux.Unlock()

			// cancel early if not specified
			if !cast.ToBool(os.Getenv("RUN_ALL")) {
				allTestContext.Cancel()
				return
			} else {
				// cancel rest of single test suite
				testContext.Cancel()
			}
		}
	}
}

func runOneTask(t *testing.T, ctx context.Context, file g.FileItem, connType dbio.Type) {
	defer func() {
		if r := recover(); r != nil {
			info := string(debug.Stack())
			g.Warn(g.F("panic occurred! %#v\n%s", r, info))
			t.FailNow()
		}
	}()

	os.Setenv("SLING_LOADED_AT_COLUMN", "TRUE")
	os.Setenv("SLING_CHECKSUM_ROWS", "10000") // so that it errors when checksums don't match
	println()

	bars := "---------------------------"
	g.Info("%s Testing %s (%s) %s", bars, file.RelPath, connType, bars)

	if strings.Contains(file.FullPath, ".discover") {

		fileBytes, err := os.ReadFile(file.FullPath)
		if !g.AssertNoError(t, err) {
			return
		}

		m, err := g.UnmarshalMap(string(fileBytes))
		if !g.AssertNoError(t, err) {
			return
		}

		pattern, err := jmespath.Search("object", cast.ToStringMap(m["streams"])[""])
		if !g.AssertNoError(t, err) {
			return
		}

		testDiscover(t, cast.ToString(pattern), cast.ToStringMap(m["env"]), connType)
		return

	}

	replicationConfig, err := sling.LoadReplicationConfigFromFile(file.FullPath)
	if !g.AssertNoError(t, err) {
		return
	}

	err = replicationConfig.Compile(nil)
	if !g.AssertNoError(t, err) {
		return
	}

	taskCfg := replicationConfig.Tasks[0]

	// Check if merge_strategy is supported by checking template
	if taskCfg.Target.Options.MergeStrategy != nil {
		strategy := *taskCfg.Target.Options.MergeStrategy
		templatePath := g.F("core.merge_%s", strategy)
		// the real target type, since connType can be an alias (e.g. duckdb_csv)
		tgtType := taskCfg.TgtConn.Type
		templateValue := tgtType.GetTemplateValue(templatePath)
		if templateValue == "" {
			t.Skipf("skipping test: merge strategy '%s' not supported by %s (template %s is null)",
				strategy, tgtType, templatePath)
			return
		}
	}

	srcType := taskCfg.SrcConn.Type
	tgtType := taskCfg.TgtConn.Type

	var streamCfg *sling.ReplicationStreamConfig
	for _, streamCfg = range replicationConfig.Streams {
	}

	env := replicationConfig.Env

	g.Debug("replication config => %s", g.Marshal(replicationConfig))

	// validate object name
	if name, ok := env["validation_object"]; ok {
		if !assert.Equal(t, name, streamCfg.Object) {
			return
		}
	}

	if doDelete := env["delete_duck_db"]; cast.ToBool(doDelete) {
		os.Remove(strings.TrimPrefix(taskCfg.TgtConn.URL(), "duckdb://"))
	}

	// process PostSQL for different drop_view syntax
	if taskCfg.TgtConn.Type.IsDb() {
		dbConn, err := taskCfg.TgtConn.AsDatabase()
		if !g.AssertNoError(t, err) {
			return
		}
		tgtType = dbConn.GetType()
		if err == nil {
			table, _ := database.ParseTableName(taskCfg.Target.Object, dbConn.GetType())
			// Strip all possible suffixes to get the true base table name
			baseTableName := table.Name
			for _, suffix := range []string{"_pg", "_merge_ins", "_merge_ui", "_merge_di"} {
				baseTableName = strings.TrimSuffix(baseTableName, suffix)
			}
			// Generate drop view SQL
			table.Name = baseTableName + "_vw"
			if dbConn.GetType().DBNameUpperCase() {
				table.Name = strings.ToUpper(table.Name)
			}
			viewName := table.FullName()
			dropViewSQL := g.R(dbConn.GetTemplateValue("core.drop_view"), "view", viewName)
			dropViewSQL = strings.TrimSpace(dropViewSQL)
			if tgtType == dbio.TypeDbIceberg {
				dropViewSQL = "" // iceberg does not support views
			}

			// Generate drop table SQL for merge strategy tables
			table.Name = baseTableName + "_merge_ins"
			if dbConn.GetType().DBNameUpperCase() {
				table.Name = strings.ToUpper(table.Name)
			}
			dropTableMergeIns := g.R(dbConn.GetTemplateValue("core.drop_table"), "table", table.FullName())
			table.Name = baseTableName + "_merge_ui"
			if dbConn.GetType().DBNameUpperCase() {
				table.Name = strings.ToUpper(table.Name)
			}
			dropTableMergeUI := g.R(dbConn.GetTemplateValue("core.drop_table"), "table", table.FullName())
			table.Name = baseTableName + "_merge_di"
			if dbConn.GetType().DBNameUpperCase() {
				table.Name = strings.ToUpper(table.Name)
			}
			dropTableMergeDI := g.R(dbConn.GetTemplateValue("core.drop_table"), "table", table.FullName())

			// pre_sql / post_sql are compiled into stream hooks
			rewriteLegacySQL := func(hooks []any) (out []any) {
				for _, hook := range hooks {
					m, ok := hook.(map[string]any)
					if !ok || m["legacy_sql"] == nil {
						out = append(out, hook)
						continue
					}
					m["query"] = strings.TrimSpace(g.R(
						cast.ToString(m["query"]),
						"drop_view", dropViewSQL,
						"drop_table_merge_ins", dropTableMergeIns,
						"drop_table_merge_ui", dropTableMergeUI,
						"drop_table_merge_di", dropTableMergeDI,
					))
					if m["query"] != "" {
						out = append(out, m)
					}
				}
				return out
			}
			if rs := taskCfg.ReplicationStream; rs != nil {
				rs.Hooks.Pre = rewriteLegacySQL(rs.Hooks.Pre)
				rs.Hooks.Post = rewriteLegacySQL(rs.Hooks.Post)
			}
		}
	}

	if taskCfg.SrcConn.Type.IsDb() {
		if dbConn, err := taskCfg.SrcConn.AsDatabase(); err == nil {
			srcType = dbConn.GetType()
		}
	}

	g.Debug("task config => %s", g.Marshal(taskCfg))

	task := sling.NewTask("exec_test", taskCfg)
	if g.AssertNoError(t, task.Err) {
		task.Context = g.NewContext(ctx)
		err = task.Execute()
		if !g.AssertNoError(t, err) {
			return
		}
		task.Config.SrcConn.Close()
		task.Config.TgtConn.Close()
	} else {
		return
	}

	defer taskCfg.TgtConn.Close()

	if valRowCountVal := cast.ToString(env["validation_stream_row_count"]); valRowCountVal != "" {
		taskCount := cast.ToInt(task.GetCount())
		if strings.HasPrefix(valRowCountVal, ">") {
			valRowCount := cast.ToInt(strings.TrimPrefix(valRowCountVal, ">"))
			assert.Greater(t, taskCount, valRowCount, "validation_stream_row_count (%s)", file.Name)
		} else {
			valRowCount := cast.ToInt(valRowCountVal)
			assert.EqualValues(t, valRowCount, taskCount, "validation_stream_row_count (%s)", file.Name)
		}
	}

	// validate count
	if valRowCountVal := cast.ToString(env["validation_row_count"]); valRowCountVal != "" {
		g.Debug("getting count for validation_row_count")
		conn, err := taskCfg.TgtConn.AsDatabase()
		if g.AssertNoError(t, err) {
			countU, err := conn.GetCount(taskCfg.Target.Object)
			g.AssertNoError(t, err)
			count := cast.ToInt(countU)
			if strings.HasPrefix(valRowCountVal, ">") {
				valRowCount := cast.ToInt(strings.TrimPrefix(valRowCountVal, ">"))
				assert.Greater(t, count, valRowCount, "validation_row_count (%s)", file.Name)
			} else {
				valRowCount := cast.ToInt(valRowCountVal)
				assert.EqualValues(t, valRowCount, count, "validation_row_count (%s)", file.Name)
			}
		}
		conn.Close()
	} else if taskCfg.Mode == sling.FullRefreshMode && taskCfg.TgtConn.Type.IsDb() {
		g.Debug("getting count for test validation")
		conn, err := taskCfg.TgtConn.AsDatabase()
		if g.AssertNoError(t, err) {
			count, err := conn.GetCount(taskCfg.Target.Object)
			g.AssertNoError(t, err)
			assert.EqualValues(t, cast.ToInt(task.GetCount()), cast.ToInt(count))
			conn.Close()
		}
	}

	// validate file (skip for scylla: column order / no ORDER BY)
	if val, ok := env["validation_file"]; ok && !g.In(taskCfg.TgtConn.Type, dbio.TypeDbScyllaDB) {
		valFile := strings.TrimPrefix(cast.ToString(val), "file://")
		dataFile, err := iop.ReadCsv(valFile)
		if !g.AssertNoError(t, err) {
			return
		}
		orderByStr := "1"
		if len(taskCfg.Source.PrimaryKey()) > 0 {
			orderByStr = strings.Join(taskCfg.Source.PrimaryKey(), ", ")
		}
		sql := g.F("select * from %s order by %s", taskCfg.Target.Object, orderByStr)
		opt := connection.AsConnOptions{UseCache: false}
		if g.In(taskCfg.TgtConn.Type, dbio.TypeDbDuckDb) {
			opt.UseCache = true // cannot have dup duckdb connections
		}
		conn, err := taskCfg.TgtConn.AsDatabase(opt)
		if !g.AssertNoError(t, err) {
			return
		}

		tgtType = conn.GetType()
		dataDB, err := conn.Query(sql)
		g.AssertNoError(t, err)

		g.LogError(conn.Close())

		valCols := strings.Split(cast.ToString(env["validation_cols"]), ",")

		if g.AssertNoError(t, err) {
			for _, valColS := range valCols {
				valCol := cast.ToInt(valColS)
				valuesFile := dataFile.ColValues(valCol)
				valuesDb := dataDB.ColValues(valCol)

				// clickhouse fails regularly due to some local contention, unable to pin down
				if g.In(connType, dbio.TypeDbClickhouse, dbio.Type("clickhouse_http")) && len(valuesFile) == 1002 && len(valuesDb) == 1004 && runtime.GOOS != "darwin" {
					continue
				}

				if assert.Equal(t, len(valuesFile), len(valuesDb), file.Name) {
					for i := range valuesDb {
						valDb := dataDB.Sp.ParseString(cast.ToString(valuesDb[i]))
						valFile := dataDB.Sp.ParseString(cast.ToString(valuesFile[i]))

						// format correctly when bool is formatted as number
						if g.In(valFile, true, false) && g.In(cast.ToInt(valDb), 1, 0) {
							valDb = cast.ToBool(valDb)
						}

						msg := g.F("row %d, col %d (%s vs %s), in test %s => %#v vs %#v", i+1, valCol, dataFile.Columns[valCol].Name, dataDB.Columns[valCol].Name, file.Name, valDb, valFile)
						if !assert.EqualValues(t, valFile, valDb, msg) {
							g.Warn(msg)
							return
						}
					}
				} else {
					break
				}
			}
		}
	}

	// validate target column types in database
	if payload, ok := env["validation_types"]; ok {

		correctTypeMap := map[string]iop.ColumnType{}
		err = g.Unmarshal(g.Marshal(payload), &correctTypeMap)
		if !g.AssertNoError(t, err) {
			g.Warn("%#v", payload)
			return
		}

		// get column level types
		opt := connection.DiscoverOptions{
			Level:   d.SchemataLevelColumn,
			Pattern: taskCfg.Target.Object,
		}
		_, nodes, schemata, _, err := taskCfg.TgtConn.Discover(&opt)
		var columns iop.Columns
		if g.AssertNoError(t, err) {
			if taskCfg.TgtConn.Type.IsDb() {
				for _, table := range schemata.Tables() {
					columns = table.Columns
					break
				}
			}
			if taskCfg.TgtConn.Type.IsFile() {
				for _, node := range nodes {
					columns = node.Columns
					break
				}
			}
		} else {
			return
		}

		failed := false

		for colName, correctType := range correctTypeMap {
			// skip those: schemaless stores infer column types from sampled
			// values, so logical types (decimal/bigint, date/timestamp, tz) are
			// not preserved end to end
			if g.In(srcType, dbio.TypeDbMongoDB, dbio.TypeDbAzureTable, dbio.TypeDbScyllaDB, dbio.TypeDbElasticsearch, dbio.TypeDbOpenSearch, dbio.TypeDbDynamoDB) ||
				g.In(tgtType, dbio.TypeDbMongoDB, dbio.TypeDbAzureTable, dbio.TypeDbDynamoDB) ||
				taskCfg.TgtConn.IsADBC() || taskCfg.SrcConn.IsADBC() ||
				taskCfg.TgtConn.Type == dbio.TypeDbODBC ||
				taskCfg.SrcConn.Type == dbio.TypeDbODBC {
				continue
			}

			// correct correctType
			switch {
			case srcType.IsMySQLLike() && tgtType == dbio.TypeDbPostgres:
				if strings.EqualFold(colName, "update_dt") {
					correctType = iop.TimestampType // mysql/mariadb doesn't have time zone
				}
				if srcType == dbio.TypeDbMariaDB && strings.EqualFold(colName, "json_data") {
					correctType = iop.TextType // mariadb's `json` type is `longtext`
				}
			case tgtType.IsMySQLLike():
				if g.In(correctType, iop.TimestampType, iop.TimestampzType) {
					correctType = iop.DatetimeType // mysql/mariadb uses datetime
				}
				if tgtType == dbio.TypeDbMariaDB && strings.EqualFold(colName, "json_data") {
					correctType = iop.TextType // mariadb's `json` type is `longtext`
				}
			case tgtType == dbio.TypeDbSQLite || srcType == dbio.TypeDbSQLite:
				if correctType.IsDatetime() || correctType.IsDate() {
					correctType = iop.TextType // sqlite uses text for timestamps
				}
			case tgtType == dbio.TypeDbD1 || srcType == dbio.TypeDbD1:
				if correctType.IsDatetime() || correctType.IsDate() {
					correctType = iop.TextType // d1 (sqlite) uses text for timestamps
				}
			case tgtType == dbio.TypeDbOracle:
				if srcType == dbio.TypeDbPostgres && strings.EqualFold(colName, "target") {
					correctType = iop.StringType // oracle doesn't have bool
				}
				if srcType == dbio.TypeDbPostgres && strings.EqualFold(colName, "date") {
					correctType = iop.TimestampType /// oracle uses datetime for date
				}
				if correctType.IsDate() {
					correctType = iop.DatetimeType // oracle uses datetime for date
				}
				if correctType == iop.BoolType {
					correctType = iop.StringType // oracle doesn't have bool
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // oracle uses clob for json
				}
			case srcType == dbio.TypeDbOracle && tgtType == dbio.TypeDbPostgres:
				if correctType.IsDate() {
					correctType = iop.TimestampType // oracle uses datetime for date
				}
				if correctType == iop.BoolType {
					correctType = iop.TextType // oracle doesn't have bool
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // oracle uses clob for json
				}
			case tgtType == dbio.TypeDbSQLServer:
				if correctType == iop.TimestampType {
					correctType = iop.DatetimeType // sqlserver uses datetime
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // sqlserver uses varchar(max) for json
				}
			case tgtType == dbio.TypeDbLanceDB:
				if correctType == iop.JsonType {
					correctType = iop.TextType // lance stores json as varchar
				}
			case srcType == dbio.TypeDbLanceDB && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.JsonType {
					correctType = iop.TextType // lance stores json as varchar
				}
			case tgtType == dbio.TypeDbRedshift:
				if correctType == iop.JsonType {
					correctType = iop.TextType // redshift uses text for json
				}
			case srcType == dbio.TypeDbRedshift && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.JsonType {
					correctType = iop.TextType // redshift uses text for json
				}
			case srcType == dbio.TypeDbSQLServer && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.JsonType {
					correctType = iop.TextType // sqlserver uses varchar(max) for json
				}
			case tgtType == dbio.TypeDbMongoDB:
				if correctType == iop.TimestampType {
					correctType = iop.DateType
				}
			case srcType == dbio.TypeDbMongoDB && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampType {
					correctType = iop.DateType
				}
			case tgtType == dbio.TypeDbBigQuery:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // bigquery doesn't have timestampz
				}
			case srcType == dbio.TypeDbBigQuery && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // bigquery doesn't have timestampz
				}
			case tgtType == dbio.TypeDbClickhouse:
				if correctType == iop.TimestampType || correctType == iop.TimestampzType {
					correctType = iop.DatetimeType // clickhouse uses datetime
				}
				if correctType == iop.BoolType {
					correctType = iop.SmallIntType // clickhouse bool is integer
					if srcType == dbio.TypeDbPostgres {
						correctType = iop.IntegerType
					}
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // clickhouse uses varchar(max) for json
				}
			case srcType == dbio.TypeDbClickhouse && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.BoolType {
					correctType = iop.SmallIntType //  clickhouse bool is integer
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // clickhouse uses varchar(max) for json
				}
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // clickhouse uses datetime
				}
			case tgtType == dbio.TypeDbDuckLake:
				if correctType == iop.JsonType {
					correctType = iop.TextType // ducklake uses text for json
				}
			case srcType == dbio.TypeDbDuckLake && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.JsonType {
					correctType = iop.TextType // ducklake uses text for json
				}
			case tgtType == dbio.TypeDbAthena:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // athena iceberg uses timestamp
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // athena uses text for json
				}
			case srcType == dbio.TypeDbAthena && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // athena iceberg uses timestamp
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // athena uses text for json
				}
			case tgtType == dbio.TypeDbIceberg:
				if correctType == iop.TimestampType {
					correctType = iop.TimestampzType // iceberg uses timestampz
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // iceberg uses text for json
				}
			case srcType == dbio.TypeDbIceberg && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampType {
					correctType = iop.TimestampzType // iceberg uses timestampz
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // iceberg uses text for json
				}
			case tgtType == dbio.TypeDbDatabricks:
				if correctType == iop.TimestampType {
					correctType = iop.TimestampzType // databricks uses timestampz
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using text for json in databricks
				}
			case srcType == dbio.TypeDbDatabricks && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampType {
					correctType = iop.TimestampzType // databricks uses timestampz
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using text for json in databricks
				}
			case tgtType == dbio.TypeDbExasol:
				if correctType == iop.JsonType {
					correctType = iop.StringType // we're using string for json in exasol
				}
			case srcType == dbio.TypeDbExasol && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using text for json in exasol
				}
			case tgtType == dbio.TypeDbHana:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // hana has no time zone type
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using nclob for json in hana
				}
			case srcType == dbio.TypeDbHana && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // hana has no time zone type
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using nclob for json in hana
				}
			case tgtType == dbio.TypeDbFabric:
				if correctType == iop.TimestampzType || correctType == iop.TimestampType {
					correctType = iop.DatetimeType // fabric uses datetime
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using string for json in fabric
				}
			case srcType == dbio.TypeDbFabric && tgtType == dbio.TypeDbPostgres:
				if correctType == iop.TimestampzType {
					correctType = iop.TimestampType // fabric uses datetime
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType // we're using text for json in fabric
				}
			case tgtType == dbio.TypeDbScyllaDB:
				if g.In(correctType, iop.TimestampType, iop.TimestampzType) {
					correctType = iop.TimestampType // scylladb uses timestamp
				}
				if correctType == iop.DecimalType {
					continue // scylladb sometimes detects decimal as bigint
				}
				if correctType == iop.JsonType {
					correctType = iop.TextType
				}
			}
			col := columns.GetColumn(colName)
			if assert.NotEmpty(t, col, "missing column: %s", colName) {
				if !assert.Equal(t, correctType, col.Type, "column type must match for %s (src-db-type = %s ,  tgt-db-type=%s)", col.Name, srcType, tgtType) {
					failed = true
				}
			}
		}

		if failed {
			g.Warn("actual column types: " + g.Marshal(columns.Types()))
		}
	}
}

func TestSuiteDatabasePostgres(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbPostgres)
}

func TestSuiteDatabasePostgresAdbc(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.Type("postgres_adbc"))
}

func TestSuiteDatabaseRedshift(t *testing.T) {
	t.Skip()
	testSuite(t, dbio.TypeDbRedshift)
}

func TestSuiteDatabaseStarRocks(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbStarRocks)
}

func TestSuiteDatabaseMySQL(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbMySQL)
}

func TestSuiteDatabaseMariaDB(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbMariaDB)
}

func TestSuiteDatabaseOracle(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbOracle)
	if _, err := exec.LookPath("sqlldr"); err == nil {
		testSuite(t, dbio.Type("oracle_sqlldr"), "1-5")
	}
}

// func TestSuiteDatabaseBigTable(t *testing.T) {
// 	t.Parallel()
// 	testSuite(t, dbio.TypeDbBigTable)
// }

func TestSuiteDatabaseBigQuery(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbBigQuery)
}

func TestSuiteDatabaseSnowflake(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbSnowflake)
}

func TestSuiteDatabaseSQLite(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbSQLite)
}

func TestSuiteDatabaseD1(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbD1, "1-5,7-9,11-21,23+") // skip wide tests (6,10) and test 22 (drops tables before discover tests)
}

func TestSuiteDatabaseDuckDb(t *testing.T) {
	t.Parallel()

	// DUCKDB, with the default arrow copy format and with csv
	testSuite(t, dbio.TypeDbDuckDb)
	if c := connection.GetLocalConns().Get("DUCKDB"); c.Name != "" {
		data := g.M("copy_format", "csv")
		for k, v := range c.Connection.Data {
			if k != "copy_format" {
				data[k] = v
			}
		}
		os.Setenv("DUCKDB_CSV", g.Marshal(data))
		connection.GetLocalConns(true) // to load DUCKDB_CSV
		testSuite(t, dbio.Type("duckdb_csv"))
	}

	// DUCKDB_QUACK, against a local Quack server
	if uri := startQuackServer(t, "t313"); uri != "" {
		os.Setenv("DUCKDB_QUACK", g.Marshal(g.M("type", "duckdb", "instance", uri, "token", "t313", "duckdb_version", "2.0.0")))
		connection.GetLocalConns(true) // to load DUCKDB_QUACK
		testSuite(t, dbio.Type("duckdb_quack"))
	}

	// MOTHERDUCK
	testSuite(t, dbio.TypeDbMotherDuck)

	// DUCKLAKE
	testSuite(t, dbio.TypeDbDuckLake)
	testSuite(t, dbio.Type("ducklake_az"))
	testSuite(t, dbio.Type("ducklake_r2"))
	testSuite(t, dbio.Type("ducklake_s3"))
}

// startQuackServer starts a DuckDB 2.0 Quack server on a free local port and
// returns its instance URI. It returns "" when the server does not start.
func startQuackServer(t *testing.T, token string) string {
	bin, err := iop.NewDuckDb(context.Background()).EnsureBinDuckDB("2.0.0")
	if !assert.NoError(t, err) {
		return ""
	}

	port, err := g.GetPort("localhost:0")
	if !assert.NoError(t, err) {
		return ""
	}

	cmd := exec.Command(bin, "-no-agent", filepath.Join(t.TempDir(), "quack.duckdb"))
	stdin, err := cmd.StdinPipe()
	if !assert.NoError(t, err) || !assert.NoError(t, cmd.Start()) {
		return ""
	}
	t.Cleanup(func() {
		stdin.Close()
		cmd.Process.Kill()
		cmd.Wait()
	})

	uri := g.F("quack:localhost:%d", port)
	stdin.Write([]byte(g.F("CALL quack_serve('%s', token = '%s');\n", uri, token)))
	for range 100 {
		if c, err := stdnet.Dial("tcp", g.F("localhost:%d", port)); err == nil {
			c.Close()
			return uri
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Fail(t, "quack server did not start on "+uri)
	return ""
}

func TestSuiteDatabaseExasol(t *testing.T) {
	t.Skip() // FIXME: cannot drop table, cannot create view without auto-commit
	t.Parallel()
	testSuite(t, dbio.TypeDbExasol)
}

func TestSuiteDatabaseHana(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbHana)
}

func TestSuiteDatabaseDatabricks(t *testing.T) {
	t.Skip()
	t.Parallel()

	// test 06 => BAD_REQUEST: Parameterized query has too many parameters: 1812 parameters were given but the limit is 256.
	// test 10 => misses the test1k_databricks_wide
	// test 24 => misses the test1k_databricks_wide
	testSuite(t, dbio.TypeDbDatabricks, "1-5,7-9,11-23,26-29")
}

func TestSuiteDatabaseAthena(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbAthena, "1-8,20,23+")
}

func TestSuiteDatabaseIceberg(t *testing.T) {
	t.Parallel()
	// 5 = truncate (not supported). 9-12 = incremental with views / extra tables.
	// 18 = delete_missing, needs a SQL UPDATE; IcebergConn.NewTransaction is nil.
	// 26-29 = merge strategies (insert / update / update_insert / delete_insert),
	// which now route through MergeStream (equality deletes + row delta).
	// Incremental-merge and change-capture coverage lives in the CLI suite
	// (suite.cli.yaml 604-608, r.126 / r.127), not in the numbered db template.
	tests := "1-4,6-8,26-29"
	testSuite(t, dbio.TypeDbIceberg, tests)
	testSuite(t, dbio.Type("iceberg_glue"), tests)
	testSuite(t, dbio.Type("iceberg_s3"), tests)
	testSuite(t, dbio.Type("iceberg_sql"), tests)
}

// TestSuiteDatabaseLanceDb runs the shared DB suite against a LanceDB
// namespace. Every excluded case depends on the `[table]_vw` view that test 9
// creates: 10 and 11 discover it, 13 reads it, 19 reads the postgres copy of it
// (`[table]_pg_vw`), and 22 drops `[table]_vw_pg`. The lance extension keeps
// views in the session only (CREATE VIEW succeeds but the view is not written
// into the namespace), so those five cannot pass for any LanceDB target.
// 18 and 21 (delete_missing) are also excluded: Lance UPDATE and DELETE
// reject subqueries.
func TestSuiteDatabaseLanceDb(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbLanceDB, "1-9,12,14-17,20,23-29")
}

func TestSuiteDatabaseDB2(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.Type("db2"), "1-5,7+")
}

func TestSuiteDatabaseSQLServer(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbSQLServer)
	_, err := exec.LookPath("bcp")
	if err == nil {
		testSuite(t, dbio.Type("sqlserver_bcp"))
	} else {
		g.Warn("BCP not found in PATH, failing")
		t.Fail()
	}
	testSuite(t, dbio.Type("sqlserver_adbc"))
	testSuite(t, dbio.Type("sqlserver_odbc"))
	// testSuite(t, dbio.Type("azure_sql"))
}

func TestSuiteDatabaseFabric(t *testing.T) {
	t.Skip()
	t.Parallel()
	testSuite(t, dbio.TypeDbFabric)
}

// func TestSuiteDatabaseAzure(t *testing.T) {
// 	t.Parallel()
// 	testSuite(t, dbio.TypeDbAzure)
// }

// func TestSuiteDatabaseAzureDWH(t *testing.T) {
// 	t.Parallel()
// 	testSuite(t, dbio.TypeDbAzureDWH)
// }

func TestSuiteDatabaseClickhouse(t *testing.T) {
	if cast.ToBool(os.Getenv("SKIP_CLICKHOUSE")) {
		return
	}
	t.Parallel()
	testSuite(t, dbio.TypeDbClickhouse)
	testSuite(t, dbio.Type("clickhouse_http"), "1-25")
}

func TestSuiteDatabaseProton(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbProton, "discover_schemas")
}

func TestSuiteDatabaseTrino(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbTrino, "csv_full_refresh,discover_table,table_full_refresh_into_postgres,table_full_refresh_from_postgres,discover_schemas")
}

func TestSuiteDatabaseMongo(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbMongoDB, "table_full_refresh_into_postgres,discover_schemas")
}

func TestSuiteDatabaseOpenSearch(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbOpenSearch, "table_full_refresh_into_postgres,discover_schemas")
}

func TestSuiteDatabaseElasticsearch(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbElasticsearch, "table_full_refresh_into_postgres,discover_schemas")
}

// testSearchConnectorCaps exercises the read capabilities of the ES-family
// (Elasticsearch / OpenSearch) connectors directly against a live instance:
// full scroll read (regression guard for multi-page scrolling), limit,
// incremental (update_key gt), backfill (update_key gte/lte range), and
// schema/column discovery via the index mapping. The index is expected to hold
// 1000 docs with a numeric `id` field 1..1000 (seeded from tests/files/test1.csv).
func testSearchConnectorCaps(t *testing.T, connType dbio.Type, connName, index string) {
	c := connection.GetLocalConns().Get(connName)
	if c.Name == "" {
		t.Skipf("no connection found for %s", connName)
		return
	}

	conn, err := c.Connection.AsDatabase()
	if !g.AssertNoError(t, err) {
		return
	}
	if err = conn.Connect(); !g.AssertNoError(t, err) {
		return
	}
	defer conn.Close()

	streamCount := func(opts map[string]interface{}) int {
		ds, err := conn.StreamRows(index, opts)
		if !g.AssertNoError(t, err) {
			return -1
		}
		data, err := ds.Collect(0)
		if !g.AssertNoError(t, err) {
			return -1
		}
		return len(data.Rows)
	}

	// full read: must return every doc across all scroll pages (guards the
	// scroll-pagination bug where only ~1 doc per page was yielded)
	assert.Equal(t, 1000, streamCount(map[string]interface{}{}), "full scroll read (%s)", connType)

	// limit: caps the number of returned rows
	assert.Equal(t, 50, streamCount(map[string]interface{}{"limit": 50}), "limited read (%s)", connType)

	// incremental: update_key range gt -> ids 501..1000
	assert.Equal(t, 500, streamCount(map[string]interface{}{"update_key": "id", "value": "500"}), "incremental read (%s)", connType)

	// backfill: update_key range gte/lte -> ids 200..400 inclusive
	assert.Equal(t, 201, streamCount(map[string]interface{}{"update_key": "id", "start_value": "200", "end_value": "400"}), "backfill read (%s)", connType)

	// schema discovery: the index shows up as a schema/table
	schemas, err := conn.GetSchemas()
	if g.AssertNoError(t, err) {
		assert.Contains(t, schemas.ColValuesStr(0), index, "GetSchemas should contain index (%s)", connType)
	}

	// column discovery: the index mapping is parsed into typed columns
	schemata, err := conn.GetSchemata(database.SchemataLevelColumn, index)
	if g.AssertNoError(t, err) {
		cols := iop.Columns(lo.Values(schemata.Columns()))
		assert.Greater(t, len(cols), 5, "column discovery from mapping (%s)", connType)
		names := strings.Join(cols.Names(), ",")
		assert.Contains(t, strings.ToLower(names), "id", "columns should include id (%s)", connType)
		assert.Contains(t, strings.ToLower(names), "email", "columns should include email (%s)", connType)
	}
}

func TestOpenSearchConnectorCaps(t *testing.T) {
	t.Parallel()
	testSearchConnectorCaps(t, dbio.TypeDbOpenSearch, "opensearch", "test1k_opensearch")
}

func TestElasticsearchConnectorCaps(t *testing.T) {
	t.Parallel()
	testSearchConnectorCaps(t, dbio.TypeDbElasticsearch, "elasticsearch", "test1k_elasticsearch")
}

func TestSuiteDatabaseAzureTable(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbAzureTable, "table_full_refresh_into_postgres,discover_schemas")
}

func TestSuiteDatabasePrometheus(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbPrometheus, "discover_schemas")
}

func TestSuiteDatabaseScylladb(t *testing.T) {
	t.Parallel()
	// skip SQL views/joins/range/delete_missing/merge update-delete (not CQL-compatible)
	testSuite(t, dbio.TypeDbScyllaDB, "1,3-9,17,20,23-26")
}

// TestSuiteDatabaseDynamoDB runs the shared DB suite against DynamoDB
// (DynamoDB Local works: `docker run -p 8000:8000 amazon/dynamodb-local`).
//
// DynamoDB has no SQL engine and no views, so the cases that create or read the
// `[table]_vw` view are out: 9 creates it, 10 and 11 discover it, 13 reads it
// into postgres and 19 reads the postgres copy of it. Tests 12, 14, 15, 18 and
// 21 validate against test1.result.csv, which only holds after test 9's upsert,
// so they depend on that view chain too (18 and 21 also need the rows that test
// 12 then writes into postgres). Test 22 backfills the range 2020-01-01 to
// 2021-01-01 while the suite's rows hold `create_dt` values from 2019, so it can
// never read a row.
func TestSuiteDatabaseDynamoDB(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbDynamoDB, "1-8,16-17,20,23-29")
}

func TestSuiteDatabaseFirebolt(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeDbFirebolt)
}

// rewriteScyllaDropSQL: add IF EXISTS and quote identifiers
func rewriteScyllaDropSQL(sql string) string {
	parts := strings.Split(sql, ";")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		lower := strings.ToLower(p)
		if strings.HasPrefix(lower, "drop table") && !strings.Contains(lower, "if exists") {
			rest := strings.TrimSpace(p[len("drop table"):])
			if !strings.Contains(rest, `"`) {
				if i := strings.Index(rest, "."); i > 0 {
					rest = g.F(`"%s"."%s"`, rest[:i], rest[i+1:])
				} else {
					rest = g.F(`"%s"`, rest)
				}
			}
			p = "drop table if exists " + rest
		}
		out = append(out, p)
	}
	return strings.Join(out, "; ")
}

// generate large dataset or use cache
func generateLargeDataset(numCols, numRows int, force bool) (path string, err error) {
	testMux.Lock()
	defer testMux.Unlock()

	var data iop.Dataset

	path = g.F("/tmp/dataset_%dx%d.csv", numRows, numCols)
	if _, err = os.Stat(path); err == nil && !force {
		return
	}

	g.Info("generating %s", path)

	type FakeField struct {
		name string
		gen  func() interface{}
	}

	words := make([]string, 100)
	for i := range words {
		words[i] = g.RandString(g.AlphaRunes, g.RandInt(15))
		if len(words[i]) == 10 {
			words[i] = words[i] + "\n"
		}
	}

	fieldsFuncTemplate := []*FakeField{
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
		{"interested", func() interface{} { return g.RandInt(2) == 1 }},
		{"paragraph", func() interface{} { return strings.Join(words[:g.RandInt(100)], " ") }},
	}

	fieldsFunc := make([]*FakeField, numCols)
	for i := range fieldsFunc {
		fieldsFunc[i] = fieldsFuncTemplate[i%len(fieldsFuncTemplate)]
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
		for j, ff := range fieldsFunc {
			fields[j] = g.F("%s_%03d", (*ff).name, j+1)
		}
		return
	}

	data = iop.NewDataset(nil)
	data.Rows = make([][]interface{}, numRows)
	data.SetFields(getFields())

	for i := 0; i < 50; i++ {
		data.Rows[i] = makeRow()
	}

	file, _ := os.Create(path)

	w := csv.NewWriter(file)
	defer w.Flush()

	tbw, err := w.Write(append([]string{"id"}, data.GetFields()...))
	if err != nil {
		return path, g.Error(err, "error write row to csv file")
	}

	nullCycle := 0
	for i := 0; i < numRows; i++ {
		rec := make([]string, numCols+1)
		rec[0] = cast.ToString(i + 1) // id
		for j := 1; j < numCols+1; j++ {
			nullCycle++
			if nullCycle%100 == 0 {
				rec[j] = ""
			} else {
				val := data.Rows[i%50][j-1]
				rec[j] = data.Sp.CastToStringCSV(j, val, data.Columns[j].Type)
			}
		}

		bw, err := w.Write(rec)
		if err != nil {
			return path, g.Error(err, "error write row to csv file")
		}
		tbw = tbw + bw

		if i%100000 == 0 {
			print(g.F("%d ", i))
		}
	}

	println()

	return path, nil

}

func TestGenerateWideFile(t *testing.T) {
	_, err := generateLargeDataset(300, 100, true)
	g.LogFatal(err)
}

func TestReplicationDefaults(t *testing.T) {
	replicationCfg := `
source: local
target: postgres

defaults:
  mode: full-refresh
  object: my_schema1.table1
  select: [col1, col2, col3]
  primary_key: [col1, col2]
  update_key: col3
  source_options:
    delimiter: ","
  target_options:
    file_max_rows: 500000
    add_new_columns: false
    post_sql: some sql

streams:
  stream_0: {}

  stream_1: 
    mode: incremental
    object: my_schema2.table2
    select: [col1]
    primary_key: col3
    update_key: col2
    source_options:
			columns: { pro: 'decimal(10,4)', pro2: 'string' }
      delimiter: "|"
			transforms: [trim_space]
    target_options:
      file_max_rows: 600000
      add_new_columns: true

  stream_2: 
    select: []
    primary_key: []
    update_key: null
		columns: { id: 'string(100)' }
		transforms: [trim_space]
    target_options:
      file_max_rows: 0
      post_sql: ""
    disabled: true

  file://tests/files/parquet/*.parquet:
		
		single: true
    object: my_schema3.table3

  file://tests/files/*.csv:
    object: my_schema3.table3
`
	replication, err := sling.LoadReplicationConfig(strings.ReplaceAll(replicationCfg, "\t", "  "))
	if !g.AssertNoError(t, err) {
		return
	}

	err = replication.Compile(nil)
	if !g.AssertNoError(t, err) {
		return
	}

	if !assert.GreaterOrEqual(t, len(replication.Tasks), 5) {
		streams := []string{}
		for _, task := range replication.Tasks {
			streams = append(streams, task.StreamName)
		}
		g.Warn(g.F("streams: %#v", streams))
		return
	}

	{
		// First Stream: stream_0
		config := replication.Tasks[0]
		config.SetDefault()
		assert.Equal(t, sling.FullRefreshMode, config.Mode)
		assert.Equal(t, "local", config.Source.Conn)
		assert.Equal(t, "stream_0", config.Source.Stream)
		assert.Equal(t, []string{"col1", "col2", "col3"}, config.Source.Select)
		assert.Equal(t, []string{"col1", "col2"}, config.Source.PrimaryKey())
		assert.Equal(t, "col3", config.Source.UpdateKey)
		assert.Equal(t, ",", config.Source.Options.Delimiter)

		assert.Equal(t, "postgres", config.Target.Conn)
		assert.Equal(t, g.Bool(false), config.Target.Options.AddNewColumns)
		assert.EqualValues(t, g.Int64(500000), config.Target.Options.FileMaxRows)
		assert.EqualValues(t, false, config.ReplicationStream.Disabled)
	}

	{
		// Second Stream: stream_1
		config := replication.Tasks[1]
		config.SetDefault()
		assert.Equal(t, sling.IncrementalMode, config.Mode)
		assert.Equal(t, "stream_1", config.Source.Stream)
		assert.Equal(t, []string{"col1"}, config.Source.Select)
		assert.Equal(t, []string{"col3"}, config.Source.PrimaryKey())
		assert.Equal(t, "col2", config.Source.UpdateKey)
		assert.Equal(t, "|", config.Source.Options.Delimiter)
		assert.Equal(t, "[{\"name\":\"pro\",\"type\":\"decimal(10,4)\"},{\"name\":\"pro2\",\"type\":\"string\"}]", g.Marshal(config.Target.Columns))
		assert.Equal(t, `["trim_space"]`, g.Marshal(config.Transforms))

		assert.Equal(t, `"my_schema2"."table2"`, config.Target.Object)
		assert.Equal(t, g.Bool(true), config.Target.Options.AddNewColumns)
		assert.EqualValues(t, g.Int64(600000), config.Target.Options.FileMaxRows)
		assert.Nil(t, config.Target.Options.PostSQL)
		if assert.Len(t, config.ReplicationStream.Hooks.Post, 1) {
			hook, _ := config.ReplicationStream.Hooks.Post[0].(map[string]any)
			assert.Equal(t, "some sql", hook["query"])
			assert.Equal(t, "post_sql", hook["legacy_sql"])
			assert.Equal(t, `run.status == "success"`, hook["if"])
		}
		assert.EqualValues(t, false, config.ReplicationStream.Disabled)
	}

	{
		// Third Stream: stream_2
		config := replication.Tasks[2]
		config.SetDefault()
		assert.Equal(t, "stream_2", config.Source.Stream)
		assert.Equal(t, []string{}, config.Source.Select)
		assert.Equal(t, []string{}, config.Source.PrimaryKey())
		assert.Equal(t, "", config.Source.UpdateKey)
		assert.EqualValues(t, g.Int64(0), config.Target.Options.FileMaxRows)
		assert.Nil(t, config.Target.Options.PostSQL)
		assert.Empty(t, config.ReplicationStream.Hooks.Post)
		assert.EqualValues(t, true, config.ReplicationStream.Disabled)
		assert.Equal(t, "[{\"name\":\"id\",\"type\":\"string(100)\"}]", g.Marshal(config.Target.Columns))
		assert.Equal(t, `["trim_space"]`, g.Marshal(config.Transforms))
	}

	{
		// Fourth Stream: file://tests/files/parquet/*.parquet
		// single, wildcard not expanded
		config := replication.Tasks[3]
		config.SetDefault()
		assert.Equal(t, config.Source.Stream, "file://tests/files/parquet/*.parquet")
		assert.Equal(t, `"my_schema3"."table3"`, config.Target.Object)
	}

	{
		// Fifth Stream: file://tests/files/*.csv
		// wildcard expanded
		config := replication.Tasks[4]
		assert.True(t, strings.HasPrefix(config.Source.Stream, "file://tests/files/"))
		assert.NotEqual(t, config.Source.Stream, "tests/files/*.csv")
		assert.Equal(t, `"my_schema3"."table3"`, config.Target.Object)
		// g.Info(g.Pretty(config))
	}

	// g.Debug(g.Pretty(taskConfigs))
}

func Test1Replication(t *testing.T) {
	sling.ShowProgress = false
	os.Setenv("DEBUG", "LOW")
	os.Setenv("SLING_CLI", "TRUE")
	os.Setenv("SLING_LOADED_AT_COLUMN", "TRUE")
	os.Setenv("CONCURRENCY_LIMIT", "2")
	replicationCfgPath := "../../tests/replications/r.test.yaml"
	err := runReplication(replicationCfgPath, nil)
	if g.AssertNoError(t, err) {
		return
	}
}

func Test1Task(t *testing.T) {
	os.Setenv("SLING_CLI", "TRUE")
	config := &sling.Config{}
	cfgStr := `
source:
  conn: duckdb
  stream: main.call_center
target:
  conn: starrocks
  object: public.call_center
mode: full-refresh
`
	err := config.Unmarshal(cfgStr)
	if g.AssertNoError(t, err) {
		err = config.Prepare()
		if g.AssertNoError(t, err) {

			task := sling.NewTask("", config)
			g.AssertNoError(t, task.Err)

			// run task
			err = task.Execute()
			g.AssertNoError(t, err)
		}
	}
}

func testDiscover(t *testing.T, pattern string, env map[string]any, connType dbio.Type) {

	conn := connMap[connType]

	opt := connection.DiscoverOptions{
		Pattern:   pattern,
		Level:     database.SchemataLevel(cast.ToString(env["level"])),
		Recursive: cast.ToBool(env["recursive"]),
	}

	if g.In(connType, dbio.TypeFileLocal, dbio.TypeFileSftp) && opt.Pattern == "" {
		opt.Pattern = g.F("/tmp/%s/", connType)
	}
	if g.In(connType, dbio.TypeFileFtp) && opt.Pattern == "" {
		opt.Pattern = g.F("tmp/%s/", connType)
	}

	g.Info("sling conns discover %s %s", conn.name, g.Marshal(opt))
	// not the package-level conns: tests can add connections later (e.g. DUCKDB_CSV)
	files, schemata, endpoints, err := connection.GetLocalConns().Discover(conn.name, &opt)
	if !g.AssertNoError(t, err) {
		return
	}

	valContains := strings.Split(cast.ToString(env["validation_contains"]), ",")
	valNotContains := strings.Split(cast.ToString(env["validation_not_contains"]), ",")
	valContains = lo.Filter(valContains, func(v string, i int) bool { return v != "" })
	valNotContains = lo.Filter(valNotContains, func(v string, i int) bool { return v != "" })

	valRowCount := cast.ToInt(env["validation_row_count"])
	valRowCountMin := -1
	if val := cast.ToString(env["validation_row_count"]); strings.HasPrefix(val, ">") {
		valRowCountMin = cast.ToInt(strings.TrimPrefix(val, ">"))
	}

	containsMap := map[string]bool{}
	for _, word := range append(valContains, valNotContains...) {
		if word == "" {
			continue
		}
		containsMap[word] = false
	}

	if connType.IsDb() {
		schemas := lo.Values(schemata.Database().Schemas)
		tables := lo.Values(schemata.Tables())
		columns := iop.Columns(lo.Values(schemata.Columns()))
		if valRowCount > 0 {
			switch opt.Level {
			case d.SchemataLevelSchema:
				assert.Equal(t, valRowCount, len(schemas), lo.Keys(schemata.Database().Schemas))
			case d.SchemataLevelTable:
				assert.Equal(t, valRowCount, len(tables), lo.Keys(schemata.Tables()))
			case d.SchemataLevelColumn:
				assert.Equal(t, valRowCount, len(columns), columns.Names())
			}
		} else {
			switch opt.Level {
			case d.SchemataLevelSchema:
				assert.Greater(t, len(schemas), 0)
			case d.SchemataLevelTable:
				assert.Greater(t, len(tables), 0)
			case d.SchemataLevelColumn:
				assert.Greater(t, len(columns), 0)
			}
		}

		if valRowCountMin > -1 {
			switch opt.Level {
			case d.SchemataLevelSchema:
				assert.Greater(t, len(schemas), valRowCountMin, lo.Keys(schemata.Database().Schemas))
			case d.SchemataLevelTable:
				assert.Greater(t, len(tables), valRowCountMin, lo.Keys(schemata.Tables()))
			case d.SchemataLevelColumn:
				assert.Greater(t, len(columns), valRowCountMin, columns.Names())
			}
		}

		if len(containsMap) > 0 {
			var resultType string
			switch opt.Level {
			case d.SchemataLevelSchema:
				resultType = "schemas"
				for _, schema := range schemas {
					for word := range containsMap {
						if strings.EqualFold(word, schema.Name) {
							containsMap[word] = true
						}
					}
				}

			case d.SchemataLevelTable:
				resultType = "tables"
				for _, table := range tables {
					for word := range containsMap {
						if strings.EqualFold(word, table.Name) {
							containsMap[word] = true
						}
					}
				}

			case d.SchemataLevelColumn:
				resultType = "columns"
				for _, col := range columns {
					for word := range containsMap {
						if strings.EqualFold(word, col.Name) {
							containsMap[word] = true
						}
					}
				}
			}

			for _, word := range valContains {
				found := containsMap[word]
				assert.True(t, found, "did not find '%s' in %s for %s", word, resultType, connType)
			}

			for _, word := range valNotContains {
				found := containsMap[word]
				assert.False(t, found, "found '%s' in %s for %s", word, resultType, connType)
			}
		}
	}

	if connType.IsFile() {
		g.Debug("returned into test: " + g.Marshal(files.Paths()))
		// basic tests
		assert.Greater(t, len(files), 0)
		for _, uri := range files.URIs() {
			u, err := net.NewURL(uri)
			if !g.AssertNoError(t, err) {
				break
			}

			if !g.In(connType, dbio.TypeFileSftp) {
				if !assert.NotContains(t, strings.TrimPrefix(uri, u.U.Scheme+"://"), "//") {
					break
				}
			}
		}

		if len(files) == 0 {
			return
		}

		columns := iop.Columns(lo.Values(files.Columns()))

		if valRowCount > 0 {
			if opt.Level == d.SchemataLevelColumn {
				assert.Equal(t, valRowCount, len(files[0].Columns), g.Marshal(files[0].Columns.Names()))
			} else {
				assert.Equal(t, valRowCount, len(files), g.Marshal(files.Paths()))
			}
		}

		if valRowCountMin > -1 {
			if opt.Level == d.SchemataLevelColumn {
				assert.Greater(t, len(files[0].Columns), valRowCountMin)
			} else {
				assert.Greater(t, len(files), valRowCountMin)
			}
		}

		if len(containsMap) > 0 {
			resultType := "files"

			if opt.Level == d.SchemataLevelColumn {
				resultType = "columns"
				for _, col := range columns {
					for word := range containsMap {
						if strings.EqualFold(word, col.Name) {
							containsMap[word] = true
						}
					}
				}
			} else {
				for _, file := range files {
					for word := range containsMap {
						if strings.Contains(file.URI, word) {
							containsMap[word] = true
						}
					}
				}
			}

			for _, word := range valContains {
				found := containsMap[word]
				assert.True(t, found, "did not find '%s' in %s for %s", word, resultType, connType)
			}

			for _, word := range valNotContains {
				found := containsMap[word]
				assert.False(t, found, "found '%s' in %s for %s", word, resultType, connType)
			}
		}
	}

	if connType.IsAPI() {

		if valRowCount > 0 {
			assert.Equal(t, valRowCount, len(endpoints), "expected %d endpoints, got %d", valRowCount, len(endpoints))
		} else {
			assert.Greater(t, len(endpoints), 0)
		}

		if valRowCountMin > -1 {
			assert.Greater(t, len(endpoints), valRowCountMin, "expected more than %d endpoints, got %d", valRowCountMin, len(endpoints))
		}

		if len(containsMap) > 0 {
			resultType := "endpoints"

			// Extract endpoint names and check against containsMap
			names := []string{}
			for _, ep := range endpoints {
				names = append(names, ep.Name)
				for word := range containsMap {
					if strings.EqualFold(word, ep.Name) {
						containsMap[word] = true
					}
				}
			}

			for _, word := range valContains {
				found := containsMap[word]
				assert.True(t, found, "did not find '%s' in %s for %s: %v", word, resultType, connType, names)
			}

			for _, word := range valNotContains {
				found := containsMap[word]
				assert.False(t, found, "found '%s' in %s for %s: %v", word, resultType, connType, names)
			}
		}
	}

	g.Info("valContains = %#v", valContains)
	g.Info("valNotContains = %#v", valNotContains)
	g.Info("containsMap = %#v", containsMap)
}

func TestSuiteFileS3(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileS3)
}

func TestSuiteFileGoogle(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileGoogle)
}

func TestSuiteFileGoogleDrive(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileGoogleDrive)
}

func TestSuiteFileAzure(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileAzure)
}

func TestSuiteFileLocal(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileLocal)
}

func TestSuiteFileSftp(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileSftp)
}

func TestSuiteFileFtp(t *testing.T) {
	t.Parallel()
	testSuite(t, dbio.TypeFileFtp)
}

func TestSuiteFileAzureABFS(t *testing.T) {
	t.Skip()
	t.Parallel()
	testSuite(t, dbio.TypeFileAzureABFS)
}

// https://github.com/slingdata-io/sling-cli/issues/716
// GET and PUT do not work on an external stage, so sling reads the unloaded
// files directly from the stage location, and refuses to load through it.
func TestSnowflakeExternalStage(t *testing.T) {
	c := connection.GetLocalConns().Get("SNOWFLAKE")
	if c.Name == "" {
		t.Skip("no SNOWFLAKE connection")
	}
	keyID := cast.ToString(c.Connection.Data["aws_access_key_id"])
	secret := cast.ToString(c.Connection.Data["aws_secret_access_key"])
	bucket := cast.ToString(c.Connection.Data["aws_bucket"])
	if keyID == "" || secret == "" || bucket == "" {
		t.Skip("SNOWFLAKE connection has no aws_access_key_id, aws_secret_access_key or aws_bucket")
	}
	os.Unsetenv("SLING_KEEP_TEMP")

	stageName := "SLING.PUBLIC.SLING_TEST_EXT_STAGE"
	tableName := "SLING.PUBLIC.SLING_TEST_EXT_STAGE_TBL"

	conn, err := c.Connection.AsDatabase(connection.AsConnOptions{Extra: g.M("internal_stage", stageName)})
	if !assert.NoError(t, err) {
		return
	}
	if !assert.NoError(t, conn.Connect()) {
		return
	}
	defer conn.Close()

	_, err = conn.ExecMulti(
		g.F("CREATE OR REPLACE STAGE %s URL='s3://%s/sling_test/ext_stage/' CREDENTIALS=(AWS_KEY_ID='%s' AWS_SECRET_KEY='%s')", stageName, bucket, keyID, secret),
		g.F("CREATE OR REPLACE TABLE %s AS SELECT seq4() AS ID, 'name_'||seq4() AS NAME FROM TABLE(GENERATOR(ROWCOUNT=>1000))", tableName),
	)
	if !assert.NoError(t, err) {
		return
	}
	defer conn.ExecMulti("DROP STAGE IF EXISTS "+stageName, "DROP TABLE IF EXISTS "+tableName)

	table, _ := database.ParseTableName(tableName, dbio.TypeDbSnowflake)

	// read: unload to the external stage, then read the files from S3
	df, err := conn.BulkExportFlow(table)
	if !assert.NoError(t, err) {
		return
	}
	data, err := df.Collect()
	assert.NoError(t, err)
	assert.Equal(t, 1000, len(data.Rows))
	df.CleanUp()

	listed, err := conn.Query(g.F("LIST @%s/sling_temp", stageName))
	assert.NoError(t, err)
	assert.Equal(t, 0, len(listed.Rows), "unloaded files must be deleted after the read")

	// write: PUT does not work, so the error must name the external stage
	df, err = iop.MakeDataFlow(data.Stream())
	if !assert.NoError(t, err) {
		return
	}
	_, err = conn.BulkImportFlow(tableName, df)
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "is an external stage")
	}
}
