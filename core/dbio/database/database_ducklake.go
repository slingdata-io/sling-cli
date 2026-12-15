package database

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/spf13/cast"
)

// DuckLake provides versioned, ACID-compliant tables on top of DuckDB
// It supports multiple catalog backends (DuckDB, SQLite, Postgres, MySQL)
// and various storage backends (S3, Azure, GCS, local filesystem)
// For more details see: https://ducklake.select/docs/stable/duckdb/introduction

// DuckLakeConn is a Ducklake connection
type DuckLakeConn struct {
	DuckDbConn

	// Catalog database configuration
	CatalogType    string // duckdb, sqlite, postgres, mysql
	CatalogSchema  string // schema to use in postgres or mysql
	CatalogConnStr string // connection string for catalog database
	DataPath       string // path to data files (local or cloud storage)
	Database       string // the database name to attached
	Encrypted      bool   // whether data is written using Parquet encryption
	InliningLimit  int    // where to enable data inlining when attaching
}

// Init initiates the object
func (conn *DuckLakeConn) Init() error {

	// Extract data path from properties
	conn.CatalogType = conn.GetProp("catalog_type")
	conn.CatalogSchema = conn.GetProp("catalog_schema")
	conn.InliningLimit = cast.ToInt(conn.GetProp("data_inlining_limit"))
	conn.CatalogConnStr = conn.GetProp("catalog_conn_string")
	conn.DataPath = conn.GetProp("data_path")
	conn.Database = "ducklake" // for hard-coded  '__ducklake_metadata_ducklake'
	conn.Encrypted = cast.ToBool(conn.GetProp("encrypted"))

	// Set default catalog type if not specified
	if conn.CatalogType == "" {
		conn.CatalogType = "duckdb"
	}

	if conn.CatalogConnStr == "" {
		return g.Error("did not provide 'catalog_conn_string'")
	}

	// Set base properties
	conn.BaseConn.URL = conn.URL
	conn.BaseConn.Type = dbio.TypeDbDuckLake

	// Initialize DuckDB instance (inheriting from DuckDbConn)
	conn.duck = iop.NewDuckDb(conn.Context().Ctx, g.MapToKVArr(conn.properties)...)
	// a 2.x write upgrades a duckdb catalog file, so a 1.x catalog stays on 1.x.
	// Other catalog types use the default.
	if conn.CatalogType == "duckdb" {
		conn.duck.PinFileVersion(conn.CatalogConnStr)
	}

	if err := conn.initExtensions(); err != nil {
		return err
	}

	instance := Connection(conn)
	conn.BaseConn.instance = &instance

	return conn.BaseConn.Init()
}

// Connect establishes the DuckLake connection
func (conn *DuckLakeConn) Connect(timeOut ...int) (err error) {
	// First, connect to DuckDB as the base connection
	// For DuckLake, we always use an in-memory DuckDB instance
	// The actual data is managed through the DuckLake extension
	conn.DuckDbConn.URL = "duckdb::memory:"

	if err = conn.DuckDbConn.Connect(timeOut...); err != nil {
		return g.Error(err, "could not connect to DuckDB for DuckLake")
	}

	conn.SetProp("connected", "true")
	conn.SetProp("connect_time", cast.ToString(time.Now()))

	// Add required extensions using the DuckDb instance
	// DuckLake is the table format extension that provides versioned, ACID transactions on DuckDB
	conn.duck.AddExtension("ducklake")

	// Add catalog-specific extensions if needed
	switch conn.CatalogType {
	case "sqlite":
		conn.duck.AddExtension("sqlite")
	case "postgres":
		conn.duck.AddExtension("postgres")
	case "mysql":
		conn.duck.AddExtension("mysql")
	}

	// Add storage-specific extensions based on data path
	var secret iop.DuckDbSecret

	switch {
	case strings.HasPrefix(conn.DataPath, "s3://"), strings.HasPrefix(conn.DataPath, "r2://"), conn.GetProp("s3_region") != "", conn.GetProp("s3_endpoint") != "":
		secretType := iop.DuckDbSecretTypeS3
		if strings.HasPrefix(conn.DataPath, "r2://") {
			secretType = iop.DuckDbSecretTypeR2
		}
		secretProps := MakeDuckDbSecretProps(conn, secretType)
		secret = iop.NewDuckDbSecret("s3_secret", secretType, secretProps)
		conn.duck.AddSecret(secret)

	case strings.HasPrefix(conn.DataPath, "az://"), strings.HasPrefix(conn.DataPath, "abfss://"), conn.GetProp("azure_account_name") != "", conn.GetProp("azure_account_key") != "", conn.GetProp("azure_sas_token") != "", conn.GetProp("azure_connection_string") != "":
		secretType := iop.DuckDbSecretTypeAzure
		secretProps := MakeDuckDbSecretProps(conn, secretType)
		secret = iop.NewDuckDbSecret("azure_secret", secretType, secretProps)
		conn.duck.AddSecret(secret)

	case strings.HasPrefix(conn.DataPath, "gs://"), strings.HasPrefix(conn.DataPath, "gcs://"), conn.GetProp("gcs_access_key_id") != "", conn.GetProp("gcs_secret_access_key") != "":
		secretType := iop.DuckDbSecretTypeGCS
		secretProps := MakeDuckDbSecretProps(conn, secretType)
		secret = iop.NewDuckDbSecret("gcs_secret", secretType, secretProps)
		conn.duck.AddSecret(secret)

	case conn.DataPath != "":
		// ensure dir is created
		os.MkdirAll(conn.DataPath, 0775)
	}

	// if catalog type is sqlite, create folder first
	if conn.CatalogType == "sqlite" {
		parentDir := filepath.Dir(conn.CatalogConnStr)
		if err := os.MkdirAll(parentDir, 0775); err != nil {
			g.Warn("could not create parent folder for sqlite catalog file: %s", err.Error())
		}
	}

	// ATTACH and USE run again in each new sidecar session
	conn.duck.AddSessionSQL(conn.buildAttachSQL())
	conn.duck.AddSessionSQL(fmt.Sprintf("USE %s", conn.Database))
	if _, err = conn.Exec("select 1" + noDebugKey); err != nil {
		// hide sensitive strings (password)
		if conn.CatalogConnStr != "" && strings.Contains(err.Error(), conn.CatalogConnStr) {
			return g.Error(strings.ReplaceAll(err.Error(), conn.CatalogConnStr, "<REDACTED CONNECTION STRING>"))
		}
		return g.Error(err, "could not attach ducklake database")
	}

	return nil
}

// buildAttachSQL creates the ATTACH statement based on catalog type
func (conn *DuckLakeConn) buildAttachSQL() string {
	var attachSQL string
	switch conn.CatalogType {
	case "sqlite":
		attachSQL = fmt.Sprintf("ATTACH IF NOT EXISTS 'ducklake:sqlite:%s' AS %s", conn.CatalogConnStr, conn.Database)
	case "postgres":
		attachSQL = fmt.Sprintf("ATTACH IF NOT EXISTS 'ducklake:postgres:%s' AS %s", conn.CatalogConnStr, conn.Database)
	case "mysql":
		attachSQL = fmt.Sprintf("ATTACH IF NOT EXISTS 'ducklake:mysql:%s' AS %s", conn.CatalogConnStr, conn.Database)
	default: // duckdb
		attachSQL = fmt.Sprintf("ATTACH IF NOT EXISTS 'ducklake:%s' AS %s", conn.CatalogConnStr, conn.Database)
	}

	// Add data path if specified
	metaParts := []string{}
	if conn.DataPath != "" {
		metaParts = append(metaParts, g.F("DATA_PATH '%s'", conn.DataPath))
	}
	if conn.CatalogSchema != "" {
		metaParts = append(metaParts, g.F("META_SCHEMA '%s'", conn.CatalogSchema))
	}
	if conn.InliningLimit > 0 {
		metaParts = append(metaParts, g.F("DATA_INLINING_ROW_LIMIT %d", conn.InliningLimit))
	}
	if conn.Encrypted {
		metaParts = append(metaParts, "ENCRYPTED")
	}
	if len(metaParts) > 0 {
		attachSQL += fmt.Sprintf(" (%s)", strings.Join(metaParts, ", "))
	}

	return attachSQL
}

// GetURL returns the processed URL
func (conn *DuckLakeConn) GetURL(newURL ...string) string {
	connURL := conn.BaseConn.URL
	if len(newURL) > 0 {
		connURL = newURL[0]
	}
	return connURL
}

// GenerateMergeSQL generates the upsert SQL for DuckLake using the database default strategy.
func (conn *DuckLakeConn) GenerateMergeSQL(srcTable string, tgtTable string, pkFields []string) (sql string, err error) {
	return conn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, nil)
}

// GenerateMergeSQLWithStrategy generates the merge SQL for DuckLake using the specified strategy.
// DuckLake supports the same strategies as DuckDB.
func (conn *DuckLakeConn) GenerateMergeSQLWithStrategy(srcTable string, tgtTable string, pkFields []string, strategy *MergeStrategy) (sql string, err error) {
	// DuckLake supports transactions and proper ACID operations
	// Use the same approach as DuckDB
	return conn.DuckDbConn.GenerateMergeSQLWithStrategy(srcTable, tgtTable, pkFields, strategy)
}

func (conn *DuckLakeConn) SubmitTemplate(level string, templateMap map[string]string, name string, values map[string]any) (data iop.Dataset, err error) {

	schemaName := cast.ToString(values["schema"])
	tableName := cast.ToString(values["table"])
	tablesExpr := cast.ToString(values["tables"])

	// point to different template if is a temp table
	if name == "columns" && strings.HasSuffix(tableName, "_sling_duckdb_tmp") {
		name = "columns_temp"
	} else if name == "columns" && conn.duck.InTx() {
		// the ducklake metadata tables do not show the changes of an open transaction
		name = "columns_tx"
	}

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

	data, err = conn.Self().Query(sql)
	if err != nil {
		return
	}

	// if no columns returned, use describe to get columns for views.
	// a missing table is not a view: no describe, so no error is logged.
	if len(data.Rows) == 0 && name == "columns" && tableName != "" {
		isView, err := conn.isView(schemaName, tableName)
		if err != nil {
			return data, g.Error(err, "could not get views")
		}

		if isView {
			view := Table{Schema: schemaName, Name: tableName, Dialect: dbio.TypeDbDuckLake}
			cols, err := conn.describeView(view)
			if err != nil {
				return data, g.Error(err, "could not describe "+view.FullName())
			}

			data.Columns = iop.NewColumnsFromFields("column_name", "data_type", "precision", "scale")
			for _, col := range cols {
				data.Rows = append(data.Rows, []any{col.Name, col.DbType, col.DbPrecision, col.DbScale})
			}
		}
	}

	// use describe to get schemata columns for views
	if name == "schemata" && tablesExpr != "" {
		tables := strings.Split(tablesExpr, ", ")
		if len(data.Columns) == 0 {
			data.Columns = iop.NewColumnsFromFields("schema_name", "table_name", "is_view", "column_name", "data_type", "position")
		}

		for _, table := range tables {
			viewName := strings.Trim(table, "'")

			// check that it is a view
			isView, err := conn.isView(schemaName, viewName)
			if err != nil {
				return data, g.Error(err, "could not get views")
			} else if !isView {
				continue
			}

			view := Table{Schema: schemaName, Name: viewName, Dialect: dbio.TypeDbDuckLake}
			cols, err := conn.describeView(view)
			if err != nil {
				return data, g.Error(err, "could not describe "+view.FullName())
			}

			for i, col := range cols {
				data.Rows = append(data.Rows, []any{schemaName, viewName, true, col.Name, col.DbType, i + 1})
			}
		}
	}

	return
}

// describeView returns the columns of a view. With ADBC, DESCRIBE runs on the
// ADBC connection: a sidecar session would open the catalog file a second time.
func (conn *DuckLakeConn) describeView(view Table) (iop.Columns, error) {
	sql := "select * from " + view.FullName()
	if !conn.useADBC() {
		return conn.duck.Describe(sql)
	}

	data, err := conn.Self().Query("describe " + sql + noDebugKey)
	if err != nil {
		return nil, g.Error(err, "could not describe query")
	}
	return iop.DuckDbDescribeColumns(data), nil
}

// MergeInTx is always true: DuckLake tables have no unique indexes.
func (conn *DuckLakeConn) MergeInTx() bool {
	return true
}

// TableExists uses the columns query of SubmitTemplate in an open
// transaction, so that it sees a table that the transaction dropped or made.
func (conn *DuckLakeConn) TableExists(table Table) (exists bool, err error) {
	if !conn.duck.InTx() {
		return conn.BaseConn.TableExists(table)
	}
	colData, err := conn.SubmitTemplate(
		"single", conn.Template().Metadata, "columns",
		g.M("schema", table.Schema, "table", table.Name, "database", table.Database),
	)
	if err != nil {
		return false, g.Error(err, "could not check table existence: "+table.FullName())
	}
	return len(colData.Rows) > 0, nil
}

// isView returns true if the named object of the schema is a view
func (conn *DuckLakeConn) isView(schemaName, name string) (bool, error) {
	viewsData, err := conn.GetViews(schemaName)
	if err != nil {
		return false, err
	}

	viewsData = viewsData.Pick("table_name")
	viewNames := lo.Map(viewsData.ColValues(0), func(v any, i int) string {
		return cast.ToString(v)
	})
	return g.In(name, viewNames...), nil
}

// Close closes the DuckLake connection
func (conn *DuckLakeConn) Close() error {
	// Clean up any DuckLake-specific resources
	// Then close the underlying DuckDB connection
	return conn.DuckDbConn.Close()
}

// LakeMaintenanceMinFilesDefault is the default gate: skip maintenance below this many files
const LakeMaintenanceMinFilesDefault = 32

// LakeMaintenanceHintFiles is the file count that triggers the hint when maintenance is off
const LakeMaintenanceHintFiles = 64

// LakeMaintenance holds the opt-in maintenance options of a lake target
// (DuckLake, Iceberg), run after a write.
type LakeMaintenance struct {
	// Compact flushes inlined rows, rewrites files with deletes and merges small files
	Compact *bool `json:"compact,omitempty" yaml:"compact,omitempty"`
	// MinFiles is the gate: run only when the table has at least this many files
	MinFiles *int `json:"min_files,omitempty" yaml:"min_files,omitempty"`
	// ExpireSnapshots expires the snapshots older than this duration (e.g. 7d)
	ExpireSnapshots *string `json:"expire_snapshots,omitempty" yaml:"expire_snapshots,omitempty"`
	// CleanupFiles deletes unreferenced files older than this duration. 0s means all.
	CleanupFiles *string `json:"cleanup_files,omitempty" yaml:"cleanup_files,omitempty"`
}

// Enabled returns true when at least one maintenance action is set
func (m *LakeMaintenance) Enabled() bool {
	if m == nil {
		return false
	}
	return (m.Compact != nil && *m.Compact) || m.ExpireSnapshots != nil || m.CleanupFiles != nil
}

// Validate checks the option values
func (m *LakeMaintenance) Validate() error {
	if m == nil {
		return nil
	}
	if m.MinFiles != nil && *m.MinFiles < 1 {
		return g.Error("min_files must be >= 1")
	}
	expire, hasExpire, err := m.ExpireAfter()
	if err != nil {
		return err
	}
	if hasExpire && expire <= 0 {
		return g.Error("expire_snapshots must be > 0")
	}
	if _, _, err = m.CleanupAfter(); err != nil {
		return err
	}
	return nil
}

// MinFilesOrDefault returns the gate value
func (m *LakeMaintenance) MinFilesOrDefault() int {
	if m == nil || m.MinFiles == nil {
		return LakeMaintenanceMinFilesDefault
	}
	return *m.MinFiles
}

// ExpireAfter returns the snapshot age limit, and false when not set
func (m *LakeMaintenance) ExpireAfter() (d time.Duration, ok bool, err error) {
	if m == nil || m.ExpireSnapshots == nil {
		return 0, false, nil
	}
	if d, err = time.ParseDuration(toHourDuration(strings.TrimSpace(*m.ExpireSnapshots))); err != nil {
		return 0, false, g.Error("could not parse expire_snapshots %q", *m.ExpireSnapshots)
	}
	return d, true, nil
}

// CleanupAfter returns the age limit for deleting unreferenced files, and false when not set
func (m *LakeMaintenance) CleanupAfter() (d time.Duration, ok bool, err error) {
	if m == nil || m.CleanupFiles == nil {
		return 0, false, nil
	}
	if d, err = time.ParseDuration(toHourDuration(strings.TrimSpace(*m.CleanupFiles))); err != nil {
		return 0, false, g.Error("could not parse cleanup_files %q", *m.CleanupFiles)
	}
	return d, true, nil
}

// LakeMaintenanceResult is the outcome of one maintenance run
type LakeMaintenanceResult struct {
	Skipped          string // reason, when nothing ran
	FilesBefore      int
	FilesAfter       int
	FilesCompacted   int // files read by rewrite and merge operations
	FilesCreated     int
	RowsFlushed      int64
	SnapshotsExpired int
	FilesRemoved     int
	Duration         time.Duration
}

// String returns a one-line summary
func (r LakeMaintenanceResult) String() string {
	return g.F(
		"compacted %d files into %d, flushed %d rows, expired %d snapshots, removed %d files (files and inlined batches %d -> %d) in %s",
		r.FilesCompacted, r.FilesCreated, r.RowsFlushed, r.SnapshotsExpired, r.FilesRemoved,
		r.FilesBefore, r.FilesAfter, r.Duration.Round(time.Millisecond),
	)
}

type duckLakeStep struct {
	Name string
	SQL  string
}

// lakeSQL renders a core.lake_* template of this connection
func (conn *DuckLakeConn) lakeSQL(key string, table Table, seconds int64, extra ...string) string {
	esc := func(s string) string { return strings.ReplaceAll(s, "'", "''") }
	schema := lo.Ternary(table.Schema == "", "main", table.Schema)
	return g.R(
		strings.TrimSpace(dbio.TypeDbDuckLake.GetTemplateValue("core."+key)),
		append([]string{
			"catalog", esc(conn.Database),
			"schema", esc(schema),
			"table", esc(table.Name),
			"seconds", cast.ToString(seconds),
		}, extra...)...,
	)
}

// LakeFileCount returns the small units of the table: data files, delete files
// and live inlined commits (one per micro-batch)
func (conn *DuckLakeConn) LakeFileCount(table Table) (int, error) {
	data, err := conn.Self().Query(conn.lakeSQL("lake_file_count", table, 0) + noDebugKey)
	if err != nil {
		return 0, g.Error(err, "could not count files of %s", table.FullName())
	}
	count := 0
	if len(data.Rows) > 0 {
		count = cast.ToInt(data.Rows[0][0])
	}

	// inlined batches are optional: a catalog without the metadata views counts files only
	inlined, err := conn.Self().Query(conn.lakeSQL("lake_inlined_tables", table, 0) + noDebugKey)
	if err != nil {
		g.Debug("could not list inlined data of %s: %s", table.FullName(), err)
		return count, nil
	}
	for _, row := range inlined.Rows {
		name := cast.ToString(row[0])
		if strings.Contains(name, `"`) {
			continue
		}
		// DuckLake 1.1 adds the _ducklake_ prefix to the snapshot columns of inlined data
		var data iop.Dataset
		for _, prefix := range []string{"_ducklake_", ""} {
			data, err = conn.Self().Query(conn.lakeSQL("lake_inlined_commits", table, 0, "inlined_table", name, "col_prefix", prefix) + noDebugKey)
			if err == nil {
				break
			}
		}
		if err != nil {
			g.Debug("could not count inlined data of %s: %s", table.FullName(), err)
			continue
		}
		if len(data.Rows) > 0 {
			count += cast.ToInt(data.Rows[0][0])
		}
	}
	return count, nil
}

// maintenanceSQL renders the maintenance steps in run order
func (conn *DuckLakeConn) maintenanceSQL(table Table, opts LakeMaintenance) (steps []duckLakeStep, err error) {
	if opts.Compact != nil && *opts.Compact {
		steps = append(steps,
			duckLakeStep{"flush_inlined_data", conn.lakeSQL("lake_flush_inlined", table, 0)},
			duckLakeStep{"rewrite_data_files", conn.lakeSQL("lake_rewrite_files", table, 0)},
			duckLakeStep{"merge_adjacent_files", conn.lakeSQL("lake_merge_files", table, 0)},
		)
	}

	expire, ok, err := opts.ExpireAfter()
	if err != nil {
		return nil, err
	} else if ok {
		steps = append(steps, duckLakeStep{"expire_snapshots", conn.lakeSQL("lake_expire_snapshots", table, int64(expire.Seconds()))})
	}

	cleanup, ok, err := opts.CleanupAfter()
	if err != nil {
		return nil, err
	} else if ok && cleanup == 0 {
		steps = append(steps, duckLakeStep{"cleanup_old_files", conn.lakeSQL("lake_cleanup_files_all", table, 0)})
	} else if ok {
		steps = append(steps, duckLakeStep{"cleanup_old_files", conn.lakeSQL("lake_cleanup_files", table, int64(cleanup.Seconds()))})
	}

	return steps, nil
}

// MaintainLake compacts the table and expires snapshots when the file count passes the gate.
// Each step runs in its own transaction. The write must be committed before this call.
func (conn *DuckLakeConn) MaintainLake(ctx context.Context, table Table, opts LakeMaintenance) (res LakeMaintenanceResult, err error) {
	start := time.Now()
	defer func() { res.Duration = time.Since(start) }()

	if res.FilesBefore, err = conn.LakeFileCount(table); err != nil {
		return res, err
	}
	if min := opts.MinFilesOrDefault(); res.FilesBefore < min {
		res.Skipped = g.F("%d files < min_files %d", res.FilesBefore, min)
		return res, nil
	}

	steps, err := conn.maintenanceSQL(table, opts)
	if err != nil {
		return res, err
	}

	sumColumn := func(data iop.Dataset, name string) (sum int64) {
		for i, col := range data.Columns {
			if strings.EqualFold(col.Name, name) {
				for _, row := range data.Rows {
					sum += cast.ToInt64(row[i])
				}
			}
		}
		return sum
	}

	for _, step := range steps {
		data, err := conn.Self().QueryContext(ctx, step.SQL+noDebugKey)
		if err != nil {
			return res, g.Error(err, "could not run %s on %s", step.Name, table.FullName())
		}

		switch step.Name {
		case "flush_inlined_data":
			res.RowsFlushed += sumColumn(data, "rows_flushed")
		case "rewrite_data_files", "merge_adjacent_files":
			res.FilesCompacted += int(sumColumn(data, "files_processed"))
			res.FilesCreated += int(sumColumn(data, "files_created"))
		case "expire_snapshots":
			res.SnapshotsExpired += len(data.Rows)
		case "cleanup_old_files":
			res.FilesRemoved += len(data.Rows)
		}
	}

	if res.FilesAfter, err = conn.LakeFileCount(table); err != nil {
		return res, err
	}

	return res, nil
}
