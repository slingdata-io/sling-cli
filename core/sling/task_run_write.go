package sling

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/filesys"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

// WriteToFile writes to a target file
func (t *TaskExecution) WriteToFile(cfg *Config, df *iop.Dataflow) (cnt uint64, err error) {
	var bw int64
	defer t.PBar.Finish()
	setStage("5 - load-into-final")

	if uri := cfg.TgtConn.URL(); uri != "" {
		dateMap := iop.GetISO8601DateMap(time.Now())
		cfg.TgtConn.Set(g.M("url", g.Rm(uri, dateMap)))

		// Skip empty buffer check for definition-only mode (we intentionally have 0 rows)
		if len(df.Buffer) == 0 && cfg.Mode != DefinitionOnlyMode && !cast.ToBool(os.Getenv("SLING_ALLOW_EMPTY")) {
			g.Warn("No data or records found in stream. Nothing to do. To allow Sling to create empty files, set SLING_ALLOW_EMPTY=TRUE")
			return
		}

		// construct props by merging with options
		tgtConn, err := cfg.TgtConn.Resolved(t.Context.Ctx)
		if err != nil {
			return cnt, err
		}
		options := t.getTargetOptionsMap()
		props := append(
			g.MapToKVArr(tgtConn.DataS()),
			g.MapToKVArr(g.CastToMapString(options))...,
		)

		fs, err := filesys.NewFileSysClientFromURLContext(t.Context.Ctx, uri, props...)
		if err != nil {
			err = g.Error(err, "Could not obtain client for: %s", cfg.TgtConn.Type)
			return cnt, err
		}

		switch {
		case df.ArrowOnly():
			// the arrow lane carries records, not rows: DuckDB has nothing to
			// read, so the records go straight to the file writer
			bw, err = filesys.WriteDataflow(fs, df, uri)
		case t.shouldWriteViaDuckDB(uri):
			// push to temp duck file
			if len(iop.ExtractPartitionFields(uri)) > 0 {
				bw, err = writeDataflowViaTempDuckDB(t, df, fs, uri)
			} else {
				bw, err = filesys.WriteDataflowViaDuckDB(fs, df, uri)
			}
		default:
			bw, err = filesys.WriteDataflow(fs, df, uri)
		}
		if err != nil {
			err = g.Error(err, "Could not write")
			return cnt, err
		}
		cnt = df.Count()

		df.SyncColumns()
		df.SyncStats()

	} else if cfg.Options.StdOut {

		limit := cast.ToUint64(cfg.Source.Limit())

		// store as dataset
		if cfg.Options.Dataset {
			df.Limit = limit
			data, err := df.Collect()
			if err != nil {
				err = g.Error(err, "Could not collect dataflow")
				return cnt, err
			}
			t.data = &data
			cnt = cast.ToUint64(len(data.Rows))
			return cnt, nil
		}

		options := map[string]string{"delimiter": ","}
		g.Unmarshal(g.Marshal(cfg.Target.Options), &options)

		for stream := range df.StreamCh {
			// stream.SetConfig(options)
			// c := iop.CSV{File: os.Stdout}
			// cnt, err = c.WriteStream(stream)
			// if err != nil {
			// 	err = g.Error(err, "Could not write to Stdout")
			// 	return
			// }

			// continue

			stream.SetConfig(options)
			sc := df.StreamConfig()
			if ct := cfg.Target.Options.ColumnTyping; ct != nil {
				if dec := ct.MaxDecimals(); dec > 0 {
					sc.MaxDecimals = dec // set max decimals if specified
				}
			}

			// output as arrow
			var readerChn chan *iop.BatchReader
			sc.FileMaxRows = cast.ToInt64(limit)
			switch cfg.Target.Options.Format {
			case dbio.FileTypeArrow:
				readerChn = stream.NewArrowReaderChnl(sc)
			case dbio.FileTypeParquet:
				readerChn = stream.NewParquetArrowReaderChnl(sc)
			default:
				readerChn = stream.NewCsvReaderChnl(sc)
			}

			for batchR := range readerChn {
				if limit > 0 && cnt >= limit {
					return
				}

				if len(batchR.Columns) != len(df.Columns) {
					err = g.Error("number columns have changed, not compatible with stdout.")
					return
				}

				bufStdout := bufio.NewWriter(os.Stdout)
				bw, err = filesys.Write(batchR.Reader, bufStdout)
				bufStdout.Flush()
				if err != nil {
					err = g.Error(err, "Could not write to Stdout")
					return
				} else if err = stream.Context.Err(); err != nil {
					err = g.Error(err, "encountered stream error")
					return
				}
				cnt = cnt + uint64(batchR.Counter)
			}
		}
	} else {
		err = g.Error("target for output is not specified")
		return
	}

	g.Debug(
		"wrote %s: %d rows [%s r/s]",
		humanize.Bytes(cast.ToUint64(bw)), cnt, getRate(cnt),
	)
	setStage("6 - closing")

	return
}

// checkGeneratedColumns stops the run if the stream has a column that
// the existing target table computes itself (the write would fail)
func checkGeneratedColumns(cfg *Config, df *iop.Dataflow, tgtConn database.Connection) error {
	if g.In(cfg.Mode, FullRefreshMode, DefinitionOnlyMode) {
		return nil
	}

	// table may not exist yet
	tgtCols, err := tgtConn.GetColumns(cfg.Target.Object)
	if err != nil {
		return nil
	}

	gen := tgtCols.GeneratedMatches(df.Columns)
	if len(gen) == 0 {
		return nil
	}

	names := make([]string, len(gen))
	excludes := make([]string, len(gen))
	for i, col := range gen {
		name := df.Columns.GetColumn(col.Name).Name
		names[i] = name
		excludes[i] = "-" + name
	}

	return g.Error(
		"target table %s has computed/generated column(s) that the database fills itself: %s. Sling cannot write to them. Exclude them from the stream with `select: [%s]`.",
		cfg.Target.Object, strings.Join(names, ", "), strings.Join(excludes, ", "),
	)
}

// rowLevelDMLChecker is a target whose existing tables may not accept DELETE, UPDATE or MERGE.
type rowLevelDMLChecker interface {
	CheckRowLevelDML(ctx context.Context, table database.Table, operation string) error
}

// checkRowLevelDML fails early when the target table cannot take the DML of the run.
func checkRowLevelDML(cfg *Config, df *iop.Dataflow, tgtConn database.Connection) error {
	if !cfg.needsRowLevelDML() {
		return nil
	}
	checker, ok := tgtConn.Self().(rowLevelDMLChecker)
	if !ok {
		return nil
	}

	table, err := database.ParseTableName(cfg.Target.Object, tgtConn.GetType())
	if err != nil {
		return g.Error(err, "could not parse object table name")
	}

	operation := cfg.rowLevelDMLOperation(tgtConn.GetTemplateValue("variable.default_merge_strategy"))
	return checker.CheckRowLevelDML(df.Context.Ctx, table, operation)
}

// lakeMaintainer is implemented by lake targets that can compact and expire a table
type lakeMaintainer interface {
	MaintainLake(ctx context.Context, table database.Table, opts database.LakeMaintenance) (database.LakeMaintenanceResult, error)
}

// lakeFileCounter is implemented by lake targets that can count the files of a table
type lakeFileCounter interface {
	LakeFileCount(table database.Table) (int, error)
}

// lakeHintedTables holds the tables that already got the maintenance hint
var lakeHintedTables sync.Map

// maintainLake runs the opt-in maintenance of the target table. It never fails the stream.
func (t *TaskExecution) maintainLake(cfg *Config, tgtConn database.Connection) {
	if cfg.Target.Options == nil || t.Context.Ctx.Err() != nil {
		return
	}

	maintainer, ok := tgtConn.Self().(lakeMaintainer)
	if !ok {
		return
	}

	table, err := database.ParseTableName(cfg.Target.Object, tgtConn.GetType())
	if err != nil {
		g.Warn("lake maintenance of %s failed: %s", cfg.Target.Object, err)
		return
	}

	opts := cfg.Target.Options.Maintenance
	if !opts.Enabled() {
		t.hintLakeMaintenance(tgtConn, table)
		return
	}

	name := table.Schema + "." + table.Name
	res, err := maintainer.MaintainLake(t.Context.Ctx, table, *opts)
	switch {
	case err != nil:
		g.Warn("lake maintenance of %s failed: %s", name, err)
	case res.Skipped != "":
		g.Debug("lake maintenance: %s skipped (%s)", name, res.Skipped)
	default:
		lo.Ternary(IsContinuousRunMode(), g.Debug, g.Info)("lake maintenance: %s %s", name, res)
	}
}

// hintLakeMaintenance logs one hint per table when it has many files and maintenance is off
func (t *TaskExecution) hintLakeMaintenance(tgtConn database.Connection, table database.Table) {
	counter, ok := tgtConn.Self().(lakeFileCounter)
	if !ok {
		return
	}

	key := tgtConn.GetType().String() + ":" + table.FullName()
	if _, hinted := lakeHintedTables.Load(key); hinted {
		return
	}

	count, err := counter.LakeFileCount(table)
	if err != nil {
		g.Debug("could not count files of %s: %s", table.FullName(), err)
		return
	}

	if count > database.LakeMaintenanceHintFiles {
		lakeHintedTables.Store(key, true)
		g.Info("table %s has %d files. Set target option 'maintenance' to compact it and expire old snapshots.", table.FullName(), count)
	}
}

// mergeTxChecker is a target that cannot always merge in one transaction
type mergeTxChecker interface {
	MergeInTx() bool
}

// mergeInTx reports whether the final write of the temp table path opens a
// transaction. A merge by primary key into DuckDB 1.x runs without one.
func mergeInTx(cfg *Config, tgtConn database.Connection) bool {
	merge := len(cfg.Source.PrimaryKey()) > 0 &&
		g.In(cfg.Mode, IncrementalMode, BackfillMode, ChangeCaptureMode)
	if checker, ok := tgtConn.Self().(mergeTxChecker); ok && merge {
		return checker.MergeInTx()
	}
	return true
}

// WriteToDb writes to a target DB
// create temp table
// load into temp table
// insert / incremental / replace into target table
func (t *TaskExecution) WriteToDb(cfg *Config, df *iop.Dataflow, tgtConn database.Connection) (cnt uint64, err error) {
	defer t.PBar.Finish()

	// runs after the final commit of every write path
	defer func() {
		if err == nil && cnt > 0 && !t.skipLakeMaintenance {
			t.maintainLake(cfg, tgtConn)
		}
	}()

	// Detect empty columns
	if len(df.Columns) == 0 {
		df.Collect()

		// When source is a database, zero columns typically means the query returned
		// zero rows and the driver did not provide column metadata (e.g. ClickHouse HTTP).
		// This is a normal condition for backfill/incremental with no matching data.
		if cfg.SrcConn.Type.IsDb() {
			g.Info("no new data found in source stream.")
			return 0, nil
		}

		err = g.Error("no stream columns detected")
		return 0, err
	} else if df.Columns[0].Name == "_sling_api_stream_no_data_" {
		df.Collect()

		table, err := database.ParseTableName(cfg.Target.Object, tgtConn.GetType())
		if err != nil {
			return 0, g.Error(err, "Could not parse table name: "+cfg.Target.Object)
		}

		// check table existence
		exists, _ := tgtConn.TableExists(table)
		if exists {
			if cfg.Mode == IncrementalMode {
				g.Info("no new data or records found in source api stream.")
			} else {
				g.Warn("no data or records found in source api stream.")
			}
		} else {
			g.Warn("no data or records found in source api stream, therefore no columns were detected. Sling cannot create a target table without columns.")
		}

		return 0, nil
	}

	// set primary key if supplied via API Spec
	if cfg.SrcConn.Type.IsAPI() && len(cfg.Source.PrimaryKey()) == 0 {
		pkCols := df.Columns.GetKeys(iop.PrimaryKey)
		cfg.Source.PrimaryKeyI = pkCols.Names()
	}

	// write directly for iceberg / NoSQL (no SQL temp-table merge)
	writeDirectly := g.In(tgtConn.GetType(), dbio.TypeDbIceberg, dbio.TypeDbMongoDB, dbio.TypeDbElasticsearch, dbio.TypeDbOpenSearch, dbio.TypeDbAzureTable, dbio.TypeDbScyllaDB, dbio.TypeDbDynamoDB)
	// INSERT is upsert-by-PK for these stores
	upsertByInsert := g.In(tgtConn.GetType(), dbio.TypeDbScyllaDB, dbio.TypeDbMongoDB, dbio.TypeDbAzureTable, dbio.TypeDbDynamoDB)

	// Iceberg incremental+PK and CDC use MergeStream (row delta), not append and not SQL temp tables.
	if cfg.icebergNeedsMerge(tgtConn) {
		return t.writeToIcebergMerge(cfg, df, tgtConn)
	}

	if err = checkRowLevelDML(cfg, df, tgtConn); err != nil {
		return 0, err
	}

	if !writeDirectly {
		if err = checkGeneratedColumns(cfg, df, tgtConn); err != nil {
			return 0, err
		}
	}

	// set direct insert mode
	directInsert := cfg.Target.Options.IsDirectInsert()
	if !directInsert && cfg.duckDirectLoad(tgtConn) {
		directInsert = true
		g.Debug("loading %s directly in one transaction (no temp table)", cfg.Target.Object)
	}

	// write directly to the final table (no temp table)
	if directInsert || writeDirectly {
		if g.In(cfg.Mode, IncrementalMode, BackfillMode) && len(cfg.Source.PrimaryKey()) > 0 && !upsertByInsert {
			g.Warn("mode '%s' with a primary-key is not supported for direct write, falling back to using a temporary table.", cfg.Mode)
		} else if cfg.Mode == DefinitionOnlyMode {
			// continue as normal, since only definition
		} else {
			return t.writeToDbDirectly(cfg, df, tgtConn)
		}
	}

	// Initialize target and temp tables
	targetTable, err := initializeTargetTable(cfg, tgtConn)
	if err != nil {
		return 0, err
	}

	tableTmp, err := initializeTempTable(cfg, tgtConn, targetTable)
	if err != nil {
		return 0, err
	}

	setStage("4 - prepare-temp")

	// Ensure schema exists
	if err := ensureSchemaExists(tgtConn, tableTmp.Schema); err != nil {
		return 0, err
	}

	// Drop temp table if exists
	if err := dropTableIfExists(tgtConn, tableTmp.FullName()); err != nil {
		return 0, err
	}

	// Pause dataflow to set up DDL and handlers
	if paused := df.Pause(); !paused {
		err = g.Error("could not pause streams to infer columns")
		return 0, err
	}

	// Prepare dataflow
	sampleData, err := prepareDataflowForWriteDB(t, df, tgtConn)
	if err != nil {
		return 0, err
	}

	// Handle definition-only mode: create final table and exit without data
	if cfg.Mode == DefinitionOnlyMode {
		setStage("5 - prepare-final")

		// Set columns and keys on target table
		targetTable.Columns = sampleData.Columns
		if err := targetTable.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
			err = g.Error(err, "could not set keys for "+targetTable.FullName())
			return 0, err
		}

		// Drop existing table if it exists
		if err := tgtConn.DropTable(targetTable.FullName()); err != nil {
			g.Debug("could not drop existing table %s: %v", targetTable.FullName(), err)
		}

		// Create the final table with inferred schema
		if _, err := createTable(t, tgtConn, targetTable, sampleData, false); err != nil {
			err = g.Error(err, "could not create table "+targetTable.FullName())
			return 0, err
		}

		// Apply schema migration attributes (foreign keys, indexes)
		applySchemaAttributes(cfg, tgtConn, targetTable, df.Columns)

		df.Close()
		t.SetProgress("created table definition %s with %d columns", targetTable.FullName(), len(sampleData.Columns))
		setStage("6 - closing")
		return 0, nil
	}

	// Set table keys
	tableTmp.Columns = sampleData.Columns
	if err := tableTmp.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
		err = g.Error(err, "could not set keys for "+tableTmp.FullName())
		return 0, err
	}

	// Create temp table
	tmpData := sampleData
	if tgtConn.GetType() == dbio.TypeDbOracle && cfg.Mode != FullRefreshMode {
		tmpData.Columns = keepOracleNationalTypes(cfg, tgtConn, sampleData.Columns)
	}
	if _, err := createTable(t, tgtConn, tableTmp, tmpData, true); err != nil {
		err = g.Error(err, "could not create table "+tableTmp.FullName())
		return 0, err
	}

	cfg.Target.Options.TableDDL = g.String(tableTmp.DDL)
	cfg.Target.TmpTableCreated = true
	df.Columns = sampleData.Columns
	setStage("4 - load-into-temp")

	// Add cleanup task for temp table
	tmpDroppedKey := "temp_table_dropped:" + tableTmp.FullName()
	t.AddCleanupTaskFirst(func() {
		if cast.ToBool(os.Getenv("SLING_KEEP_TEMP")) {
			return
		} else if yes, _ := t.Context.Map.Get(tmpDroppedKey); cast.ToBool(yes) {
			return
		}

		conn := tgtConn
		if tgtConn.Context().Err() != nil {
			conn, err = t.getTgtDBConn(context.Background())
			if err == nil {
				conn.Connect()
			}
		}
		t.Context.Map.Set(tmpDroppedKey, true)
		g.LogError(conn.DropTable(tableTmp.FullName()))
		if conn != tgtConn || !t.keepTgtOpen {
			conn.Close()
		}
	})

	if err := t.checkTableDDLColumns(cfg, tgtConn, tableTmp, sampleData.Columns); err != nil {
		return 0, err
	}

	// Begin transaction for temp table operations.
	// Redshift stages the whole stream to S3 before one atomic COPY, so a
	// transaction would sit open (and bill Serverless RPUs) during extraction.
	txOptions := determineTxOptions(cfg, tgtConn.GetType())
	if tgtConn.GetType() != dbio.TypeDbRedshift {
		if err := tgtConn.BeginContext(df.Context.Ctx, &txOptions); err != nil {
			err = g.Error(err, "could not open transaction to write to temp table")
			return 0, err
		}
	}

	// Configure column handlers
	if err := configureColumnHandlers(t, cfg, df, tgtConn, tableTmp); err != nil {
		err = g.Error(err, "could not configure column handlers")
		return 0, err
	}

	// Set batch limits BEFORE Unpause so NewBatch / in-flight batches see them.
	if batchLimit := cfg.Target.Options.BatchLimit; batchLimit != nil {
		df.SetBatchLimit(*batchLimit)
	}
	if dStr := cfg.Target.Options.BatchMaxDuration; dStr != nil && *dStr != "" {
		d, err := time.ParseDuration(*dStr)
		if err != nil {
			return 0, g.Error(err, "could not parse batch_max_duration: %s", *dStr)
		}
		df.SetBatchMaxDuration(d)
	}

	df.Unpause() // Resume dataflow
	t.SetProgress("streaming data")

	// Bulk import data into temp table
	cnt, err = tgtConn.BulkImportFlow(tableTmp.FullName(), df)
	if err != nil {
		tgtConn.Rollback()
		if cast.ToBool(os.Getenv("SLING_CLI")) && cfg.sourceIsFile() {
			err = g.Error(err, "could not insert into %s.", tableTmp.FullName())
		} else {
			err = g.Error(err, "could not insert into "+tableTmp.FullName())
		}
		return 0, err
	}

	if err := tgtConn.Commit(); err != nil {
		err = g.Error(err, "could not commit transaction")
		return 0, err
	}

	t.PBar.Finish()

	// Validate data
	tCnt, err := tgtConn.GetCount(tableTmp.FullName())
	if err != nil {
		err = g.Error(err, "could not get count for temp table "+tableTmp.FullName())
		return 0, err
	} else if tCnt >= 0 {
		if cnt != cast.ToUint64(tCnt) {
			switch tgtConn.GetType() {
			case dbio.TypeDbStarRocks:
				if cast.ToBool(tgtConn.GetProp("use_bulk")) {
					// starrocks count can lag behind due to StarRocks’ async compaction/visibility.
					// see https://github.com/slingdata-io/sling-cli/issues/644
					// there is also a direct response check in database_starrocks.go, which would have errored, so we're good.
					goto skipCountCompareError
				}
				fallthrough // if not bulk loaded, then do error
			default:
				err = g.Error("post-load row count check returned a mismatch on the temp table %s: target count (%d) != stream count (%d). Aborting", tableTmp.FullName(), tCnt, cnt)
				return 0, err
			}
		skipCountCompareError:
		} else if tCnt == 0 && len(sampleData.Rows) > 0 {
			err = g.Error("Loaded 0 records while sample data has %d records. Exiting.", len(sampleData.Rows))
			return 0, err
		}
	}

	// Handle empty data case
	if cnt == 0 && !cast.ToBool(os.Getenv("SLING_ALLOW_EMPTY_TABLES")) && !cast.ToBool(os.Getenv("SLING_ALLOW_EMPTY")) {
		g.Warn("no data or records found in stream. Nothing to do. To allow Sling to create empty tables, set SLING_ALLOW_EMPTY=TRUE")
		return 0, nil
	} else if cnt > 0 {
		// FIXME: find root cause of why columns don't sync while streaming
		df.SyncColumns()

		// Aggregate stats from stream processors
		df.Inferred = !cfg.sourceIsFile() // Re-infer if source is file
		df.SyncStats()

		// Checksum Comparison, data quality. Limit to env var SLING_CHECKSUM_ROWS, cause sums get too high
		if val := cast.ToUint64(os.Getenv("SLING_CHECKSUM_ROWS")); val > 0 && df.Count() <= val {
			err = tgtConn.CompareChecksums(tableTmp.FullName(), df.Columns)
			if err != nil {
				return
			}
		}
	}

	// a source TRUNCATE empties the target first. It runs in the final transaction
	// for PG-like targets and soft delete. Other targets auto-commit a TRUNCATE.
	inTx := tgtConn.GetType().IsPostgresLike() || t.cdcSoftDelete(cfg)
	if t.cdcTruncate && !inTx {
		if exists, _ := tgtConn.TableExists(targetTable); exists {
			if err := t.cdcEmptyTarget(df.Context.Ctx, cfg, tgtConn, targetTable); err != nil {
				return 0, err
			}
		}
	}

	// need to contain the final write in a transcation after data is loaded
	txOptions = determineTxOptions(cfg, tgtConn.GetType())
	if mergeInTx(cfg, tgtConn) {
		if err := tgtConn.BeginContext(df.Context.Ctx, &txOptions); err != nil {
			err = g.Error(err, "could not open transaction to write to final table")
			return 0, err
		}
	} else {
		g.Debug("merging into %s without a transaction (DuckDB 1.x)", targetTable.FullName())
	}

	defer tgtConn.Rollback() // rollback in case of error

	setStage("5 - prepare-final")

	// Prepare final table operations
	if err = prepareFinal(t, cfg, tgtConn, targetTable, df, false); err != nil {
		err = g.Error(err, "error preparing final table")
		return 0, err
	}

	// pre-merge-hooks
	if err = t.ExecuteHooks(HookStagePreMerge); err != nil {
		err = g.Error(err, "error executing pre-merge hooks")
		return 0, err
	}

	if t.cdcTruncate && inTx {
		if err := t.cdcEmptyTarget(df.Context.Ctx, cfg, tgtConn, targetTable); err != nil {
			return 0, err
		}
	}

	// Put data from tmp to final
	setStage("5 - load-into-final")

	// Transfer data from temp to final table
	if cnt == 0 {
		t.SetProgress("0 rows inserted. Nothing to do.")
	} else if err := mergeData(cfg, tgtConn, tableTmp, targetTable); err != nil {
		err = g.Error(err, "error merging data from temp to final table")
		return 0, err
	}

	// post-merge-hooks
	if err = t.ExecuteHooks(HookStagePostMerge); err != nil {
		err = g.Error(err, "error executing post-merge hooks")
		return 0, err
	}

	// Commit transaction
	if err := tgtConn.Commit(); err != nil {
		err = g.Error(err, "could not commit final transaction")
		return 0, err
	}

	// Apply schema migration attributes (foreign keys, indexes) after commit
	applySchemaAttributes(cfg, tgtConn, targetTable, df.Columns)

	// Set progress as finished
	if err := df.Err(); err != nil {
		setStage("6 - closing")
		return cnt, err
	}

	setStage("6 - closing")

	return cnt, nil
}

// cdcSoftDelete is true when the CDC target marks deletes instead of removing rows.
func (t *TaskExecution) cdcSoftDelete(cfg *Config) bool {
	ms := cfg.Target.Options.MergeStrategy
	return ms != nil && *ms == database.MergeStrategyChangeCaptureSoft
}

// cdcTruncateTemplate returns the SQL template that applies a source TRUNCATE.
// It is empty when the target cannot apply it.
func (t *TaskExecution) cdcTruncateTemplate(cfg *Config, tgtConn database.Connection) string {
	key := "core.cdc_truncate"
	if t.cdcSoftDelete(cfg) {
		key = "core.cdc_truncate_soft"
	}
	tmpl := strings.TrimSpace(tgtConn.GetTemplateValue(key))
	if tmpl == "null" {
		return ""
	}
	return tmpl
}

// cdcCanTruncate is true when a source TRUNCATE applies to the target.
// The direct write targets have no temp table merge to hold it.
func (t *TaskExecution) cdcCanTruncate(cfg *Config, tgtConn database.Connection) bool {
	switch tgtConn.GetType() {
	case dbio.TypeDbIceberg, dbio.TypeDbMongoDB, dbio.TypeDbElasticsearch, dbio.TypeDbOpenSearch,
		dbio.TypeDbAzureTable, dbio.TypeDbScyllaDB, dbio.TypeDbDynamoDB:
		return false
	}
	return !cfg.Target.Options.IsDirectInsert() && t.cdcTruncateTemplate(cfg, tgtConn) != ""
}

// cdcEmptyTarget applies a source TRUNCATE to the target table.
// It removes the rows, or marks them as deleted in soft delete mode.
func (t *TaskExecution) cdcEmptyTarget(ctx context.Context, cfg *Config, tgtConn database.Connection, table database.Table) error {
	sql := g.R(t.cdcTruncateTemplate(cfg, tgtConn), "table", table.FullName())
	if _, err := tgtConn.ExecContext(ctx, sql); err != nil {
		return g.Error(err, "could not apply the source TRUNCATE to %s", table.FullName())
	}
	g.Info("applied the source TRUNCATE to %s", table.FullName())
	return nil
}

func (t *TaskExecution) writeToDbDirectly(cfg *Config, df *iop.Dataflow, tgtConn database.Connection) (cnt uint64, err error) {
	// incremental+PK needs merge unless INSERT is upsert-by-PK
	upsertByInsert := g.In(tgtConn.GetType(), dbio.TypeDbScyllaDB, dbio.TypeDbMongoDB, dbio.TypeDbAzureTable, dbio.TypeDbDynamoDB)
	if g.In(cfg.Mode, IncrementalMode, BackfillMode) && len(cfg.Source.PrimaryKey()) > 0 && !upsertByInsert {
		return 0, g.Error("mode '%s' with a primary-key is not supported for direct write.", cfg.Mode)
	}

	// Initialize target table
	targetTable, err := initializeTargetTable(cfg, tgtConn)
	if err != nil {
		return 0, err
	}

	// Ensure schema exists
	if err := ensureSchemaExists(tgtConn, targetTable.Schema); err != nil {
		return 0, err
	}

	// Pause dataflow to set up DDL and handlers
	if paused := df.Pause(); !paused {
		err = g.Error("could not pause streams to infer columns")
		return 0, err
	}

	// Prepare dataflow
	sampleData, err := prepareDataflowForWriteDB(t, df, tgtConn)
	if err != nil {
		return 0, err
	}

	// Set table keys
	targetTable.Columns = sampleData.Columns
	if err := targetTable.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
		err = g.Error(err, "could not set keys for "+targetTable.FullName())
		return 0, err
	}

	// The DuckDB family loads in one sidecar transaction: prepareFinal creates
	// the table in it, so a rollback leaves no new table.
	duckTx := cfg.duckSidecarTarget(tgtConn)

	// Create final table
	createdNow := false
	if !duckTx {
		if createdNow, err = createTable(t, tgtConn, targetTable, sampleData, false); err != nil {
			return 0, err
		}
	}

	df.Columns = sampleData.Columns
	setStage("5 - load-into-final")

	// Begin transaction for final table operations
	txOptions := determineTxOptions(cfg, tgtConn.GetType())
	if err := tgtConn.BeginContext(df.Context.Ctx, &txOptions); err != nil {
		err = g.Error(err, "could not open transaction to write to final table")
		return 0, err
	}

	defer tgtConn.Rollback()

	// Prepare final table operations & handlers
	if err = prepareFinal(t, cfg, tgtConn, targetTable, df, createdNow); err != nil {
		err = g.Error(err, "error preparing final table")
		return 0, err
	}

	// an append cannot compare the stream count with the table count
	countBefore := int64(-1)
	if duckTx && g.In(cfg.Mode, IncrementalMode, SnapshotMode) {
		if countBefore, err = tgtConn.GetCount(targetTable.FullName()); err != nil {
			return 0, g.Error(err, "could not get count from final table %s", targetTable.FullName())
		}
	}

	if err := t.checkTableDDLColumns(cfg, tgtConn, targetTable, df.Columns); err != nil {
		return 0, err
	}

	// pre-merge-hooks
	if err = t.ExecuteHooks(HookStagePreMerge); err != nil {
		err = g.Error(err, "error executing pre-merge hooks")
		return 0, err
	}

	// Set batch limits BEFORE Unpause so NewBatch / in-flight batches see them.
	if batchLimit := cfg.Target.Options.BatchLimit; batchLimit != nil {
		df.SetBatchLimit(*batchLimit)
	}
	if dStr := cfg.Target.Options.BatchMaxDuration; dStr != nil && *dStr != "" {
		d, err := time.ParseDuration(*dStr)
		if err != nil {
			return 0, g.Error(err, "could not parse batch_max_duration: %s", *dStr)
		}
		df.SetBatchMaxDuration(d)
	}

	df.Unpause() // Resume dataflow
	t.SetProgress("streaming data (direct insert)")

	// Bulk import data directly into final table
	cnt, err = tgtConn.BulkImportFlow(targetTable.FullName(), df)
	if err != nil {
		tgtConn.Rollback()
		err = g.Error(err, "could not insert into "+targetTable.FullName())
		return 0, err
	}

	if duckTx {
		if err = df.Err(); err != nil {
			return 0, g.Error(err, "could not insert into "+targetTable.FullName())
		}

		// as the temp table path: no data leaves the final table as it was
		if cnt == 0 && !cast.ToBool(os.Getenv("SLING_ALLOW_EMPTY_TABLES")) && !cast.ToBool(os.Getenv("SLING_ALLOW_EMPTY")) {
			if err = tgtConn.Rollback(); err != nil {
				return 0, g.Error(err, "could not roll back the load of "+targetTable.FullName())
			}
			g.Warn("no data or records found in stream. Nothing to do. To allow Sling to create empty tables, set SLING_ALLOW_EMPTY=TRUE")
			return 0, nil
		}

		if countBefore >= 0 {
			countAfter, err := tgtConn.GetCount(targetTable.FullName())
			if err != nil {
				return 0, g.Error(err, "could not get count from final table %s", targetTable.FullName())
			} else if countAfter >= 0 && cast.ToUint64(countAfter-countBefore) != cnt {
				err = g.Error("post-load row count check returned a mismatch on table %s: inserted (%d) != stream count (%d). Aborting", targetTable.FullName(), countAfter-countBefore, cnt)
				return 0, err
			}
		}
	}

	// Sync columns and stats from stream processors (needed for incremental state)
	df.SyncColumns()
	df.SyncStats()

	// Validate data only for full-refresh or truncate
	// otherwise, we cannot validate the data.
	if g.In(cfg.Mode, FullRefreshMode, TruncateMode) {
		tCnt, err := tgtConn.GetCount(targetTable.FullName())
		if err != nil {
			err = g.Error(err, "could not get count from final table %s", targetTable.FullName())
			return 0, err
		}
		if tCnt >= 0 && cnt != cast.ToUint64(tCnt) {
			switch tgtConn.GetType() {
			case dbio.TypeDbStarRocks:
				if cast.ToBool(tgtConn.GetProp("use_bulk")) {
					// starrocks count can lag behind due to StarRocks’ async compaction/visibility.
					// see https://github.com/slingdata-io/sling-cli/issues/644
					// there is also a direct response check in database_starrocks.go, which would have errored, so we're good.
					goto skipCountCompareError
				}
				fallthrough // if not bulk loaded, then do error
			default:
				err = g.Error("post-load row count check returned a mismatch on table %s: target count (%d) != stream count (%d). Aborting", targetTable.FullName(), tCnt, cnt)
				return 0, err
			}
		skipCountCompareError:
		} else if tCnt == 0 && len(sampleData.Rows) > 0 {
			err = g.Error("loaded 0 records while sample data has %d records. Exiting.", len(sampleData.Rows))
			return 0, err
		}

		if cnt > 0 {
			// Checksum Comparison, data quality. Limit to env var SLING_CHECKSUM_ROWS, cause sums get too high
			if val := cast.ToUint64(os.Getenv("SLING_CHECKSUM_ROWS")); val > 0 && df.Count() <= val {
				err = tgtConn.CompareChecksums(targetTable.FullName(), df.Columns)
				if err != nil {
					return cnt, g.Error(err, "error validating checksums")
				}
			}
		}
	}

	// post-merge-hooks
	if err = t.ExecuteHooks(HookStagePostMerge); err != nil {
		err = g.Error(err, "error executing post-merge hooks")
		return 0, err
	}

	// Commit final transaction
	if err := tgtConn.Commit(); err != nil {
		err = g.Error(err, "could not commit final transaction")
		return 0, err
	}

	// Apply schema migration attributes (foreign keys, indexes) after commit
	applySchemaAttributes(cfg, tgtConn, targetTable, df.Columns)

	// Handle empty data case
	if cnt == 0 {
		g.Warn("no data or records found in stream. Nothing to insert.")
	}

	// Finalize progress
	if err := df.Err(); err != nil {
		setStage("6 - closing")
		return cnt, err
	}

	setStage("6 - closing")
	return cnt, nil
}

func (t *TaskExecution) writeToIcebergMerge(cfg *Config, df *iop.Dataflow, tgtConn database.Connection) (cnt uint64, err error) {
	icebergConn, ok := tgtConn.Self().(*database.IcebergConn)
	if !ok {
		return 0, g.Error("iceberg merge requires IcebergConn")
	}

	if len(cfg.Source.PrimaryKey()) == 0 {
		return 0, g.Error("Iceberg merge requires a primary-key")
	}

	if err = icebergConn.CheckMergeSupported(); err != nil {
		return 0, err
	}

	targetTable, err := initializeTargetTable(cfg, tgtConn)
	if err != nil {
		return 0, err
	}

	if err := ensureSchemaExists(tgtConn, targetTable.Schema); err != nil {
		return 0, err
	}

	if paused := df.Pause(); !paused {
		return 0, g.Error("could not pause streams to infer columns")
	}

	sampleData, err := prepareDataflowForWriteDB(t, df, tgtConn)
	if err != nil {
		return 0, err
	}

	targetTable.Columns = sampleData.Columns
	if err := targetTable.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
		return 0, g.Error(err, "could not set keys for "+targetTable.FullName())
	}

	created, err := createTable(t, tgtConn, targetTable, sampleData, false)
	if err != nil {
		return 0, err
	}

	if !created {
		if addNew := cfg.Target.Options.AddNewColumns; addNew != nil && *addNew {
			if _, err := icebergConn.AddMissingColumns(targetTable, sampleData.Columns); err != nil {
				return 0, g.Error(err, "could not add missing columns")
			}
		} else if missing, err := icebergConn.MissingColumns(targetTable, sampleData.Columns); err != nil {
			g.Debug("could not check missing columns: %s", err.Error())
		} else if len(missing) > 0 {
			g.Warn(
				"source columns %s are not in Iceberg table %s. Sling does not write them, because target_options.add_new_columns is false.",
				strings.Join(missing.Names(), ", "), targetTable.FullName(),
			)
		}
	}

	df.Columns = sampleData.Columns
	setStage("5 - load-into-final")

	if err = t.ExecuteHooks(HookStagePreMerge); err != nil {
		return 0, g.Error(err, "error executing pre-merge hooks")
	}

	df.Unpause()
	t.SetProgress("streaming data (iceberg merge)")

	ds := iop.MergeDataflow(df)
	pk := cfg.Source.PrimaryKey()
	if casing := cfg.Target.Options.ColumnCasing; casing != nil {
		for i, col := range pk {
			pk[i] = casing.Apply(col, tgtConn.GetType())
		}
	}

	batchRows := database.IcebergMergeBatchRowsDefault
	if bl := cfg.Target.Options.BatchLimit; bl != nil {
		batchRows = *bl
	}

	cnt, err = icebergConn.MergeStream(targetTable.FullName(), ds, database.IcebergMergeOptions{
		PKFields:  pk,
		Strategy:  cfg.Target.Options.MergeStrategy,
		BatchRows: batchRows,
	})
	if err != nil {
		return 0, g.Error(err, "could not merge into "+targetTable.FullName())
	}

	df.SyncColumns()
	df.SyncStats()

	if err = t.ExecuteHooks(HookStagePostMerge); err != nil {
		return 0, g.Error(err, "error executing post-merge hooks")
	}

	applySchemaAttributes(cfg, tgtConn, targetTable, df.Columns)

	if cnt == 0 {
		g.Warn("no data or records found in stream. Nothing to merge.")
	}

	if err := df.Err(); err != nil {
		setStage("6 - closing")
		return cnt, err
	}

	setStage("6 - closing")
	return cnt, nil
}

// applySchemaAttributes applies foreign keys and indexes when schema migration is enabled
// dfColumns should contain the source columns with FK/index metadata from the dataflow
func applySchemaAttributes(cfg *Config, tgtConn database.Connection, targetTable database.Table, dfColumns iop.Columns) (err error) {

	targetTable.Columns = dfColumns // sync source metadata

	schemaMigrator := database.NewSchemaMigrator(&database.SchemaMigratorConfig{
		SourceConn:  cfg.SrcConn.Database,
		TargetConn:  tgtConn,
		Sourcetable: cfg.Source.table,
		TargetTable: targetTable,
	})
	if !schemaMigrator.IsEnabled() {
		return
	}

	err = schemaMigrator.Apply()

	return
}

func determineTxOptions(cfg *Config, dbType dbio.Type) sql.TxOptions {
	if il := cfg.Target.Options.IsolationLevel; il != nil {
		return sql.TxOptions{Isolation: il.AsSqlIsolationLevel()}
	}

	switch dbType {
	case dbio.TypeDbSnowflake, dbio.TypeDbDuckDb:
		return sql.TxOptions{}
	case dbio.TypeDbClickhouse, dbio.TypeDbProton, dbio.TypeDbOracle, dbio.TypeDbExasol, dbio.TypeDbHana:
		return sql.TxOptions{Isolation: sql.LevelDefault}
	default:
		return sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: false}
	}
}

// checkTableDDLColumns returns an error when a table made from a custom
// table_ddl does not have a metadata column (_sling_*) of the stream.
func (t *TaskExecution) checkTableDDLColumns(cfg *Config, tgtConn database.Connection, table database.Table, streamCols iop.Columns) error {
	if table.DDL == "" {
		return nil
	}

	var metaCols iop.Columns
	for _, col := range streamCols {
		if _, ok := col.Metadata["sling_metadata"]; ok {
			metaCols = append(metaCols, col)
		}
	}
	if len(metaCols) == 0 {
		return nil
	}

	tableCols, err := tgtConn.GetColumns(table.FullName())
	if err != nil {
		g.Debug("could not get columns of %s to check table_ddl: %s", table.FullName(), err.Error())
		return nil
	}

	var names, defs []string
	for _, col := range metaCols {
		if tableCols.GetColumn(col.Name) != nil {
			continue
		}
		names = append(names, g.F(`"%s"`, col.Name))
		if nativeType, err := tgtConn.GetNativeType(col); err == nil && nativeType != "" {
			defs = append(defs, g.F(`"%s %s"`, col.Name, nativeType))
		} else {
			defs = append(defs, g.F(`"%s"`, col.Name))
		}
	}
	if len(names) == 0 {
		return nil
	}

	noun := lo.Ternary(len(names) == 1, "column", "columns")
	return g.Error(
		"target_options.table_ddl does not define %s %s, which Sling adds to the stream (mode %q). Add %s to table_ddl, or use {col_types}.",
		noun, strings.Join(names, ", "), string(cfg.Mode), strings.Join(defs, ", "),
	)
}

func initializeTargetTable(cfg *Config, tgtConn database.Connection) (database.Table, error) {
	targetTable, err := database.ParseTableName(cfg.Target.Object, tgtConn.GetType())
	if err != nil {
		return database.Table{}, g.Error(err, "could not parse object table name")
	}

	if cfg.Target.Options.TableDDL != nil {
		targetTable.DDL = *cfg.Target.Options.TableDDL
		if strings.HasPrefix(targetTable.DDL, "file://") {
			targetTable.DDL, err = GetSQLText(targetTable.DDL)
			if err != nil {
				return database.Table{}, g.Error(err, "could not read ddl file")
			}
		}
	}

	// inject variables
	fm, err := cfg.GetFormatMap()
	if err != nil {
		return database.Table{}, err
	}
	fm["table"] = targetTable.Raw
	targetTable.DDL, err = cfg.evaluator.RenderString(targetTable.DDL, fm)
	if err != nil {
		return database.Table{}, g.Error(err, "could not render target table DDL")
	}

	targetTable.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys)

	// check table ddl
	if targetTable.DDL != "" && !strings.Contains(targetTable.DDL, targetTable.Raw) {
		err = g.Error("the table DDL provided needs to contains the exact object table name: %s\nProvided:\n%s", targetTable.Raw, targetTable.DDL)
		return database.Table{}, err
	}

	return targetTable, nil
}

func makeTempTableName(connType dbio.Type, base database.Table, suffix string) (tableTmp database.Table) {
	tableTmp = base

	// tmp table name normalization to not have mixed case
	tableTmp.Name = strings.ToLower(tableTmp.Name)
	if connType.DBNameUpperCase() {
		tableTmp.Name = strings.ToUpper(tableTmp.Name)
		suffix = strings.ToUpper(suffix)
	}

	if g.In(connType, dbio.TypeDbOracle) {
		if len(tableTmp.Name) > 30-len(suffix)-2 {
			tableTmp.Name = tableTmp.Name[:(30 - len(suffix) - 2 - 1)] // Max 30 chars
		}

		// some weird column / commit error, not picking up latest columns
		suffix2 := g.RandString(g.NumericRunes, 1) + strings.ToUpper(g.RandString(g.AlphaNumericRunes, 1))
		suffix += suffix2
	}

	tableTmp.Name += suffix

	return
}

func initializeTempTable(cfg *Config, tgtConn database.Connection, targetTable database.Table) (database.Table, error) {
	var tableTmp database.Table
	var err error

	if cfg.Target.Options.TableTmp == "" {
		tableTmp, err = database.ParseTableName(cfg.Target.Object, tgtConn.GetType())
		if err != nil {
			return database.Table{}, g.Error(err, "could not parse object table name")
		}
		tableTmp = makeTempTableName(tgtConn.GetType(), tableTmp, "_tmp")
		cfg.Target.Options.TableTmp = tableTmp.FullName()
	} else {
		tableTmp, err = database.ParseTableName(cfg.Target.Options.TableTmp, tgtConn.GetType())
		if err != nil {
			return database.Table{}, g.Error(err, "could not parse temp table name")
		}

		// inherit the target's database so the temp table lands alongside it
		if tableTmp.Database == "" {
			tableTmp.Database = targetTable.Database
		}
	}

	// Set DDL for temp table
	tableTmp.DDL = strings.Replace(targetTable.DDL, targetTable.Raw, tableTmp.FullName(), 1)
	tableTmp.DDL = strings.ReplaceAll(tableTmp.DDL, targetTable.FullName(), tableTmp.FullName())
	tableTmp.Raw = tableTmp.FullName()
	if err := tableTmp.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
		return database.Table{}, g.Error(err, "could not set keys for "+tableTmp.FullName())
	}

	return tableTmp, nil
}

func ensureSchemaExists(tgtConn database.Connection, schemaName string) error {
	if _, err := createSchemaIfNotExists(tgtConn, schemaName); err != nil {
		return g.Error(err, "error checking & creating schema "+schemaName)
	}
	return nil
}

func dropTableIfExists(tgtConn database.Connection, tableName string) error {
	if err := tgtConn.DropTable(tableName); err != nil {
		return g.Error(err, "could not drop table "+tableName)
	}
	return nil
}

// keepOracleNationalTypes gives the temp columns the national (N) types of an
// existing Oracle target. Else a VARCHAR2 temp column loses the text that the
// database charset cannot hold before it gets to the NVARCHAR2 target.
func keepOracleNationalTypes(cfg *Config, tgtConn database.Connection, cols iop.Columns) iop.Columns {
	tgtCols, _ := pullTargetTableColumns(cfg, tgtConn, false)
	if len(tgtCols) == 0 {
		return cols
	}

	tmpCols := cols.Clone()
	for i, col := range tmpCols {
		tgtCol := tgtCols.GetColumn(col.Name)
		if tgtCol == nil {
			continue
		}
		switch strings.ToUpper(tgtCol.DbType) {
		case "NVARCHAR2", "NCHAR":
			tmpCols[i].DbType = "NVARCHAR2"
		case "NCLOB":
			tmpCols[i].DbType = "NCLOB"
		}
	}
	return tmpCols
}

func createTable(t *TaskExecution, tgtConn database.Connection, table database.Table, sampleData iop.Dataset, isTemp bool) (created bool, err error) {
	created, err = createTableIfNotExists(tgtConn, sampleData, &table, isTemp)
	if errors.As(err, new(tableExistsError)) && !isTemp && t.Config.WithChunking() {
		// a chunk in a different process created it
		g.Debug("table %s was created by a different chunk", table.FullName())
		return false, nil
	} else if err != nil {
		return false, g.Error(err, "could not create table "+table.FullName())
	}
	if created {
		t.SetProgress("created table %s", table.FullName())
	}
	return created, nil
}

func configureColumnHandlers(t *TaskExecution, cfg *Config, df *iop.Dataflow, tgtConn database.Connection, table database.Table) error {
	adjustColumnType := cfg.Target.Options.AdjustColumnType != nil && *cfg.Target.Options.AdjustColumnType

	// set OnColumnChanged
	if adjustColumnType {
		df.OnColumnChanged = func(col iop.Column) error {
			var err error
			table.Columns, err = tgtConn.GetSQLColumns(table)
			if err != nil {
				return g.Error(err, "could not get table columns for schema change")
			}

			// preserve keys
			if err := table.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
				return g.Error(err, "could not set keys for "+table.FullName())
			}

			ok, err := tgtConn.OptimizeTable(&table, iop.Columns{col}, true)
			if err != nil {
				return g.Error(err, "could not change table schema")
			} else if ok {
				cfg.Target.Columns = table.Columns
			} else {
				// revert to old type
				col.Type = df.Columns[col.Position-1].Type
			}
			df.Columns.Merge(iop.Columns{col}, true)

			return nil
		}
	}

	// set OnColumnAdded handler if adding new columns is enabled
	if cfg.Target.Options.AddNewColumns != nil && *cfg.Target.Options.AddNewColumns {
		df.OnColumnAdded = func(col iop.Column) error {

			// sleep to allow transaction to close
			time.Sleep(300 * time.Millisecond)

			// df.Context.Lock()
			// defer df.Context.Unlock()

			ok, err := tgtConn.AddMissingColumns(table, iop.Columns{col})
			if err != nil {
				return g.Error(err, "could not add missing columns")
			}
			if ok {
				if _, err := pullTargetTempTableColumns(t.Config, tgtConn, true); err != nil {
					return g.Error(err, "could not get table columns")
				}
			}
			return nil
		}
	}

	return nil
}

func prepareDataflowForWriteDB(t *TaskExecution, df *iop.Dataflow, tgtConn database.Connection) (iop.Dataset, error) {

	// if final target column is string and source col is uuid, we need to match type
	// otherwise, there could be a upper case/lower case difference, since sling now supports uuid type
	for i, srcCol := range df.Columns {
		tgtCol := t.Config.Target.columns.GetColumn(srcCol.Name)
		if srcCol.Type == iop.UUIDType && tgtCol != nil {
			df.Columns[i].Type = tgtCol.Type // match type
			for _, ds := range df.Streams {
				// apply to datastream level
				if col := ds.Columns.GetColumn(srcCol.Name); col != nil {
					col.Type = tgtCol.Type
				}
			}
		}
	}

	sampleData := df.BufferDataset()
	if !sampleData.Inferred {
		sampleData.SafeInference = true
		sampleData.InferColumnTypes()
		df.Columns = sampleData.Columns
	}

	return sampleData, nil
}

func prepareFinal(
	t *TaskExecution,
	cfg *Config,
	tgtConn database.Connection,
	targetTable database.Table,
	df *iop.Dataflow,
	createdNow bool,
) error {

	// Handle Full Refresh Mode: Drop the target table if it exists
	// Don't drop if full refreshing with range, will already have been dropped
	// Don't drop a table that this run just made (a drop can be denied)
	if cfg.Mode == FullRefreshMode && !createdNow && !t.Config.IsFullRefreshWithChunking() {
		if err := tgtConn.DropTable(targetTable.FullName()); err != nil {
			return g.Error(err, "could not drop table "+targetTable.FullName())
		}
	}

	// Create the target table if it does not exist
	sample := iop.NewDataset(df.Columns)
	sample.Rows = df.Buffer
	sample.Inferred = true // already inferred with SyncStats

	created, err := createTable(t, tgtConn, targetTable, sample, false)
	if err != nil {
		return err
	} else if !created && cfg.Mode == TruncateMode && !t.Config.IsTruncateWithChunking() {
		// Truncate table since it exists
		// Don't truncate if refreshing with range, will already have been truncated
		if err := database.TruncateTable(tgtConn, targetTable.FullName()); err != nil {
			return err
		}
		t.SetProgress("truncated table %s", targetTable.FullName())
	}

	// If the table wasn't created and we're not in Full Refresh Mode, handle schema updates
	if !created && cfg.Mode != FullRefreshMode {
		// Add missing columns if the option is enabled
		if cfg.Target.Options.AddNewColumns != nil && *cfg.Target.Options.AddNewColumns {
			if ok, err := tgtConn.AddMissingColumns(targetTable, sample.Columns); err != nil {
				return g.Error(err, "could not add missing columns")
			} else if ok {
				if targetTable.Columns, err = pullTargetTableColumns(cfg, tgtConn, true); err != nil {
					return g.Error(err, "could not get table columns")
				}
			}
		}

		// Adjust column types if the option is enabled
		if cfg.Target.Options.AdjustColumnType != nil && *cfg.Target.Options.AdjustColumnType {
			if targetTable.Columns, err = tgtConn.GetSQLColumns(targetTable); err != nil {
				return g.Error(err, "could not get table columns for optimization")
			}

			// Preserve keys after fetching columns
			if err := targetTable.SetKeys(cfg.Source.PrimaryKey(), cfg.Source.UpdateKey, cfg.Target.Options.TableKeys); err != nil {
				return g.Error(err, "could not set keys for "+targetTable.FullName())
			}

			ok, err := tgtConn.OptimizeTable(&targetTable, sample.Columns, false)
			if err != nil {
				return g.Error(err, "could not optimize table schema")
			}
			if ok {
				cfg.Target.Columns = targetTable.Columns
				for i := range df.Columns {
					df.Columns[i].Type = targetTable.Columns[i].Type
					df.Columns[i].DbType = targetTable.Columns[i].DbType
					for _, ds := range df.StreamMap {
						if len(ds.Columns) == len(df.Columns) {
							ds.Columns[i].Type = targetTable.Columns[i].Type
							ds.Columns[i].DbType = targetTable.Columns[i].DbType
						}
					}
				}
			}
		}
	}

	return nil
}

func mergeData(cfg *Config, tgtConn database.Connection, tableTmp, targetTable database.Table) error {
	if cfg.Mode == FullRefreshMode && g.In(tgtConn.GetType(), dbio.TypeDbIceberg) {
		// Use swap, we cannot yet insert from one table to another
		return transferBySwappingTables(tgtConn, tableTmp, targetTable)
	}

	if (cfg.Mode == IncrementalMode && len(cfg.Source.PrimaryKey()) == 0) || cfg.Mode == SnapshotMode || cfg.Mode == FullRefreshMode || cfg.Mode == TruncateMode {
		// insert directly
		if err := insertFromTemp(cfg, tgtConn); err != nil {
			err = g.Error(err, "could not insert from temp")
			return err
		}
		return nil
	}

	if cfg.Mode == IncrementalMode || cfg.Mode == BackfillMode {
		// execute merge
		if err := performMerge(tgtConn, tableTmp, targetTable, cfg); err != nil {
			err = g.Error(err, "could not merge from temp into final")
			return err
		}
		return nil
	}

	if cfg.Mode == ChangeCaptureMode {
		if err := performMerge(tgtConn, tableTmp, targetTable, cfg); err != nil {
			err = g.Error(err, "could not merge CDC changes from temp into final")
			return err
		}
		return nil
	}

	var err error
	err = g.Error(err, "unsupported transfer mode: %s", cfg.Mode)
	return err
}

func transferBySwappingTables(tgtConn database.Connection, tableTmp, targetTable database.Table) error {
	g.Debug("swapping temporary table %s with target table %s", tableTmp.FullName(), targetTable.FullName())
	if err := tgtConn.SwapTable(tableTmp.FullName(), targetTable.FullName()); err != nil {
		err = g.Error(err, "could not swap tables %s to %s", tableTmp.FullName(), targetTable.FullName())
		return err
	}
	return nil
}

// writeDataflowViaTempDuckDB is to use a temporary duckdb, especially for writing parquet files.
// duckdb has the best parquet file writer, also allows partitioning
func writeDataflowViaTempDuckDB(t *TaskExecution, df *iop.Dataflow, fs filesys.FileSysClient, uri string) (bw int64, err error) {
	// push to temp duck file
	var duckConn database.Connection

	tempTable, _ := database.ParseTableName("main.sling_temp", dbio.TypeDbDuckDb)
	folder := path.Join(env.GetTempFolder(), "duckdb", g.RandSuffix(tempTable.Name, 3))
	defer env.RemoveAllLocalTempFile(folder)

	duckPath := env.CleanWindowsPath(path.Join(folder, "db"))
	// geometry_as_varchar: the staging table stores geometry as hex WKB
	// varchar; the copy projection parses it at export
	duckConn, err = database.NewConnContext(t.Context.Ctx, "duckdb://"+duckPath, "geometry_as_varchar=true")
	if err != nil {
		err = g.Error(err, "Could not create temp duckdb connection")
		return bw, err
	}
	defer duckConn.Close()

	// create table
	_, err = createTableIfNotExists(duckConn, df.BufferDataset(), &tempTable, false)
	if err != nil {
		err = g.Error(err, "Could not create temp duckdb table")
		return bw, err
	}

	_, err = duckConn.BulkImportFlow(tempTable.FullName(), df)
	if err != nil {
		err = g.Error(err, "Could not write to temp duckdb table")
		return bw, err
	}

	// export to local file
	if err = os.MkdirAll(folder, 0755); err != nil {
		err = g.Error(err, "Could not create temp duckdb output folder")
		return bw, err
	}

	// get duckdb instance
	duck := duckConn.(*database.DuckDbConn).DuckDb()

	copyOptions := iop.DuckDbCopyOptions{
		Format:             t.Config.Target.ObjectFileFormat(),
		Compression:        g.PtrVal(t.Config.Target.Options.Compression),
		PartitionFields:    iop.ExtractPartitionFields(uri),
		PartitionKey:       t.Config.Source.UpdateKey,
		WritePartitionCols: true,
		FileSizeBytes:      g.PtrVal(t.Config.Target.Options.FileMaxBytes),
		GeometryCRS:        fs.GetProp("geometry_crs"),
		Columns:            df.Columns,
	}

	// if one wishes to not write the partition columns
	// see https://github.com/slingdata-io/sling-cli/issues/634
	if val := os.Getenv("DUCKDB_WRITE_PARTITION_COLS"); val != "" {
		copyOptions.WritePartitionCols = cast.ToBool(val)
	}

	if len(copyOptions.PartitionFields) > 0 && copyOptions.PartitionKey == "" {
		return bw, g.Error("missing update_key in order to partition")
	}

	// duckdb cannot split partitioned output by size or rows
	if err = t.Config.validateFileTargetLimits(); err != nil {
		return bw, err
	}

	// if * is specified, set default FileSizeBytes,
	if strings.Contains(uri, "*") && copyOptions.FileSizeBytes == 0 {
		copyOptions.FileSizeBytes = 50 * 1024 * 1024 // 50MB default file size
	}

	// generate sql for parquet export
	localPath := env.CleanWindowsPath(path.Join(folder, "output"))
	sql, err := duck.GenerateCopyStatement(tempTable.FullName(), localPath, copyOptions)
	if err != nil {
		err = g.Error(err, "Could not generate duckdb copy statement")
		return bw, err
	}

	_, err = duckConn.Exec(sql)
	if iop.IsDuckDbProcDeath(err) {
		// the rows are on disk in the temp duckdb file, so a new sidecar can copy them again
		g.Warn("duckdb process died during export, retrying once: %s", g.ErrMsgSimple(err))
		_, err = duckConn.Exec(sql)
	}
	if err != nil {
		err = g.Error(err, "Could not write to parquet file")
		return bw, err
	}

	// copy files bytes recursively to target
	if strings.Contains(uri, "*") {
		uri = filesys.GetDeepestParent(uri) // get target folder, since split by files
	}

	// if any, remove partition fields from url. GetDeepestParent may remove
	{
		uri = strings.ReplaceAll(uri, "://", ":/:/:") // placeholder for cleaning
		for _, field := range copyOptions.PartitionFields {
			uri = strings.ReplaceAll(uri, g.F("{part_%s}", field), "")
			for {
				if !strings.Contains(uri, "//") {
					break
				}
				uri = strings.ReplaceAll(uri, "//", "/") // remove double slashes
			}
		}
		uri = strings.ReplaceAll(uri, ":/:/:", "://") // reverse placeholder
	}

	bw, err = filesys.CopyFromLocalRecursive(fs, localPath, uri)

	return bw, err
}

func performMerge(tgtConn database.Connection, tableTmp, targetTable database.Table, cfg *Config) error {
	tgtPrimaryKey := cfg.Source.PrimaryKey()
	if casing := cfg.Target.Options.ColumnCasing; casing != nil {
		for i, pk := range tgtPrimaryKey {
			tgtPrimaryKey[i] = casing.Apply(pk, tgtConn.GetType())
		}
	}

	strategyStr := tgtConn.GetTemplateValue("variable.default_merge_strategy")

	// Get merge strategy from config (nil means use database default)
	strategy := cfg.Target.Options.MergeStrategy
	if strategy != nil {
		strategyStr = string(*strategy)
	}
	g.Debug("merging from temporary table %s to final table %s with primary keys %v, strategy: %s",
		tableTmp.FullName(), targetTable.FullName(), tgtPrimaryKey, strategyStr)

	rowAffCnt, err := tgtConn.MergeWithStrategy(tableTmp.FullName(), targetTable.FullName(), tgtPrimaryKey, strategy)
	if err != nil {
		err = g.Error(err, "could not merge from temp into final")
		return err
	}
	if rowAffCnt > 0 {
		g.Debug("%d rows affected", cast.ToInt64(rowAffCnt))
	}
	return nil
}
