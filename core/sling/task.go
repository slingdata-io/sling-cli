package sling

import (
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/dustin/go-humanize"
	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

// Set in the store/store.go file for history keeping
var StoreSet = func(val any) error { return nil }

// TaskExecution is a sling ELT task run, synonymous to an execution
type TaskExecution struct {
	ExecID string     `json:"exec_id"`
	Config *Config    `json:"config"`
	Type   JobType    `json:"type"`
	Status ExecStatus `json:"status"` // while a ticker can run, write through setStatus
	Err    error      `json:"error"`  // same: setErr
	// StartTime is set only before the tickers start.
	StartTime *time.Time `json:"start_time"`
	EndTime   *time.Time `json:"end_time"` // same as Status: setEndTime
	Bytes     uint64     `json:"bytes"`
	Context   *g.Context `json:"-"`
	Progress  string     `json:"progress"`

	df            *iop.Dataflow `json:"-"`
	dfMu          sync.RWMutex  // guards df; only the task goroutine reads t.df directly, others call Df()
	statusMu      sync.RWMutex  // guards Status, Err and EndTime for readers on other goroutines; they call StatusSnapshot()
	rateMu        sync.Mutex    // guards prevRowCount, prevByteCount and lastIncrement
	data          *iop.Dataset  `json:"-"`
	prevRowCount  uint64
	prevByteCount uint64
	skipStream    bool      `json:"skip_stream"`
	lastIncrement time.Time // the time of last row increment (to determine stalling)
	OutputLines   chan *g.LogLine

	Replication    *ReplicationConfig `json:"replication"`
	ProgressHist   []string           `json:"progress_hist"`
	PBar           *ProgressBar       `json:"-"`
	ProcStatsStart g.ProcStats        `json:"-"` // process stats at beginning
	cleanupFuncs   []func()
	cleanedUp      bool
	cdcTruncate    bool // WriteToDb empties the target table first
	keepTgtOpen    bool // the cleanup drops the temp table but keeps the target connection open

	skipLakeMaintenance bool // set while writing the non-last chunks of an initial snapshot
}

// ExecutionStatus is an execution status object
type ExecutionStatus struct {
	JobID       int        `json:"job_id,omitempty"`
	ExecID      int64      `json:"exec_id,omitempty"`
	Status      ExecStatus `json:"status,omitempty"`
	Text        string     `json:"text,omitempty"`
	Rows        uint64     `json:"rows,omitempty"`
	Bytes       uint64     `json:"bytes,omitempty"`
	Percent     int        `json:"percent,omitempty"`
	Stalled     bool       `json:"stalled,omitempty"`
	Duration    *int       `json:"duration,omitempty"`
	AvgDuration int        `json:"avg_duration,omitempty"`
}

// NewTask creates a Sling task with given configuration
func NewTask(execID string, cfg *Config) (t *TaskExecution) {
	if execID == "" {
		execID = env.NewExecID()
	}

	t = &TaskExecution{
		ExecID:       execID,
		Config:       cfg,
		Status:       ExecStatusCreated,
		df:           iop.NewDataflow(),
		PBar:         NewPBar(time.Second),
		ProgressHist: []string{},
		cleanupFuncs: []func(){},
		OutputLines:  make(chan *g.LogLine, 5000),
	}

	err := cfg.Prepare()
	if err != nil {
		t.Err = g.Error(err, "could not prepare task")
		return
	}

	t.Type, err = cfg.DetermineType()
	if err != nil {
		t.Err = g.Error(err, "could not determine type")
		return
	}

	if ShowProgress {
		// progress bar ticker
		t.PBar = NewPBar(time.Second)
		ticker1s := time.NewTicker(1 * time.Second)
		go func() {
			defer ticker1s.Stop()

			for {
				select {
				case <-ticker1s.C:
					cnt := uint64(0)
					if df := t.Df(); df != nil {
						cnt = df.Count()
					}
					if cnt > 1000 {
						t.PBar.Start()
						t.PBar.bar.SetCurrent(cast.ToInt64(cnt))
						t.PBar.bar.Set("bytes", t.GetBytesString())
						rowRate, byteRate := t.GetRate(1)
						t.PBar.bar.Set("rowRate", g.F("%s r/s", humanize.Comma(rowRate)))
						t.PBar.bar.Set("byteRate", g.F("%s/s", humanize.Bytes(cast.ToUint64(byteRate))))
					}

				default:
					time.Sleep(100 * time.Millisecond)
					df := t.Df()
					if t.PBar.finished || (df != nil && df.Err() != nil) {
						if df != nil {
							t.PBar.bar.SetCurrent(cast.ToInt64(df.Count()))
						}
						t.PBar.Finish()
						return
					}
				}
			}
		}()
	}

	return
}

// SetProgress sets the progress
func (t *TaskExecution) SetProgress(text string, args ...interface{}) {
	progressText := g.F(text, args...)
	t.ProgressHist = append(t.ProgressHist, progressText)
	t.Progress = progressText
	if t.Replication == nil {
		return
	}
	if !t.PBar.started || t.PBar.finished {
		if strings.Contains(text, "execution failed") {
			text = env.RedString(text)
		}
		t.setLogDetails()
		// a continuous run makes a task for each stream in each cycle
		lo.Ternary(IsContinuousRunMode(), g.Debug, g.Info)(text, args...)
	} else {
		t.PBar.SetStatus(progressText)
	}
}

// TaskStatusSnapshot is a consistent copy of the status fields
type TaskStatusSnapshot struct {
	Status    ExecStatus
	Err       error
	StartTime *time.Time
	EndTime   *time.Time
}

// StatusSnapshot returns the status fields under the read lock
func (t *TaskExecution) StatusSnapshot() TaskStatusSnapshot {
	t.statusMu.RLock()
	defer t.statusMu.RUnlock()
	return TaskStatusSnapshot{Status: t.Status, Err: t.Err, StartTime: t.StartTime, EndTime: t.EndTime}
}

func (t *TaskExecution) setStatus(status ExecStatus) {
	t.statusMu.Lock()
	t.Status = status
	t.statusMu.Unlock()
}

func (t *TaskExecution) setErr(err error) {
	t.statusMu.Lock()
	t.Err = err
	t.statusMu.Unlock()
}

func (t *TaskExecution) setEndTime(end time.Time) {
	t.statusMu.Lock()
	t.EndTime = &end
	t.statusMu.Unlock()
}

func (t *TaskExecution) setLogDetails() {
	st := t.StatusSnapshot()
	var duration int
	if st.StartTime != nil {
		duration = int(time.Since(*st.StartTime).Seconds())
	}
	rowCount := t.GetCount()
	rowRate, byteRate := t.GetRate(1)
	bytes, _ := t.GetBytes()
	os.Setenv("SLING_LOG_DETAILS", g.Marshal(g.M(
		"run_file", t.Config.Env["SLING_CONFIG_PATH"],
		"run_type", "replication",
		"source_name", t.Config.SrcConn.Name,
		"source_type", t.Config.SrcConn.Type,
		"target_name", t.Config.TgtConn.Name,
		"target_type", t.Config.TgtConn.Type,
		"stream_name", t.Config.StreamName,
		"object_name", t.getTargetObjectValue(),
		"row_count", rowCount,
		"row_rate", rowRate,
		"byte_count", bytes,
		"byte_rate", byteRate,
		"status", st.Status,
		"duration", duration,
	)))
}

func (t *TaskExecution) GetSourceTable(srcConn ...database.Connection) (sTable database.Table, err error) {
	// Use connection's GetType() if available (allows ODBC/ADBC to use driver-specific SQL syntax)
	// Otherwise fall back to configured connection type
	if len(srcConn) > 0 && srcConn[0] != nil {
		sTable, err = database.ParseConnTableName(t.Config.Source.Stream, srcConn[0])
	} else {
		sTable, err = database.ParseTableName(t.Config.Source.Stream, t.Config.SrcConn.Type)
	}
	if err != nil {
		err = g.Error(err, "Could not parse source stream text")
	} else if !sTable.IsQuery() && sTable.Schema == "" {
		sTable.Schema = cast.ToString(t.Config.Source.Data["schema"])
	}
	return
}

func (t *TaskExecution) GetTargetTable(tempTableSuffix ...string) (tTable database.Table, err error) {
	tTable, err = database.ParseTableName(t.Config.Target.Object, t.Config.TgtConn.Type)
	if err != nil {
		err = g.Error(err, "Could not parse target object")
	} else if tTable.Schema == "" {
		tTable.Schema = cast.ToString(t.Config.Target.Data["schema"])
	}

	// add suffix to table name (for temp table)
	if len(tempTableSuffix) > 0 {
		tempTableSuffix[0] = strings.ToLower(tempTableSuffix[0])
		if t.Config.TgtConn.Type.DBNameUpperCase() {
			tempTableSuffix[0] = strings.ToUpper(tempTableSuffix[0])
		}
		tTable.Name = tTable.Name + tempTableSuffix[0]
	}

	tTable.Columns = t.Config.Target.columns

	return
}

// GetTotalBytes gets the inbound/oubound bytes of the task
func (t *TaskExecution) GetTotalBytes() (rcBytes, txBytes uint64) {
	procStatsEnd := g.GetProcStats(os.Getpid())

	switch {
	case g.In(t.Config.SrcConn.Type, dbio.TypeDbPostgres, dbio.TypeDbOracle, dbio.TypeDbMySQL, dbio.TypeDbStarRocks, dbio.TypeDbMariaDB):
		rcBytes = procStatsEnd.RcBytes - t.ProcStatsStart.RcBytes
	case g.In(t.Config.SrcConn.Type, dbio.TypeDbSnowflake, dbio.TypeDbBigQuery, dbio.TypeDbRedshift):
		rcBytes = procStatsEnd.RcBytes - t.ProcStatsStart.RcBytes
	case g.In(t.Config.SrcConn.Type, dbio.TypeFileLocal):
		rcBytes = procStatsEnd.ReadBytes - t.ProcStatsStart.ReadBytes
	default:
	}

	switch {
	case g.In(t.Config.TgtConn.Type, dbio.TypeDbPostgres, dbio.TypeDbOracle, dbio.TypeDbMySQL):
		txBytes = procStatsEnd.TxBytes - t.ProcStatsStart.TxBytes
	case g.In(t.Config.TgtConn.Type, dbio.TypeDbSnowflake, dbio.TypeDbBigQuery, dbio.TypeDbRedshift):
		txBytes = procStatsEnd.TxBytes - t.ProcStatsStart.TxBytes
	case g.In(t.Config.TgtConn.Type, dbio.TypeFileLocal):
		txBytes = procStatsEnd.WriteBytes - t.ProcStatsStart.WriteBytes
	default:
	}

	switch {
	case t.Type == DbToDb:
	case t.Type == DbToFile:
	case t.Type == FileToDB:
	case t.Type == FileToFile:
	}
	return
}

// IsStalled determines if the task has stalled (no row increment)
func (t *TaskExecution) IsStalled(window float64) bool {
	if strings.Contains(t.Progress, "pre-sql") || strings.Contains(t.Progress, "post-sql") {
		return false
	}
	return time.Since(t.lastIncrement).Seconds() > window
}

// GetBytes return the current total of bytes processed
func (t *TaskExecution) GetBytes() (inBytes, outBytes uint64) {
	df := t.Df()
	if df == nil {
		return
	}

	inBytes, outBytes = df.Bytes()
	return
}

func (t *TaskExecution) AppendOutput(ll *g.LogLine) {
	// push line if not full
	select {
	case t.OutputLines <- ll:
	default:
	}
}

func (t *TaskExecution) GetBytesString() (s string) {
	inBytes, _ := t.GetBytes()
	if inBytes == 0 {
		return ""
	}
	return g.F("%s", humanize.Bytes(inBytes))
	// if inBytes > 0 && inBytes == outBytes {
	// 	return g.F("%s", humanize.Bytes(inBytes))
	// }
	// return g.F("%s -> %s", humanize.Bytes(inBytes), humanize.Bytes(outBytes))
}

// GetCount return the current count of rows processed
func (t *TaskExecution) GetCount() (count uint64) {
	if t.StartTime == nil {
		return
	}

	df := t.Df()
	if df == nil {
		return
	}

	return df.Count()
}

// Df return the dataflow object
func (t *TaskExecution) Df() *iop.Dataflow {
	t.dfMu.RLock()
	defer t.dfMu.RUnlock()
	return t.df
}

// setDf sets the dataflow object. A nil df keeps the current one:
// the callers set the read result before they check its error.
func (t *TaskExecution) setDf(df *iop.Dataflow) {
	if df == nil {
		return
	}
	t.dfMu.Lock()
	t.df = df
	t.dfMu.Unlock()
}

// Data return the dataset object
func (t *TaskExecution) Data() *iop.Dataset {
	return t.data
}

// GetRate return the speed of flow (rows / sec and bytes / sec)
// secWindow is how many seconds back to measure (0 is since beginning)
func (t *TaskExecution) GetRate(secWindow int) (rowRate, byteRate int64) {
	var secElapsed float64
	count := t.GetCount()
	bytes, _ := t.GetBytes()
	st := t.StatusSnapshot()
	if st.StartTime == nil || st.StartTime.IsZero() {
		return
	} else if st.EndTime == nil || st.EndTime.IsZero() {
		start := *st.StartTime
		if secWindow <= 0 {
			secElapsed = time.Since(start).Seconds()
			rowRate = cast.ToInt64(math.Round(cast.ToFloat64(count) / secElapsed))
			byteRate = cast.ToInt64(math.Round(cast.ToFloat64(bytes) / secElapsed))
		} else {
			t.rateMu.Lock()
			defer t.rateMu.Unlock()
			rowRate = cast.ToInt64(math.Round(cast.ToFloat64((count - t.prevRowCount) / cast.ToUint64(secWindow))))
			byteRate = cast.ToInt64(math.Round(cast.ToFloat64((bytes - t.prevByteCount) / cast.ToUint64(secWindow))))
			if t.prevRowCount < count {
				t.lastIncrement = time.Now()
			}
			t.prevRowCount = count
			t.prevByteCount = bytes
		}
	} else {
		start := *st.StartTime
		et := *st.EndTime
		secElapsed = cast.ToFloat64(et.UnixNano()-start.UnixNano()) / 1000000000.0
		rowRate = cast.ToInt64(math.Round(cast.ToFloat64(count) / secElapsed))
		byteRate = cast.ToInt64(math.Round(cast.ToFloat64(bytes) / secElapsed))
	}
	return
}

func (t *TaskExecution) setGetMetadata() (metadata iop.Metadata) {
	if t.Config.Mode == ChangeCaptureMode {
		metadata.SyncedAt.Key = env.ReservedFields.SyncedAt
		metadata.SyncedAt.Value = *t.StartTime // only timestamp
		metadata.SyncedOp.Key = env.ReservedFields.SyncedOp
		metadata.SyncedOp.Value = "S" // default to snapshot operation
		metadata.SyncedSeq.Key = env.ReservedFields.CDCSeq
		metadata.SyncedSeq.Value = int64(0)
	} else if t.Config.MetadataSyncedAt != nil && *t.Config.MetadataSyncedAt {
		metadata.SyncedAt.Key = env.ReservedFields.SyncedAt
		metadata.SyncedAt.Value = *t.StartTime // only timestamp
		metadata.SyncedOp.Key = env.ReservedFields.SyncedOp
		metadata.SyncedOp.Value = "I" // default to insert operation
	} else if t.Config.MetadataLoadedAt != nil && *t.Config.MetadataLoadedAt {
		metadata.SyncedAt.Key = env.ReservedFields.LoadedAt
		if os.Getenv("SLING_LOADED_AT_COLUMN") == "timestamp" {
			metadata.SyncedAt.Value = *t.StartTime
		} else {
			metadata.SyncedAt.Value = t.StartTime.Unix()
		}
	}
	if t.Config.MetadataStreamURL {
		metadata.StreamURL.Key = env.ReservedFields.StreamURL
	}

	if t.Config.MetadataRowID {
		metadata.RowID.Key = env.ReservedFields.RowID
	}

	if t.Config.MetadataExecID {
		metadata.ExecID.Key = env.ReservedFields.ExecID
		metadata.ExecID.Value = t.ExecID
	}

	if t.Config.MetadataRowNum {
		metadata.RowNum.Key = env.ReservedFields.RowNum
	}

	// StarRocks: add _sling_row_id column if there is no primary,
	// duplicate or hash key defined and set as Hash Key
	if t.Config.TgtConn.Type == dbio.TypeDbStarRocks {
		addRowIDCol := true
		if t.Config.Target.Options.TableKeys != nil {
			for tableKey := range t.Config.Target.Options.TableKeys {
				if g.In(tableKey, iop.PrimaryKey, iop.HashKey, iop.DuplicateKey, iop.UniqueKey, iop.AggregateKey) {
					addRowIDCol = false
				}
			}
		}

		if addRowIDCol && t.Config.Source.HasPrimaryKey() {
			// set primary key for StarRocks
			t.Config.Target.Options.TableKeys[iop.PrimaryKey] = t.Config.Source.PrimaryKey()
			addRowIDCol = false
		}

		// source primary key found by schema migration (known after ReadFromDB)
		if pkNames := t.Config.Source.table.Columns.PrimaryKeyNames(); addRowIDCol && len(pkNames) > 0 {
			t.Config.Target.Options.TableKeys[iop.PrimaryKey] = pkNames
			addRowIDCol = false
		}

		if addRowIDCol {
			metadata.RowID.Key = env.ReservedFields.RowID
			t.Config.Target.Options.TableKeys[iop.HashKey] = []string{env.ReservedFields.RowID}
		}
	}

	return metadata
}

func (t *TaskExecution) isUsingPool() bool { return usingPool() }

func usingPool() bool {
	if val := os.Getenv("SLING_POOL"); val != "" {
		return cast.ToBool(val)
	}
	return false
}

func (t *TaskExecution) getTargetObjectValue() string {

	switch t.Type {
	case FileToDB, ApiToDB, DbToDb:
		return t.Config.Target.Object
	case DbToFile, ApiToFile, FileToFile:
		if t.Config.Options.StdOut {
			return "stdout"
		}
		return t.Config.TgtConn.URL()
	}

	return ""
}

func (t *TaskExecution) AddCleanupTaskFirst(f func()) {
	t.Context.Mux.Lock()
	defer t.Context.Mux.Unlock()
	t.cleanupFuncs = append([]func(){f}, t.cleanupFuncs...)
}

func (t *TaskExecution) AddCleanupTaskLast(f func()) {
	t.Context.Mux.Lock()
	defer t.Context.Mux.Unlock()
	t.cleanupFuncs = append(t.cleanupFuncs, f)
}

func (t *TaskExecution) Cleanup() {
	t.Context.Mux.Lock()
	defer t.Context.Mux.Unlock()

	if t.cleanedUp {
		return
	}

	g.Trace("task-execution cleanup")
	for i, f := range t.cleanupFuncs {
		f()
		t.cleanupFuncs[i] = func() {} // in case it gets called again
	}
	if df := t.Df(); df != nil {
		df.CleanUp()
	}
	t.cleanedUp = true
}

// shouldWriteViaDuckDB determines whether we should use duckdb
// at the moment, use duckdb only for parquet or partitioned
// target parquet or csv files
func (t *TaskExecution) shouldWriteViaDuckDB(uri string) bool {
	if !env.UseDuckDbCompute() {
		return false
	}

	if g.In(t.Config.Target.ObjectFileFormat(), dbio.FileTypeParquet, dbio.FileTypeCsv) && len(iop.ExtractPartitionFields(uri)) > 0 {
		return true
	}
	return g.In(t.Config.Target.ObjectFileFormat(), dbio.FileTypeParquet)
}

// isFullRefreshCDC means we should use CDC snapshot mode.
// Needs explicit CDC options and a CDC-capable source.
func (t *TaskExecution) isFullRefreshCDC() bool {
	return t.Config.Mode == FullRefreshMode &&
		t.Config.ReplicationStream != nil &&
		!t.Config.ReplicationStream.CDCOptions.IsZero() &&
		t.Config.SrcConn.Type.SupportsCDC() &&
		os.Getenv("SLING_STATE") != ""
}

// IsStateConfigured returns true iff the SLING_STATE environment variable is set.
func IsStateConfigured() bool {
	return os.Getenv("SLING_STATE") != ""
}

// isIncrementalWithUpdateKey means it has an update_key and is incremental mode
func (t *TaskExecution) isIncrementalWithUpdateKey() bool {
	return t.Config.Source.HasUpdateKey() && t.Config.Mode == IncrementalMode
}

// isFullRefreshWithState means with provided sling state and is full-refresh mode
func (t *TaskExecution) isFullRefreshWithState() bool {
	return os.Getenv("SLING_STATE") != "" && t.Config.Mode == FullRefreshMode
}

// isTruncateWithState means with provided sling state and is truncate mode
func (t *TaskExecution) isTruncateWithState() bool {
	return os.Getenv("SLING_STATE") != "" && t.Config.Mode == TruncateMode
}

// isIncrementalState means with provided sling state and is incremental mode
func (t *TaskExecution) isIncrementalState() bool {
	return os.Getenv("SLING_STATE") != "" && t.Config.Mode == IncrementalMode
}

// isIncrementalStateWithUpdateKey means it has an update_key, with provided sling state and is incremental mode
func (t *TaskExecution) isIncrementalStateWithUpdateKey() bool {
	return os.Getenv("SLING_STATE") != "" && t.isIncrementalWithUpdateKey()
}

// hasStateWithUpdateKey means it has an update_key and with provided sling state
func (t *TaskExecution) hasStateWithUpdateKey() bool {
	return os.Getenv("SLING_STATE") != "" && t.Config.Source.HasUpdateKey()
}

func (t *TaskExecution) hasRange() bool {
	if so := t.Config.Source.Options; so != nil {
		return g.PtrVal(so.Range) != ""
	}
	return false
}

func (t *TaskExecution) getSourceOptionsMap() (options map[string]any) {
	options = g.M()

	if t.Config.SrcConn.Type.IsAPI() && t.Config.Source.Options.Flatten == nil {
		// if api source, set default depth to 1
		t.Config.Source.Options.Flatten = 1
	} else {
		// set flatten to int
		t.Config.Source.Options.Flatten = t.Config.Source.Flatten()
	}

	err := g.Unmarshal(g.Marshal(t.Config.Source.Options), &options)
	if err != nil {
		g.Warn("could not unmarshal source options: %w", err)
	}

	if encoding := t.Config.Source.Options.Encoding; encoding != nil {
		// set as decode for source options
		delete(options, "encoding")
		options["decode"] = encoding.DecodeString()
	}

	if columns, _ := t.Config.ColumnsPrepared(); len(columns) > 0 {
		// set as string so that StreamProcessor parses it
		options["columns"] = g.Marshal(columns)
	}

	if colTransforms := t.Config.TransformsPrepared(); len(colTransforms) > 0 {
		// set as string so that StreamProcessor parses it
		options["transforms"] = g.Marshal(colTransforms)
	}

	if cc := t.Config.Target.Options.ColumnCasing; cc != nil {
		// set as string so that StreamProcessor parses it
		options["column_casing"] = string(*cc)
	}

	if ct := t.Config.Target.Options.ColumnTyping; ct != nil {
		options["column_typing"] = g.Marshal(*ct)
	}

	// set target type for column casing, name length validation
	options["target_type"] = string(t.Config.TgtConn.GetType())

	return
}

func (t *TaskExecution) getTargetOptionsMap() (options map[string]any) {
	options = g.M()

	err := g.Unmarshal(g.Marshal(t.Config.Target.Options), &options)
	if err != nil {
		g.Warn("could not unmarshal target options: %w", err)
	}

	if encoding := t.Config.Target.Options.Encoding; encoding != nil {
		// set as encode for target options
		delete(options, "encoding")
		options["encode"] = encoding.EncodeString()
	}

	if cc := t.Config.Target.Options.ColumnCasing; cc != nil {
		// set as string so that StreamProcessor parses it
		options["column_casing"] = string(*cc)
	}

	if ct := t.Config.Target.Options.ColumnTyping; ct != nil {
		options["column_typing"] = g.Marshal(*ct)
	}

	// set target type for column casing, name length validation
	options["target_type"] = string(t.Config.TgtConn.GetType())

	// set to delete file/folder
	options["delete_file"] = true

	return
}

// apply column casing
func applyColumnCasingToDf(df *iop.Dataflow, connType dbio.Type, casing *iop.ColumnCasing) {

	if casing == nil {
		return
	}

	// convert to target system casing
	for i, col := range df.Columns {
		df.Columns[i].Name = casing.Apply(col.Name, connType)
	}

	// propagate names to streams
	for _, ds := range df.Streams {
		for i, col := range ds.Columns {
			ds.Columns[i].Name = casing.Apply(col.Name, connType)
		}

		if ds.CurrentBatch != nil {
			for i, col := range ds.CurrentBatch.Columns {
				ds.CurrentBatch.Columns[i].Name = casing.Apply(col.Name, connType)
			}
		}
	}
}

const (
	raiseIssueNotice = "Feel free to open an issue @ https://github.com/slingdata-io/sling-cli"
)

func ErrorHelper(err error, connTypes ...dbio.Type) (helpString string) {
	if err != nil {
		errString := strings.ToLower(err.Error())
		E, ok := err.(*g.ErrType)
		if ok && E.Debug() != "" {
			errString = strings.ToLower(E.Full())
		}

		// whether one of the task's connections is a DuckDB-class connection,
		// which accepts the `copy_format` property
		usesDuckDb := false
		for _, connType := range connTypes {
			if g.In(connType, dbio.TypeDbDuckDb, dbio.TypeDbMotherDuck, dbio.TypeDbDuckLake, dbio.TypeDbLanceDB) {
				usesDuckDb = true
			}
		}

		contains := func(text ...string) bool {
			met := true
			for _, t := range text {
				if !strings.Contains(errString, strings.ToLower(t)) {
					met = false
				}
			}
			return met
		}

		switch {
		case contains("trying to read a database file with version number") && contains("created with an newer version of duckdb"):
			helpString = "A DuckDB 2.x made this database file, and this run used DuckDB 1.x. Sling picks the DuckDB version from the file when `duckdb_version` and DUCKDB_VERSION are not set. Remove the pin, or set it to 2.0.1. To make files that DuckDB 1.x can open, set `storage_version: v1.5.0`. See https://docs.slingdata.io/connections/database-connections/duckdb"
		case contains("written with a storage version greater than the latest version supported"):
			helpString = "A newer DuckDB (2.0 or later) wrote this file. For DuckLake, this happens when DuckDB 2.0 writes to a catalog that is a DuckDB file. Set `duckdb_version` (or the DUCKDB_VERSION env var) to 2.0 or later. After a DuckDB 2.x write, DuckDB 1.x cannot open a DuckLake catalog that is a DuckDB file."
		case contains("cannot initialize database with storage version") && contains("lower than what the database itself uses"):
			helpString = "A DuckDB 2.x upgraded this database file (for example a DuckLake catalog that is a DuckDB file). The storage version of an existing file cannot go down. Remove `storage_version` (or the STORAGE_VERSION option of the ATTACH). DuckDB 1.x cannot open the file after a DuckDB 2.x upgrade."
		case contains("ducklake catalog version mismatch") && contains("catalog version is 1.1"):
			helpString = "A DuckDB 2.x made or migrated this DuckLake catalog (version 1.1), and DuckDB 1.x cannot read it. Remove the `duckdb_version` (or DUCKDB_VERSION) pin, or set it to 2.0.1."
		case contains("deprecated lambda arrow"):
			helpString = "DuckDB 2.0 disabled the single-arrow lambda syntax (`x -> x + 1`). Use `lambda x: x + 1` in your SQL."
		case contains("merge into command cannot affect the same target row more than once"):
			helpString = "The source has duplicate primary key values. Sling does not remove duplicate rows. Deduplicate the source, or change the `primary_key`."
		case contains("utf8") || contains("ascii"):
			helpString = "Perhaps the 'encodings' source option could help? See https://docs.slingdata.io/concepts/replication/source-options#supported-encodings. Also try the `replace_non_printable` transform. See https://docs.slingdata.io/concepts/replication/transforms"
		case contains("sql server browser") || contains("no instance matching"):
			helpString = "A named instance needs SQL Server Browser (UDP 1434), or set `port` to the instance TCP port and omit `instance`. See https://docs.slingdata.io/connections/database-connections/sqlserver"
		case contains("failed to verify certificate"):
			helpString = "Perhaps specifying `encrypt=true` and `TrustServerCertificate=true` properties could help? See https://docs.slingdata.io/connections/database-connections/sqlserver"
		case contains("ssl is not enabled on the server"):
			helpString = "Perhaps setting the 'sslmode' option could help? See https://docs.slingdata.io/connections/database-connections/postgres"
		case contains("invalid input syntax for type") || (contains(" value ") && contains("is not recognized")) || contains("invalid character value") || contains(" exceeds ") || contains(`could not convert`) || contains("provided schema does not match") || contains("Number out of representable range") || contains("Numeric value", " is not recognized") || contains("out of range") || contains("value too long") || contains("converting", "to", "is unsupported") || contains("stl_load_errors"):
			helpString = "Perhaps setting a higher 'SLING_SAMPLE_SIZE' environment variable could help? This represents the number of records to process in order to infer column types (especially for file sources). The default is 900. Try 2000 or even higher.\nYou can also manually specify the column types with the `columns` input, (see https://docs.slingdata.io/concepts/replication/columns) \nFurthermore, you can try the `target_options.adjust_column_type` setting to allow Sling to automatically alter the column type on the target side."
		case contains("bcp import"):
			helpString = "If facing issues with Microsoft's BCP, try disabling Bulk Loading with `use_bulk=false`. See https://docs.slingdata.io/concepts/replication/target-options"
		case (contains("driver: bad connection") || contains("Timeout exceeded while reading from socket")) && contains("could not commit transaction"):
			helpString = "Try using the `batch_limit` target option. See https://docs.slingdata.io/concepts/replication/target-options"
		case contains("canceling statement due to statement timeout"):
			helpString = "You could try specifying a `statement_timeout` for your Postgres connection. See https://docs.slingdata.io/connections/database-connections/postgres"
		case contains("[AppendRow]: converting"):
			helpString = "Perhaps using the `adjust_column_type: true` target option could help? See https://docs.slingdata.io/concepts/replication/target-options"
		case contains("mkdir", "permission denied"):
			helpString = "Perhaps setting the SLING_TEMP_DIR environment variable to a writable folder will help."
		case contains("canceling statement due to conflict with recovery"):
			helpString = "Perhaps adjusting the `max_standby_archive_delay` and `max_standby_streaming_delay` settings in the source PG Database could help. See https://stackoverflow.com/questions/14592436/postgresql-error-canceling-statement-due-to-conflict-with-recovery"
		case contains("wrong number of fields"):
			helpString = "Perhaps setting the delimiter (source_options.delimiter) would help? See https://docs.slingdata.io/concepts/replication/source-options"
		case contains("not implemented makeGoLangScanType"):
			helpString = "This is related to the Microsoft go-mssqldb driver, which willingly calls a panic for certain column types (such as geometry columns). See https://github.com/microsoft/go-mssqldb/issues/79 and https://github.com/microsoft/go-mssqldb/pull/32. The workaround is to use Custom SQL, and convert the problematic column type into a varchar."
		case contains("cannot create parquet value") && contains("from go value of type"):
		case contains("Not implemented Error: Only DuckLake versions"):
			helpString = "You likely used a newer DuckDB/Ducklake version and reverted to a older version. A DuckDB 2.0 client can migrate the DuckLake catalog to version 1.1, and older clients cannot read it after that. Set `duckdb_version` (or DUCKDB_VERSION) to 2.0 or later."
		case contains("could not load driver template"):
			helpString = "See https://docs.slingdata.io/ for creating a custom connection template."
		case contains("CSV") && contains("encountered too many errors"):
			helpString = "Perhaps trying to load with `target_options.format=parquet` could help? This will use Parquet files instead of CSV files."
		case contains("Maximum line size of", "bytes exceeded"):
			helpString = "A row exceeded the max_line_size limit of Sling's internal DuckDB CSV bridge. Sling raises this limit to 256MB when the source schema has string, text, json or binary columns. For larger values, set the `max_line_size` property in your connection to a higher byte value."
		case contains("Invalid Input Error: CSV Error on Line:") && usesDuckDb:
			helpString = "Sling used CSV serialization to pipe data into DuckDB. Set the `copy_format: arrow` property in your DuckDB / MotherDuck / DuckLake connection to avoid serialization errors. Arrow needs the DuckDB `arrow` community extension. See https://docs.slingdata.io/connections/database-connections for more details."
		case contains("it does not have a replica identity and publishes updates"):
			helpString = `Since PG replication is turned on, you'll need to create a replica identity on the respective table for executing UPDATE/DELETE operations. You can use target_options.table_ddl to specify an extra statement to define the replication identity upon creation, such as:
			
				target_options:
					table_ddl: |
						create table {object.full_name} ({col_types});
						alter table {object.full_name} replica identity full
			`
		case contains("s3.amazonaws.com") && contains("HTTP Error: Unable to connect to URL"):
			helpString = `If you are using Ducklake with S3, make sure to specify the region with "s3_region"`
		case contains("Error 1205 (HY000): Lock wait timeout exceeded"):
			helpString = "This error occurs when the statement is waiting too long to acquire a lock on the table, likely because another transaction is holding a lock. Try setting `innodb_lock_wait_timeout` property in your connection. See https://docs.slingdata.io/connections/database-connections/mysql"
		case contains("Cannot parse missing string: location"):
			helpString = "This a known DuckDB bug. See https://github.com/duckdb/duckdb-iceberg/issues/549. Perhaps try a later DuckDB version by setting env var DUCKDB_VERSION"
		}
	}
	return
}

// infinityDateErrors are the error texts (lower case) that a date column with
// infinity values can cause on a target.
var infinityDateErrors = []string{
	"infinity",
	"parsing time",
	"out of allowed date",
	"incorrect date value",
	"incorrect datetime value",
	"cast specification",
	"is not recognized",
	"date value out of range",
	"out of range for type date",
	"invalid date",
}

// arrowInfinitySentinels are the numbers that Arrow date and timestamp
// columns use for infinity. The lane does not count them, so an error text
// that holds one gives a general hint.
var arrowInfinitySentinels = []string{
	"2147483647", "-2147483647", "-2147483648", "-2147472692", "-2147472691",
	"9223372036854775807", "-9223372036854775807", "-9223372036854775808",
	"-9222425352054775809",
}

// infinityHint returns advice for infinity date values, or "" for none.
// An empty errText means that the run succeeded.
func infinityHint(counts map[string]int64, tgtType dbio.Type, errText string) string {
	// SQLite and D1 keep the text
	if !tgtType.IsDb() || g.In(tgtType, dbio.TypeDbSQLite, dbio.TypeDbD1) {
		return ""
	}

	errText = strings.ToLower(errText)
	if errText != "" && !slices.ContainsFunc(infinityDateErrors, func(s string) bool { return strings.Contains(errText, s) }) {
		return ""
	}

	cause := "The target may keep wrong dates:"
	if errText != "" {
		cause = "This may be the cause of the error:"
	}
	const docs = "See https://docs.slingdata.io/concepts/replication/transforms"

	if len(counts) == 0 {
		if errText == "" || !slices.ContainsFunc(arrowInfinitySentinels, func(s string) bool { return strings.Contains(errText, s) }) {
			return ""
		}
		return g.F("The source may have infinity date values. Sling cannot load them into %s. "+
			"This may be the cause of the error. "+
			"In the source query, change these dates to NULL or to a date that the target accepts.", tgtType)
	}

	var sb strings.Builder
	sb.WriteString(g.F("The source has infinity date values. Sling cannot load them into %s. %s\n", tgtType, cause))
	names := slices.Sorted(maps.Keys(counts))
	for _, name := range names {
		unit := "values"
		if counts[name] == 1 {
			unit = "value"
		}
		sb.WriteString(g.F("  column %q: %d %s\n", name, counts[name], unit))
	}

	key := func(name string) string {
		if strings.ContainsFunc(name, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' }) {
			return strconv.Quote(name)
		}
		return name
	}

	sb.WriteString("To load NULL in their place, add a transform:\n  transforms:\n")
	for _, name := range names {
		sb.WriteString(g.F("    - %s: 'nullif(value, \"infinity\", \"-infinity\")'\n", key(name)))
	}
	sb.WriteString("To load a fixed date, use a date that the target accepts, for example:\n")
	for _, name := range names {
		sb.WriteString(g.F("    - %s: 'if(equals(value, \"infinity\"), \"2099-12-31\", nullif(value, \"-infinity\"))'\n", key(name)))
	}
	sb.WriteString(docs)
	return sb.String()
}

// infinityHint returns the infinity advice for this task. It uses the task
// error as the error text, or none when the task has no error.
func (t *TaskExecution) infinityHint() string {
	errText := ""
	if t.Err != nil {
		errText = t.Err.Error()
	}
	return infinityHint(t.Df().InfinityCounts(), t.Config.TgtConn.Type, errText)
}
