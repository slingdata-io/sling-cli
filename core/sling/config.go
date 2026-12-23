package sling

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/connection"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/filesys"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"

	"github.com/flarco/g"
	jsoniter "github.com/json-iterator/go"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"gopkg.in/yaml.v2"
)

var (
	json = jsoniter.ConfigCompatibleWithStandardLibrary
)

// Mode is a load mode
type Mode string

const (
	// TruncateMode is to truncate
	TruncateMode Mode = "truncate"
	// FullRefreshMode is to drop
	FullRefreshMode Mode = "full-refresh"
	// IncrementalMode is to incremental
	IncrementalMode Mode = "incremental"
	// SnapshotMode is to snapshot
	SnapshotMode Mode = "snapshot"
	// BackfillMode is to backfill
	BackfillMode Mode = "backfill"
	// DefinitionOnlyMode is to create table/file definition without data
	DefinitionOnlyMode Mode = "definition-only"
	// ChangeCaptureMode is for change data capture (cdc)
	ChangeCaptureMode Mode = "change-capture"
)

var AllMode = []struct {
	Value  Mode
	TSName string
}{
	{FullRefreshMode, "FullRefreshMode"},
	{IncrementalMode, "IncrementalMode"},
	{TruncateMode, "TruncateMode"},
	{SnapshotMode, "SnapshotMode"},
	{BackfillMode, "BackfillMode"},
	{DefinitionOnlyMode, "DefinitionOnlyMode"},
	{ChangeCaptureMode, "CDCMode"},
}

// NewConfig return a config object from a YAML / JSON string
func NewConfig(cfgStr string) (cfg *Config, err error) {
	// set default, unmarshalling will overwrite
	cfg = &Config{}

	err = cfg.Unmarshal(cfgStr)
	if err != nil {
		err = g.Error(err, "Unable to parse config payload")
		return
	}

	err = cfg.Prepare()
	if err != nil {
		err = g.Error(err, "Unable to prepare config")
		return
	}
	return
}

// SetDefault sets default options
func (cfg *Config) SetDefault() {

	// set source options
	var sourceOptions SourceOptions
	switch cfg.SrcConn.Type.Kind() {
	case dbio.KindFile:
		sourceOptions = SourceFileOptionsDefault
	case dbio.KindDatabase:
		sourceOptions = SourceDBOptionsDefault
	default:
		sourceOptions = SourceDBOptionsDefault
	}

	if cfg.Source.Options == nil {
		cfg.Source.Options = &SourceOptions{}
	}
	cfg.Source.Options.SetDefaults(sourceOptions)

	// https://github.com/slingdata-io/sling-cli/issues/348
	if g.IsNil(cfg.Target.Columns) && !g.IsNil(cfg.Source.Options.Columns) {
		cfg.Target.Columns = cfg.Source.Options.Columns // accepts legacy config
		cfg.Source.Options.Columns = nil
	}
	if g.IsNil(cfg.Transforms) && !g.IsNil(cfg.Source.Options.Transforms) {
		cfg.Transforms = cfg.Source.Options.Transforms // accepts legacy config
		cfg.Source.Options.Transforms = nil
	}

	// set target options
	var targetOptions TargetOptions
	switch cfg.TgtConn.Type.Kind() {
	case dbio.KindFile:
		targetOptions = TargetFileOptionsDefault
	case dbio.KindDatabase:
		targetOptions = TargetDBOptionsDefault
	default:
		targetOptions = TargetDBOptionsDefault
	}

	if cfg.Target.Options == nil {
		cfg.Target.Options = &TargetOptions{}
	}
	cfg.Target.Options.SetDefaults(targetOptions)

	if cfg.Target.Options.AdjustColumnType == nil && (cfg.SrcConn.Type.Kind() == dbio.KindFile || cfg.Options.StdIn) {
		// if source stream is file, we have no schema reference
		cfg.Target.Options.AdjustColumnType = g.Bool(false)
	}

	// set max_decimals
	switch cfg.TgtConn.Type {
	case dbio.TypeDbBigQuery, dbio.TypeDbBigTable:
		if ct := cfg.Target.Options.ColumnTyping; ct != nil {
			if dec := ct.MaxDecimals(); dec > 0 {
				cfg.Source.Options.MaxDecimals = g.Int(dec)
			}
		}
	case dbio.TypeDbClickhouse, dbio.TypeDbProton:
		// the ClickHouse drivers keep all decimals, the cap is for Proton
		if cfg.TgtConn.Type == dbio.TypeDbProton {
			cfg.Source.Options.MaxDecimals = g.Int(11)
			cfg.Target.Options.MaxDecimals = g.Int(11)
		}
		if cfg.Target.Options.BatchLimit == nil {
			// set default batch_limit to limit memory usage. Bug in clickhouse driver?
			// see https://github.com/ClickHouse/clickhouse-go/issues/1293
			cfg.Target.Options.BatchLimit = g.Int64(100000)
		}
		if cfg.Target.Options.BatchMaxDuration == nil {
			// Cap TX wall-clock so slow pipes don't hold one commit open for hours
			// (proxy/server idle → driver: bad connection at final Commit).
			cfg.Target.Options.BatchMaxDuration = g.String("5m")
		}
	}

	// set default metadata
	switch {
	case g.In(cfg.TgtConn.Type, dbio.TypeDbBigQuery):
		cfg.Target.Options.DatetimeFormat = "2006-01-02 15:04:05.000000-07"
	}

	// set vars
	for k, v := range cfg.Env {
		os.Setenv(k, v)
	}
	iop.SetSampleSize()

	// default mode
	if cfg.Mode == "" {
		cfg.Mode = FullRefreshMode
	}

	if val := os.Getenv("SLING_SYNCED_AT_COLUMN"); val != "" {
		if cast.ToBool(val) {
			cfg.MetadataSyncedAt = g.Bool(true)
			env.ReservedFields.DeletedAt = env.ReservedFields.SyncedAt // deleted_at becomes synched_at
		} else {
			cfg.MetadataSyncedAt = g.Bool(false)
		}
	} else if val := os.Getenv("SLING_LOADED_AT_COLUMN"); val != "" {
		if cast.ToBool(val) || val == "unix" || val == "timestamp" {
			cfg.MetadataLoadedAt = g.Bool(true)
		} else {
			cfg.MetadataLoadedAt = g.Bool(false)
		}
	}
	if val := os.Getenv("SLING_STREAM_URL_COLUMN"); val != "" {
		cfg.MetadataStreamURL = cast.ToBool(val)
	}
	if val := os.Getenv("SLING_ROW_ID_COLUMN"); val != "" {
		cfg.MetadataRowID = cast.ToBool(val)
	}
	if val := os.Getenv("SLING_EXEC_ID_COLUMN"); val != "" {
		cfg.MetadataExecID = cast.ToBool(val)
	}
	if val := os.Getenv("SLING_ROW_NUM_COLUMN"); val != "" {
		cfg.MetadataRowNum = cast.ToBool(val)
	}
	if val := os.Getenv("SAMPLE_SIZE"); val != "" {
		iop.SampleSize = cast.ToInt(val)
	}
}

// UnmarshalTaskEnv parses the SLING_TASK_CONFIG value: config text, a file path, or a file:// path.
// The file content is parsed as config text, so env vars expand the same way as inline.
func (cfg *Config) UnmarshalTaskEnv(val string) (err error) {
	path := strings.TrimPrefix(val, "file://")
	if strings.HasPrefix(val, "file://") || g.PathExists(path) {
		bytes, err := os.ReadFile(path)
		if err != nil {
			return g.Error(err, "could not read task config: "+path)
		}
		val = string(bytes)
	}
	return cfg.Unmarshal(val)
}

// Unmarshal parse a configuration file path or config text
func (cfg *Config) Unmarshal(cfgStr string) (err error) {
	// Add panic recovery
	defer func() {
		if r := recover(); r != nil {
			err = g.Error(r, "Panic occurred while unmarshalling config")
		}
	}()

	// expand variables
	cfgStr = env.ExpandEnvVars(cfgStr)

	cfgBytes := []byte(cfgStr)
	_, errStat := os.Stat(cfgStr)
	if errStat == nil {
		cfgFile, err := os.Open(cfgStr)
		if err != nil {
			return g.Error(err, "Unable to open cfgStr: "+cfgStr)
		}

		cfgBytes, err = io.ReadAll(cfgFile)
		if err != nil {
			return g.Error(err, "could not read from cfgFile")
		}
	}

	err = yaml.Unmarshal(cfgBytes, cfg)
	if err != nil {
		if errStat != nil && !strings.Contains(cfgStr, "\n") && !strings.Contains(cfgStr, ": ") {
			return g.Error(errStat, "Error parsing config. Invalid path or raw config provided")
		} else if strings.Contains(string(cfgBytes), "streams:") || strings.Contains(string(cfgBytes), `"streams"`) {
			return g.Error("Error parsing config. Is your config file a replication? If so, please use the -r flag instead of -c")
		}
		return g.Error(err, "Error parsing config")
	}

	if cfg.Env == nil {
		cfg.Env = map[string]string{}
	}

	if cfg.Source.Data == nil {
		cfg.Source.Data = g.M()
	}

	if cfg.SrcConn.Data == nil {
		cfg.SrcConn.Data = g.M()
	}

	if cfg.Target.Data == nil {
		cfg.Target.Data = g.M()
	}

	if cfg.TgtConn.Data == nil {
		cfg.TgtConn.Data = g.M()
	}

	// add config path
	if g.PathExists(cfgStr) && !cfg.ReplicationMode() {
		cfg.Env["SLING_CONFIG_PATH"] = cfgStr
	}

	return nil
}

// runtimeState returns the state of the parent replication, or nil.
func (cfg *Config) runtimeState() *ReplicationState {
	if rs := cfg.ReplicationStream; rs != nil && rs.replication != nil {
		return rs.replication.state
	}
	return nil
}

// SetEnv sets an env value under the replication state lock,
// because RuntimeState reads the Env of each task from other goroutines.
func (cfg *Config) SetEnv(key, value string) {
	if rs := cfg.runtimeState(); rs != nil {
		rs.lock()
		defer rs.unlock()
	}
	if cfg.Env == nil {
		cfg.Env = map[string]string{}
	}
	cfg.Env[key] = value
}

func (cfg *Config) sourceIsFile() bool {
	return cfg.Options.StdIn || cfg.SrcConn.Info().Type.IsFile()
}

// isDbSQL reports a target-only task that runs post_sql (JobType DbSQL).
func (cfg *Config) isDbSQL() bool {
	return cfg.TgtConn.Info().Type.IsDb() &&
		!cfg.SrcConn.Info().Type.IsDb() &&
		!cfg.sourceIsFile() &&
		!cfg.SrcConn.Info().Type.IsAPI() &&
		cfg.Target.Options != nil && cfg.Target.Options.PostSQL != nil
}

// injectLegacySQLHooks renders target pre_sql / post_sql and moves them into
// the stream hooks: pre_sql last in `pre`, post_sql last in `post` (after the commit).
func (cfg *Config) injectLegacySQLHooks(fMap map[string]any) error {
	if !cfg.TgtConn.Type.IsDb() || cfg.Target.Options == nil {
		return nil
	}

	render := func(sqlPtr *string, stage string) (string, error) {
		if sqlPtr == nil || strings.TrimSpace(*sqlPtr) == "" {
			return "", nil
		}
		sql, err := GetSQLText(*sqlPtr)
		if err != nil {
			return "", g.Error(err, "could not get %s-sql body", stage)
		}
		rendered, err := cfg.evaluator.RenderString(sql, fMap)
		if err != nil {
			return "", g.Error(err, "could not render %s-SQL query", stage)
		}
		return rendered, nil
	}

	// DbSQL runs post_sql as the task itself (see DetermineType)
	if cfg.isDbSQL() {
		postSQL, err := render(cfg.Target.Options.PostSQL, "post")
		if err != nil {
			return err
		}
		cfg.Target.Options.PostSQL = g.String(postSQL)
		return nil
	}

	preSQL, err := render(cfg.Target.Options.PreSQL, "pre")
	if err != nil {
		return err
	}
	postSQL, err := render(cfg.Target.Options.PostSQL, "post")
	if err != nil {
		return err
	}
	cfg.Target.Options.PreSQL = nil
	cfg.Target.Options.PostSQL = nil

	preSQL, postSQL = strings.TrimSpace(preSQL), strings.TrimSpace(postSQL)
	if preSQL == "" && postSQL == "" {
		return nil
	}

	// copy, so that shared stream configs and default hook slices do not change
	rs := ReplicationStreamConfig{}
	if cfg.ReplicationStream != nil {
		rs = *cfg.ReplicationStream
	}

	if preSQL != "" {
		hook, err := newLegacySQLHook(cfg.Target.Conn, preSQL, "pre_sql")
		if err != nil {
			return err
		}
		pre := make([]any, 0, len(rs.Hooks.Pre)+1)
		rs.Hooks.Pre = append(append(pre, rs.Hooks.Pre...), hook)
	}
	if postSQL != "" {
		hook, err := newLegacySQLHook(cfg.Target.Conn, postSQL, "post_sql")
		if err != nil {
			return err
		}
		post := make([]any, 0, len(rs.Hooks.Post)+1)
		rs.Hooks.Post = append(append(post, rs.Hooks.Post...), hook)
	}

	cfg.ReplicationStream = &rs
	return nil
}

func (cfg *Config) IsFileStreamWithStateAndParts() bool {
	uri := cfg.StreamName
	return os.Getenv("SLING_STATE") != "" &&
		cfg.SrcConn.Info().Type.IsFile() &&
		(len(iop.ExtractPartitionFields(uri)) > 0 ||
			len(iop.ExtractISO8601DateFields(uri)) > 0)
}

// IsFullRefreshWithRange returns true is the stream has range
func (cfg *Config) IsFullRefreshWithRange() bool {
	return cfg.Mode == FullRefreshMode && cfg.Source.Options.Range != nil
}

// IsTruncateWithRange returns true is the stream has range
func (cfg *Config) IsTruncateWithRange() bool {
	return cfg.Mode == TruncateMode && cfg.Source.Options.Range != nil
}

// IsIncrementalWithRange returns true is the stream has range
func (cfg *Config) IsIncrementalWithRange() bool {
	return cfg.Mode == IncrementalMode && cfg.Source.Options.Range != nil
}

func (cfg *Config) WithChunking() bool {
	return cfg.Source.Options.ChunkCount != nil ||
		cfg.Source.Options.ChunkExpr != nil ||
		cfg.Source.Options.ChunkSize != nil
}

// IsFullRefreshWithChunking returns true is the stream is chunking
func (cfg *Config) IsFullRefreshWithChunking() bool {
	return cfg.Mode == FullRefreshMode && cfg.WithChunking()
}

// IsTruncateWithChunking returns true is the stream is chunking
func (cfg *Config) IsTruncateWithChunking() bool {
	return cfg.Mode == TruncateMode && cfg.WithChunking()
}

// IsIncrementalWithChunking returns true is the stream is chunking
func (cfg *Config) IsIncrementalWithChunking() bool {
	return cfg.Mode == IncrementalMode && cfg.WithChunking()
}

// ClearTableForChunkLoadWithRange clears the table for chunk load with in mode
// full-refresh or truncate
func (cfg *Config) ClearTableForChunkLoadWithRange() (err error) {

	if cfg.IsFullRefreshWithChunking() || cfg.IsTruncateWithChunking() {
		dbConn, err := cfg.TgtConn.AsDatabase()
		if err != nil {
			return g.Error(err, "could not connect to target conn for preparing final table for chunk loading")
		}
		defer dbConn.Close()

		switch cfg.Mode {
		case FullRefreshMode:
			if err = dbConn.DropTable(cfg.Target.Object); err != nil {
				return g.Error(err, "could not drop final table in target conn for chunk loading")
			}
		case TruncateMode:
			if err := database.TruncateTable(dbConn, cfg.Target.Object); err != nil {
				return g.Error(err, "could not truncate final table in target conn for chunk loading")
			}
		}
	}

	return
}

var lakeMaintenanceWarnOnce sync.Once

// duckLakeCDCInliningRows is the DuckLake inlining row limit for compacted change-capture targets
const duckLakeCDCInliningRows = 10000

// duckLakeInliningDefault returns the data inlining limit to attach a DuckLake
// target with. It applies to change-capture streams with maintenance 'compact'
// (the flush runs there) when the connection sets no 'data_inlining_limit'.
func (cfg *Config) duckLakeInliningDefault() (limit int, ok bool) {
	if cfg.TgtConn.Type != dbio.TypeDbDuckLake || cfg.Target.Options == nil {
		return 0, false
	}

	compact := cfg.Target.Options.Maintenance
	if compact == nil || compact.Compact == nil || !*compact.Compact {
		return 0, false
	}

	strategy := g.PtrVal(cfg.Target.Options.MergeStrategy)
	isCDC := cfg.Mode == ChangeCaptureMode || g.In(strategy, database.MergeStrategyChangeCapture, database.MergeStrategyChangeCaptureSoft)
	if !isCDC {
		return 0, false
	}

	if _, set := cfg.TgtConn.Data["data_inlining_limit"]; set {
		return 0, false
	}

	return duckLakeCDCInliningRows, true
}

func (cfg *Config) DetermineType() (Type JobType, err error) {

	srcFileProvided := cfg.sourceIsFile()
	tgtFileProvided := cfg.Options.StdOut || cfg.TgtConn.Info().Type.IsFile()
	srcDbProvided := cfg.SrcConn.Info().Type.IsDb()
	tgtDbProvided := cfg.TgtConn.Info().Type.IsDb()
	srcApiProvided := cfg.SrcConn.Info().Type.IsAPI()
	srcStreamProvided := cfg.Source.Stream != ""

	summary := g.F("srcFileProvided: %t, tgtFileProvided: %t, srcDbProvided: %t, tgtDbProvided: %t, srcApiProvided: %t, srcStreamProvided: %t", srcFileProvided, tgtFileProvided, srcDbProvided, tgtDbProvided, srcApiProvided, srcStreamProvided)
	g.Trace(summary)

	if cfg.Mode == "" {
		if len(cfg.Source.PrimaryKey()) > 0 || cfg.Source.UpdateKey != "" {
			cfg.Mode = IncrementalMode
		} else {
			cfg.Mode = FullRefreshMode
		}
	}

	validMode := g.In(cfg.Mode, FullRefreshMode, IncrementalMode, BackfillMode, SnapshotMode, TruncateMode, DefinitionOnlyMode, ChangeCaptureMode)
	if !validMode {
		err = g.Error("must specify valid mode: full-refresh, incremental, backfill, snapshot, truncate, definition-only, or change-capture")
		return
	}

	if cfg.Target.Options != nil {
		maintenance := cfg.Target.Options.Maintenance
		if err = maintenance.Validate(); err != nil {
			err = g.Error(err, "invalid target option 'maintenance'")
			return
		}

		if tgtType := cfg.TgtConn.Info().Type; maintenance.Enabled() && !g.In(tgtType, dbio.TypeDbDuckLake, dbio.TypeDbIceberg) {
			// a continuous run makes a new task each cycle: warn one time
			lakeMaintenanceWarnOnce.Do(func() {
				g.Warn("target option 'maintenance' has no effect on %s", tgtType)
			})
		}
	}

	switch cfg.Mode {
	case IncrementalMode:
		if srcDbProvided && cfg.TgtConn.Info().Type.IsFile() && os.Getenv("SLING_STATE") != "" {
			if err = cfg.validateIncrementalFileTarget(); err != nil {
				return
			}
		}

		if cfg.SrcConn.Info().Type == dbio.TypeDbBigTable {
			// use default keys if none are provided
			if len(cfg.Source.PrimaryKey()) == 0 {
				cfg.Source.PrimaryKeyI = []string{"_bigtable_key"}
			}

			if cfg.Source.UpdateKey == "" {
				cfg.Source.UpdateKey = "_bigtable_timestamp"
			}
		} else if cfg.IsFileStreamWithStateAndParts() {
			// OK, no need for update key
		} else if srcApiProvided {
			// OK, no need for update key/pk, API uses SLING_STATE for tracking
		} else if srcFileProvided && cfg.Source.UpdateKey == env.ReservedFields.LoadedAt {
			// need to loaded_at column for file incremental
			cfg.MetadataLoadedAt = g.Bool(true)
		} else if srcFileProvided && cfg.Source.UpdateKey == env.ReservedFields.SyncedAt {
			cfg.MetadataSyncedAt = g.Bool(true)
		} else if cfg.Source.UpdateKey == "" && len(cfg.Source.PrimaryKey()) == 0 {
			err = g.Error("must specify value for 'update_key' and/or 'primary_key' for incremental mode. See docs for more details: https://docs.slingdata.io/sling-cli/run/configuration")
			if args := os.Getenv("SLING_CLI_ARGS"); strings.Contains(args, "-src-conn") || strings.Contains(args, "-tgt-conn") {
				err = g.Error("must specify value for '--update-key' and/or '--primary-key' for incremental mode. See docs for more details: https://docs.slingdata.io/sling-cli/run/configuration")
			}
			return
		}
	case BackfillMode:
		if cfg.Source.UpdateKey == "" || len(cfg.Source.PrimaryKey()) == 0 {
			err = g.Error("must specify value for 'update_key' and 'primary_key' for backfill mode. See docs for more details: https://docs.slingdata.io/sling-cli/run/configuration")
			if args := os.Getenv("SLING_CLI_ARGS"); strings.Contains(args, "-src-conn") || strings.Contains(args, "-tgt-conn") {
				err = g.Error("must specify value for '--update-key' and '--primary-key' for backfill mode. See docs for more details: https://docs.slingdata.io/sling-cli/run/configuration")
			}
			return
		}
		if cfg.Source.Options == nil || cfg.Source.Options.Range == nil {
			err = g.Error("must specify range (source.options.range or --range) for backfill mode. See docs for more details: https://docs.slingdata.io/sling-cli/run/configuration")
			return
		} else if rangeArr := strings.Split(*cfg.Source.Options.Range, ","); len(rangeArr) != 2 {
			err = g.Error("must specify valid range value for backfill mode separated by one comma, for example `2021-01-01,2021-02-01`. See docs for more details: https://docs.slingdata.io/sling-cli/run/configuration")
			return
		}
	case SnapshotMode:
		cfg.MetadataLoadedAt = g.Bool(true) // needed for snapshot mode
	case DefinitionOnlyMode:
		// For file targets, only parquet and arrow formats are supported
		if tgtFileProvided {
			format := cfg.Target.ObjectFileFormat()
			if !g.In(format, dbio.FileTypeParquet, dbio.FileTypeArrow) {
				err = g.Error("definition-only mode for file targets only supports parquet or arrow formats, got: %s", format)
				return
			}
		}
	case ChangeCaptureMode:
		if !srcDbProvided {
			err = g.Error("change-capture mode requires a database source connection")
			return
		}
		if !tgtDbProvided {
			err = g.Error("change-capture mode requires a database target connection")
			return
		}
	}

	if srcDbProvided && tgtDbProvided {
		Type = DbToDb
	} else if srcFileProvided && tgtDbProvided {
		Type = FileToDB
		if cfg.MetadataLoadedAt == nil {
			cfg.MetadataLoadedAt = g.Bool(true) // default when source is file
		}
	} else if srcDbProvided && srcStreamProvided && !tgtDbProvided && tgtFileProvided {
		Type = DbToFile
	} else if cfg.isDbSQL() {
		cfg.Target.Object = *cfg.Target.Options.PostSQL
		Type = DbSQL
	} else if srcApiProvided && srcStreamProvided && tgtFileProvided {
		Type = ApiToFile
	} else if srcApiProvided && srcStreamProvided && tgtDbProvided {
		Type = ApiToDB
	} else if srcFileProvided && !srcDbProvided && !tgtDbProvided && tgtFileProvided {
		Type = FileToFile
	}

	if Type == "" {
		// g.PP(t)
		sourceErrMsg := ""
		targetErrMsg := ""

		if !cfg.Options.StdIn {
			if cfg.SrcConn.Name == "" {
				targetErrMsg = g.F("source connection is missing, need to provide")
			} else if cfg.SrcConn.Name != "" && cfg.SrcConn.Info().Type.IsUnknown() {
				sourceErrMsg = g.F("source connection '%s' not valid / found in environment", cfg.SrcConn.Name)
			}
		}

		if !cfg.Options.StdOut {
			if cfg.TgtConn.Name == "" {
				targetErrMsg = g.F("target connection is missing, need to provide")
			} else if cfg.TgtConn.Name != "" && cfg.TgtConn.Info().Type.IsUnknown() {
				targetErrMsg = g.F("target connection '%s' not valid / found in environment", cfg.TgtConn.Name)
			}
		}

		output := []string{}
		if sourceErrMsg != "" {
			output = append(output, g.F("error -> %s", sourceErrMsg))
		}
		if targetErrMsg != "" {
			output = append(output, g.F("error -> %s", targetErrMsg))
		}

		err = g.Error("invalid Task Configuration. Must specify valid source conn / file or target connection / output.\n  %s", strings.Join(output, "\n  "))
	}
	return Type, err
}

func (cfg *Config) HasWildcard() bool {
	if strings.HasSuffix(cfg.Source.Stream, ".*") {
		return true
	}

	if strings.Contains(cfg.Source.Stream, `/*.`) || strings.Contains(cfg.Source.Stream, `\*.`) {
		return true
	}

	return false
}

// RequiresPro returns true if the config uses a pro feature which
// the replication path applies. An ad-hoc task ignores these.
func (cfg *Config) RequiresPro() bool {
	return cfg.WithChunking() || cfg.WithRetries() || cfg.WithThreads()
}

func (cfg *Config) WithRetries() bool {
	return cast.ToInt(cfg.Env["SLING_RETRIES"]) > 0 || cast.ToInt(os.Getenv("SLING_RETRIES")) > 0
}

func (cfg *Config) WithThreads() bool {
	return cast.ToInt(cfg.Env["SLING_THREADS"]) > 1 || cast.ToInt(os.Getenv("SLING_THREADS")) > 1
}

func (cfg *Config) AsReplication() (rc ReplicationConfig) {
	rc = ReplicationConfig{
		Source: cfg.Source.Conn,
		Target: cfg.Target.Conn,
		Defaults: ReplicationStreamConfig{
			SourceOptions: cfg.Source.Options,
			TargetOptions: cfg.Target.Options,
			Select:        cfg.Source.Select,
			Where:         cfg.Source.Where,
			Object:        cfg.Target.Object,
			Mode:          cfg.Mode,
			PrimaryKeyI:   cfg.Source.PrimaryKeyI,
			UpdateKey:     cfg.Source.UpdateKey,
			CDCOptions:    cfg.ReplicationStream.CDCOptions,
		},
		Streams: map[string]*ReplicationStreamConfig{
			cfg.Source.Stream: {},
		},
	}
	cfg.StreamName = cfg.Source.Stream

	return rc
}

// validateFileTargetLimits refuses file size limits for partitioned file targets.
// The partitioned writer (DuckDB) cannot split files by size or rows.
func (cfg *Config) validateFileTargetLimits() error {
	if !cfg.TgtConn.Type.IsFile() || cfg.Target.Options == nil || !env.UseDuckDbCompute() {
		return nil
	}

	uri := cfg.TgtConn.URL()
	if uri == "" {
		uri = cfg.Target.Object
	}

	// same condition as the partitioned writer in TaskExecution.WriteToFile
	format := cfg.Target.ObjectFileFormat()
	if !g.In(format, dbio.FileTypeParquet, dbio.FileTypeCsv) || len(iop.ExtractPartitionFields(uri)) == 0 {
		return nil
	}

	opts := cfg.Target.Options
	if g.PtrVal(opts.FileMaxRows) > 0 || g.PtrVal(opts.FileMaxBytes) > 0 {
		return g.Error("file_max_rows and file_max_bytes are not supported with partitioned file targets. Remove the limit or the partition fields.")
	}
	return nil
}

// validateIncrementalFileTarget checks the rules of incremental runs to a file target
// with state. The target needs partition fields and the source needs an update_key.
func (cfg *Config) validateIncrementalFileTarget() error {
	if len(iop.ExtractPartitionFields(cfg.TgtConn.URL())) == 0 {
		return g.Error("writing to files incrementally needs partition fields, Please see https://docs.slingdata.io/examples/database-to-file")
	}
	if !cfg.Source.HasUpdateKey() {
		return g.Error("writing to files incrementally needs an update_key")
	}
	return nil
}

// Prepare prepares the config
func (cfg *Config) Prepare() (err error) {
	if cfg.Prepared {
		return
	}

	// get local connections
	connsMap := lo.KeyBy(connection.GetLocalConns(), func(c connection.ConnEntry) string {
		return strings.ToLower(c.Connection.Name)
	})

	// Check Inputs
	if !cfg.Options.StdIn && cfg.Source.Conn == "" && cfg.Target.Conn == "" {
		return g.Error("invalid source connection (blank or not found)")
	}
	if !cfg.Options.StdOut && cfg.Target.Conn == "" && cfg.Target.Object == "" {
		if cast.ToBool(os.Getenv("SLING_CLI")) {
			return g.Error("invalid target connection (blank or not found). Did you mean to use the `--stdout` flag?")
		}
		return g.Error("invalid target connection (blank or not found)")
	}
	if !cfg.Options.StdOut && cfg.Target.Conn != "" && cfg.Target.Object == "" {
		return g.Error("invalid target object (blank or not found)")
	}

	if cfg.Options.Debug && os.Getenv("DEBUG") == "" {
		os.Setenv("DEBUG", "LOW")
	}
	if cfg.Options.StdIn && cfg.Source.Stream == "" {
		cfg.Source.Stream = "stdin"
	}

	// set from shell env variable, if value starts with $ and found
	if cfg.Env == nil {
		cfg.Env = map[string]string{}
	}

	rs := cfg.runtimeState()
	if rs != nil {
		rs.lock()
	}
	for k, v := range cfg.Env {
		cfg.Env[k] = os.ExpandEnv(v)
	}
	if rs != nil {
		rs.unlock()
	}

	// Set Target
	cfg.Target.Object = strings.TrimSpace(cfg.Target.Object)
	if len(cfg.Target.Data) == 0 {
		cfg.Target.Data = g.M()
		if c, ok := connsMap[strings.ToLower(cfg.Target.Conn)]; ok {
			cfg.TgtConn = *c.Connection.Copy()
			if err = cfg.TgtConn.ResolveType(context.Background()); err != nil {
				return g.Error(err, "could not init target connection")
			}
		} else if connType := connection.SchemeType(cfg.Target.Conn); !connType.IsUnknown() {
			cfg.TgtConn, err = connection.NewConnectionFromURL(connType.String(), cfg.Target.Conn)
			if err != nil {
				return g.Error(err, "could not init target connection")
			}
		} else if !strings.Contains(cfg.Target.Conn, "://") && cfg.Target.Conn != "" && cfg.TgtConn.Data == nil {
			return g.Error("could not find connection %s", cfg.Target.Conn)
		} else if cfg.TgtConn.Data == nil {
			cfg.TgtConn.Data = g.M()
		}
		cfg.Target.Data = cfg.TgtConn.Data
	}

	if connection.SchemeType(cfg.Target.Object).IsFile() {
		if connection.SchemeType(cfg.Target.Object) == dbio.TypeFileLocal {
			cfg.Target.Object = strings.ReplaceAll(cfg.Target.Object, `\`, `/`) // windows path fix
		}

		// format target name, especially variable hostname
		err = cfg.FormatTargetObjectName()
		if err != nil {
			return g.Error(err, "could not format target object name")
		}
	} else {
		if cfg.TgtConn.Type.IsFile() && cfg.Target.Object != "" {
			fc, err := cfg.TgtConn.AsFile(connection.AsConnOptions{UseCache: true})
			if err != nil {
				return g.Error(err, "could not init file connection")
			}

			object := cfg.Target.Object
			// For local file connections with a base path in the URL, prepend it
			if cfg.TgtConn.Type == dbio.TypeFileLocal {
				connURL := cfg.TgtConn.URL()
				basePath := strings.TrimPrefix(connURL, "file://")
				if basePath != "" && !strings.HasPrefix(object, "/") {
					object = strings.TrimSuffix(basePath, "/") + "/" + object
				}
			}

			// object is not url, but relative path, needs to be normalized
			cfg.Target.Data["url"] = filesys.NormalizeURI(fc, object)
		}
	}

	if cfg.TgtConn.Type.IsUnknown() {
		tgtConn, err := connection.NewConnectionFromMap(g.M(
			"name", cfg.Target.Conn, "data", cfg.Target.Data,
		))
		if err != nil {
			return g.Error(err, "could not create data conn for target")
		}
		cfg.TgtConn = tgtConn
	}

	if cfg.Options.StdOut && os.Getenv("CONCURRENCY") == "" {
		os.Setenv("CONCURRENCY", "1")
	}

	if cfg.Target.Options == nil {
		cfg.Target.Options = &TargetOptions{}
	}

	// Set Source
	cfg.Source.Stream = strings.TrimSpace(cfg.Source.Stream)
	if len(cfg.Source.Data) == 0 {
		cfg.Source.Data = g.M()
		if c, ok := connsMap[strings.ToLower(cfg.Source.Conn)]; ok {
			cfg.SrcConn = *c.Connection.Copy()
			if err = cfg.SrcConn.ResolveType(context.Background()); err != nil {
				return g.Error(err, "could not init source connection")
			}
		} else if connType := connection.SchemeType(cfg.Source.Conn); !connType.IsUnknown() {
			cfg.SrcConn, err = connection.NewConnectionFromURL(connType.String(), cfg.Source.Conn)
			if err != nil {
				return g.Error(err, "could not init source connection")
			}
		} else if !strings.Contains(cfg.Source.Conn, "://") && cfg.Source.Conn != "" && cfg.SrcConn.Data == nil {
			return g.Error("could not find connection %s", cfg.Source.Conn)
		} else if cfg.SrcConn.Data == nil {
			cfg.SrcConn.Data = g.M()
		}
		cfg.Source.Data = cfg.SrcConn.Data
	}

	if connection.SchemeType(cfg.Source.Stream) == dbio.TypeFileLocal {
		cfg.Source.Stream = strings.ReplaceAll(cfg.Source.Stream, `\`, `/`) // windows path fix
	}

	// set sql to stream if source conn is db
	if cfg.SrcConn.Type.IsDb() && cfg.Source.Query != "" {
		cfg.Source.Stream = strings.TrimSpace(cfg.Source.Query)
	}

	if connection.SchemeType(cfg.Source.Stream).IsFile() && !strings.HasSuffix(cfg.Source.Stream, ".sql") {
		cfg.Source.Data["url"] = cfg.Source.Stream
		cfg.SrcConn.Data["url"] = cfg.Source.Stream
	} else {
		if cfg.SrcConn.Type.IsFile() && cfg.Source.Stream != "" {
			// stream is not url, but relative path
			fc, err := cfg.SrcConn.AsFile(connection.AsConnOptions{UseCache: true})
			if err != nil {
				return g.Error(err, "could not init file connection")
			}

			stream := cfg.Source.Stream
			// For local file connections with a base path in the URL, prepend it
			if cfg.SrcConn.Type == dbio.TypeFileLocal {
				connURL := cfg.SrcConn.URL()
				basePath := strings.TrimPrefix(connURL, "file://")
				if basePath != "" && !strings.HasPrefix(stream, "/") {
					stream = strings.TrimSuffix(basePath, "/") + "/" + stream
				}
			}

			// object is not url, but relative path, needs to be normalized
			cfg.Source.Data["url"] = filesys.NormalizeURI(fc, stream)
		}
	}

	if cfg.SrcConn.Type.IsUnknown() {
		srcConn, err := connection.NewConnectionFromMap(g.M("name", cfg.Source.Conn, "data", cfg.Source.Data))
		if err != nil {
			return g.Error(err, "could not create data conn for source")
		}
		cfg.SrcConn = srcConn
	}

	// ignore the schema of a stream from a source without schemas
	if cfg.SrcConn.Type.IsDb() && !connection.SchemeType(cfg.Source.Stream).IsFile() {
		if sTable, err := database.ParseTableName(cfg.Source.Stream, cfg.SrcConn.GetType()); err == nil {
			if schema := sTable.DropUnsupportedSchema(); schema != "" {
				g.Warn("stream '%s' has a schema, but %s does not support schemas. The schema '%s' is ignored", cfg.Source.Stream, cfg.SrcConn.GetType(), schema)
				cfg.Source.Stream = sTable.FullName()
			}
		}
	}

	// Set evaluator
	cfg.initEvaluator()

	// format target name, now we have source info
	err = cfg.FormatTargetObjectName()
	if err != nil {
		return g.Error(err, "could not format target object name")
	} else if strings.Contains(cfg.Target.Object, "{") {
		words := []string{}
		for _, m := range g.Matches(cfg.Target.Object, `\{([^}]+)\}`) {
			if len(m.Group) > 0 && !strings.HasPrefix(m.Group[0], "part_") {
				words = append(words, m.Group[0])
			}
		}

		if len(words) > 0 {
			g.Debug("Could not successfully format target object name. Blank values for: %s", strings.Join(words, ", "))
			for _, word := range words {
				cfg.Target.Object = strings.ReplaceAll(cfg.Target.Object, "{"+word+"}", "")
			}
		}
		if cfg.ReplicationStream != nil {
			cfg.ReplicationStream.Object = cfg.Target.Object
		}
	}

	// set conn types
	cfg.Source.Type = cfg.SrcConn.Type
	cfg.Target.Type = cfg.TgtConn.Type

	// validate capability to write
	switch cfg.Target.Type {
	case dbio.TypeDbPrometheus, dbio.TypeDbMongoDB, dbio.TypeDbElasticsearch, dbio.TypeDbOpenSearch, dbio.TypeDbBigTable, dbio.TypeDbAzureTable:
		return g.Error("sling cannot currently write to %s", cfg.Target.Type)
	case dbio.TypeDbIceberg:
		switch cfg.Mode {
		case TruncateMode, BackfillMode:
			return g.Error("mode '%s' not yet supported for iceberg target.", cfg.Mode)
		case IncrementalMode:
			if !cfg.Source.HasUpdateKey() && !cfg.Source.HasPrimaryKey() {
				return g.Error("for mode '%s' with iceberg target, must provide update-key and/or primary-key", cfg.Mode)
			}
			// primary-key is kept: incremental+PK uses Iceberg merge (row delta / DuckDB fallback)
			// change-capture: the key comes from the source table when not set (resolveCDCPrimaryKey)
		}
	}

	if err = cfg.validateFileTargetLimits(); err != nil {
		return err
	}

	// validate table keys
	if tkMap := cfg.Target.Options.TableKeys; tkMap != nil {
		for _, kt := range lo.Keys(tkMap) {
			// append _key
			ktAllowed := g.Marshal(iop.KeyTypes)
			ktAllowed = strings.TrimSuffix(strings.TrimPrefix(ktAllowed, "["), "]")
			if !g.In(kt, iop.KeyTypes...) {
				g.Warn("%s is not a valid table key type. Valid table key types are: %s", kt, ktAllowed)
				delete(cfg.Target.Options.TableKeys, kt)
			}
		}
	}

	// validate column modifier DSL
	if _, err = cfg.ColumnsPrepared(); err != nil {
		return err
	}

	// validate conn data keys
	for key := range cfg.SrcConn.Data {
		if strings.Contains(key, ":") {
			g.Warn("source connection %s has an invalid property -> %s", cfg.Source.Conn, key)
		}
	}

	for key := range cfg.TgtConn.Data {
		if strings.Contains(key, ":") {
			g.Warn("target connection %s has an invalid property -> %s", cfg.Target.Conn, key)
		}
	}

	// to expand variables for custom SQL
	fMap, err := cfg.GetFormatMap()
	if err != nil {
		return g.Error(err, "could not get format map for sql")
	}

	// log format map
	g.Trace("object format map: %s", g.Marshal(fMap))

	// sql & where prop
	cfg.Source.Where, err = cfg.evaluator.RenderString(cfg.Source.Where, fMap)
	if err != nil {
		return g.Error(err, "could not render where clause")
	}

	cfg.Source.Query, err = cfg.evaluator.RenderString(cfg.Source.Query, fMap)
	if err != nil {
		return g.Error(err, "could not render query clause")
	}
	cfg.Source.Query = g.R(cfg.Source.Query, "where_cond", cfg.Source.Where)
	if cfg.ReplicationStream != nil {
		cfg.ReplicationStream.SQL = cfg.Source.Query
	}

	// check if referring to a SQL file, and set stream text
	if cfg.SrcConn.Type.IsDb() {

		sTable, _ := database.ParseTableName(cfg.Source.Stream, cfg.SrcConn.Type)
		if connection.SchemeType(cfg.Source.Stream).IsFile() && g.PathExists(strings.TrimPrefix(cfg.Source.Stream, "file://")) {
			// for incremental, need to put `{incremental_where_cond}` for proper selecting
			sqlFromFile, err := GetSQLText(cfg.Source.Stream)
			if err != nil {
				err = g.Error(err, "Could not get getSQLText for: "+cfg.Source.Stream)
				if sTable.Name == "" {
					return err
				} else {
					err = nil // don't return error in case the table full name ends with .sql
				}
			} else {
				cfg.Source.Stream, err = cfg.evaluator.RenderString(sqlFromFile, fMap)
				if err != nil {
					return g.Error(err, "could not render query file")
				}
				if cfg.ReplicationStream != nil {
					cfg.ReplicationStream.SQL = cfg.Source.Stream
				}
			}
		} else if sTable.IsQuery() {
			cfg.Source.Stream, err = cfg.evaluator.RenderString(sTable.SQL, fMap)
			if err != nil {
				return g.Error(err, "could not render SQL query")
			}
			if cfg.ReplicationStream != nil {
				cfg.ReplicationStream.SQL = cfg.Source.Stream
			}
		} else if sTable.Name != "" && sTable.Schema == "" {
			if dbConn, err := cfg.SrcConn.AsDatabase(); err == nil {
				if schema, _ := dbConn.CurrentSchema(); schema != "" {
					// normalize the injected schema's casing for the dialect
					if schemaTable, perr := database.ParseTableName(schema+"."+sTable.Name, cfg.SrcConn.Type); perr == nil && schemaTable.Name != "" {
						schema = schemaTable.Schema
					}
					sTable.Schema = schema
					cfg.Source.Stream = sTable.FullName()
				}
			}
		}
	}

	if err = cfg.injectLegacySQLHooks(fMap); err != nil {
		return err
	}

	// validate transform
	if transforms := cfg.Transforms; transforms != nil {
		if _, err = iop.ParseStageTransforms(transforms); err != nil {
			return g.Error(err, "could not parse transforms")
		}
	}

	// done
	cfg.Prepared = true
	return
}

// RenderStreamSQL re-renders the source stream SQL with the current format map,
// after start hooks have run, so store.*/state.* tokens resolve.
func (cfg *Config) RenderStreamSQL() (err error) {
	if !cfg.SrcConn.Type.IsDb() {
		return nil
	}

	sTable, _ := database.ParseTableName(cfg.Source.Stream, cfg.SrcConn.Type)
	if !sTable.IsQuery() {
		return nil
	}

	fMap, err := cfg.GetFormatMap()
	if err != nil {
		return g.Error(err, "could not get format map for sql re-render")
	}

	rendered, err := cfg.evaluator.RenderString(sTable.SQL, fMap)
	if err != nil {
		return g.Error(err, "could not re-render SQL query")
	}

	cfg.Source.Stream = rendered
	cfg.Source.Query = rendered
	if cfg.ReplicationStream != nil {
		cfg.ReplicationStream.SQL = rendered
	}

	return nil
}

func (cfg *Config) initEvaluator() {
	cfg.evaluator = iop.NewEvaluator(g.ArrStr("env", "target", "source", "stream", "object", "timestamp", "execution", "store", "state"))
	cfg.evaluator.AllowNoPrefix = true
	cfg.evaluator.KeepMissingExpr = true
	cfg.evaluator.IgnoreSyntaxErr = true // let's not error if syntax is incorrect
}

func (cfg *Config) FormatTargetObjectName() (err error) {
	if cfg.evaluator == nil {
		cfg.initEvaluator()
	}

	m, err := cfg.GetFormatMap()
	if err != nil {
		return g.Error(err, "could not get formatting variables")
	}

	// clean values for replacing, these need to be clean to be used in the object name
	dateMap := iop.GetISO8601DateMap(time.Now())
	for k, v := range m {
		if _, ok := dateMap[k]; ok {
			continue // don't clean the date values
		}
		if g.In(k, "run_timestamp", "object_full_name", "stream_full_name") {
			continue // don't clean those keys, will add an underscore prefix
		}

		// handle maps
		if g.In(k, "timestamp", "env", "source", "target", "stream", "object") {
			if subMap, ok := v.(map[string]any); ok {
				for sk, sv := range subMap {
					if (k == "timestamp") || (k == "env") ||
						(k == "object" && sk == "full_name") ||
						(k == "stream" && sk == "full_name") {
						continue // don't clean those keys, will add an underscore prefix
					}
					subMap[sk] = iop.CleanName(g.CastToString(sv))
				}
				m[k] = subMap
			}
		} else {
			m[k] = iop.CleanName(g.CastToString(v))
		}
	}

	// replace placeholders
	renderedObject, err := cfg.evaluator.RenderString(cfg.Target.Object, m)
	if err != nil {
		return g.Error(err, "could not render object name")
	}
	cfg.Target.Object = strings.TrimSpace(renderedObject)

	if cfg.TgtConn.Type.IsDb() {
		dbType := cfg.TgtConn.GetType()

		// normalize casing of object names
		table, err := database.ParseTableName(cfg.Target.Object, dbType)
		if err != nil {
			return g.Error(err, "could not parse target table name")
		} else if table.IsQuery() {
			return g.Error("invalid table name: %s", table.Raw)
		} else if table.Schema == "" {
			table.Schema = cast.ToString(cfg.Target.Data["schema"])
		}
		if schema := table.DropUnsupportedSchema(); schema != "" {
			g.Warn("target object '%s' has a schema, but %s does not support schemas. The schema '%s' is ignored", cfg.Target.Object, dbType, schema)
		}

		// clean table name as needed
		table.Clean()

		cfg.Target.Object = table.FullName()

		// fill in temp table name if specified
		if tgtOpts := cfg.Target.Options; tgtOpts != nil {
			tgtOpts.TableTmp = strings.TrimSpace(g.Rm(tgtOpts.TableTmp, m))
			if tgtOpts.TableTmp != "" {
				cfg.Target.TmpTableSet = true
				tableTmp, err := database.ParseTableName(tgtOpts.TableTmp, dbType)
				if err != nil {
					return g.Error(err, "could not parse temp table name")
				} else if tableTmp.Schema == "" {
					tableTmp.Schema = cast.ToString(cfg.Target.Data["schema"])
					if tableTmp.Schema == "" && table.Schema != "" {
						tableTmp.Schema = table.Schema
					}
				}

				tableTmp.DropUnsupportedSchema()

				// inherit the object's database so the temp table lands alongside it
				if tableTmp.Database == "" {
					tableTmp.Database = table.Database
				}

				if dbType.DBNameUpperCase() {
					tableTmp.Name = strings.ToUpper(tableTmp.Name)
				}
				tgtOpts.TableTmp = tableTmp.FullName()
			} else if g.In(dbType, dbio.TypeDbDuckDb, dbio.TypeDbDuckLake, dbio.TypeDbLanceDB) {
				// for duckdb, ducklake and lancedb, we'll use a temp table, which uses the 'main' schema
				suffix := "_sling_duckdb_tmp"
				if strings.HasPrefix(cast.ToString(cfg.TgtConn.Data["instance"]), "quack:") {
					// runs on one Quack server must not share a temp table
					suffix += "_" + strings.ToLower(g.RandString(g.AlphaNumericRunes, 6))
				}
				tableTmp := makeTempTableName(dbType, table, suffix)
				tableTmp.Schema = "main"
				tgtOpts.TableTmp = tableTmp.FullName()
			} else {
				tableTmp := makeTempTableName(dbType, table, "_tmp")
				tgtOpts.TableTmp = tableTmp.FullName()
			}
		}
	}

	if connection.SchemeType(cfg.Target.Object).IsFile() {
		cfg.Target.Data["url"] = cfg.Target.Object
		cfg.TgtConn.Data["url"] = cfg.Target.Object
	} else if cfg.TgtConn.Type.IsFile() {
		url, err := cfg.evaluator.RenderString(cast.ToString(cfg.Target.Data["url"]), m)
		if err != nil {
			return g.Error(err, "could not render object name")
		}
		cfg.Target.Data["url"] = url
	}

	// set on ReplicationStream
	if cfg.ReplicationStream != nil {
		cfg.ReplicationStream.Object = cfg.Target.Object
	}

	return nil
}

// GetFormatMap returns a map to format a string with provided with variables.
// It also stores the rendered names in the config.
func (cfg *Config) GetFormatMap() (m map[string]any, err error) {
	// the lock guards the state maps and Env against concurrent writers
	if rs := cfg.runtimeState(); rs != nil {
		rs.rlock()
		defer rs.runlock()
	}

	m, names, err := cfg.formatMap(true)
	cfg.setFormatNames(names)
	return m, err
}

// formatNames holds the rendered values of the config fields that formatMap renders.
type formatNames struct {
	sourceStream, streamName, targetObject, tableTmp string
}

// setFormatNames writes only the names that changed, so a settled config gets no write.
func (cfg *Config) setFormatNames(names formatNames) {
	if cfg.Source.Stream != names.sourceStream {
		cfg.Source.Stream = names.sourceStream
	}
	if cfg.StreamName != names.streamName {
		cfg.StreamName = names.streamName
	}
	if cfg.Target.Object != names.targetObject {
		cfg.Target.Object = names.targetObject
	}
	if cfg.Target.Options != nil && cfg.Target.Options.TableTmp != names.tableTmp {
		cfg.Target.Options.TableTmp = names.tableTmp
	}
}

// formatMap builds the format map. It does not write to the config:
// the caller applies the returned names with setFormatNames.
// The caller holds the replication state lock.
// With withState false, the execution, store and state maps are empty: the
// cost of their copy grows with the number of streams.
func (cfg *Config) formatMap(withState bool) (m map[string]any, names formatNames, err error) {
	names = formatNames{
		sourceStream: cfg.Source.Stream,
		streamName:   cfg.StreamName,
		targetObject: cfg.Target.Object,
	}
	if cfg.Target.Options != nil {
		names.tableTmp = cfg.Target.Options.TableTmp
	}
	// the temp table name can use the state, e.g. {store.suffix}
	withState = withState || strings.Contains(names.tableTmp, "{")

	m = g.M(
		"run_timestamp", time.Now().Format("2006_01_02_150405"),
	)

	if cfg.SrcConn.Type.String() != "" {
		m["source_type"] = string(cfg.SrcConn.Type)
		m["source_kind"] = string(cfg.SrcConn.Type.Kind())
	}
	if cfg.TgtConn.Type.String() != "" {
		m["target_type"] = string(cfg.TgtConn.Type)
		m["target_kind"] = string(cfg.TgtConn.Type.Kind())
	}

	if cfg.Source.Conn != "" {
		m["source_name"] = strings.ToLower(cfg.Source.Conn)
	}

	if cfg.Target.Conn != "" {
		m["target_name"] = strings.ToLower(cfg.Target.Conn)
	}

	execStateMap := map[string]any{}
	storeMap := map[string]any{}
	stateMap := map[string]any{}
	if rs := cfg.ReplicationStream; rs != nil {
		if rs.ID != "" {
			m["stream_run_id"] = rs.ID
		}
		if rs.Description != "" {
			m["stream_description"] = rs.Description
		}
		if r := rs.replication; withState && r != nil && r.state != nil {
			execStateMap = r.state.Execution.Map()
			for k, v := range r.state.Store {
				storeMap[k] = v
			}
			// normalize nested maps to map[string]any for jmespath traversal
			for k, v := range r.state.State {
				inner := map[string]any{}
				g.Unmarshal(g.Marshal(v), &inner)
				stateMap[k] = inner
			}
		}
	}

	if cfg.SrcConn.Type.IsDb() {
		names.sourceStream, err = cfg.evaluator.RenderString(names.sourceStream, m)
		if err != nil {
			return m, names, g.Error(err, "could not pre-render source stream")
		}

		table, err := database.ParseTableName(names.sourceStream, cfg.SrcConn.Type)
		if err != nil {
			return m, names, g.Error(err, "could not parse stream table name")
		}

		if table.SQL != "" && names.streamName != "" {
			names.streamName, err = cfg.evaluator.RenderString(names.streamName, m)
			if err != nil {
				return m, names, g.Error(err, "could not pre-render stream name")
			}

			table, err = database.ParseTableName(names.streamName, cfg.SrcConn.Type)
			if err != nil {
				return m, names, g.Error(err, "could not parse stream name: %s", names.streamName)
			}
		}
		if table.Schema != "" {
			m["stream_schema"] = table.Schema
			m["stream_schema_lower"] = strings.ToLower(table.Schema)
			m["stream_schema_upper"] = strings.ToUpper(table.Schema)
		}
		if table.Name != "" {
			m["stream_table"] = table.Name
			m["stream_table_lower"] = strings.ToLower(table.Name)
			m["stream_table_upper"] = strings.ToUpper(table.Name)
			m["stream_full_name"] = table.FDQN()
		}

		if names.streamName != "" {
			m["stream_name"] = strings.ToLower(names.streamName)
		}
		if cfg.Source.UpdateKey != "" {
			m["update_key"] = cfg.SrcConn.Type.Quote(cfg.Source.UpdateKey)
		}
	}

	// Nested maps (source.type, target.type, stream.table, …) must exist
	cfg.applyNestedFormatMaps(m, execStateMap, storeMap, stateMap)

	if cfg.TgtConn.Type.IsDb() {
		// pre-render
		names.targetObject, err = cfg.evaluator.RenderString(names.targetObject, m)
		if err != nil {
			return m, names, g.Error(err, "could not pre-render target object")
		}

		m["object_name"] = names.targetObject

		table, err := database.ParseTableName(names.targetObject, cfg.TgtConn.Type)
		if err != nil {
			return m, names, g.Error(err, "could not parse target table name")
		} else if table.IsQuery() {
			return m, names, g.Error("invalid table name: %s", table.Raw)
		}

		m["object_schema"] = table.Schema
		m["object_table"] = table.Name

		if targetSchema := cast.ToString(cfg.Target.Data["schema"]); targetSchema != "" {
			m["target_schema"] = targetSchema
			if table.Schema == "" {
				table.Schema = targetSchema
				m["object_schema"] = targetSchema
			}
		}
		m["object_full_name"] = table.FDQN()

		// set temp table
		if cfg.Target.Options != nil {
			names.tableTmp, err = cfg.evaluator.RenderString(names.tableTmp, m)
			if err != nil {
				return m, names, g.Error(err, "could not pre-render temp table")
			}

			tableTmp, _ := database.ParseTableName(names.tableTmp, cfg.TgtConn.Type)
			m["object_temp_schema"] = tableTmp.Schema
			m["object_temp_table"] = tableTmp.Name
			m["object_temp_full_name"] = tableTmp.FDQN()
		}

		// legacy
		m["target_table"] = m["object_table"]
	}

	if cfg.SrcConn.Type.IsFile() {
		m["stream_name"] = strings.ToLower(names.streamName)

		fc, err := cfg.SrcConn.AsFile(connection.AsConnOptions{UseCache: true})
		if err != nil {
			return m, names, g.Error(err, "could not init source conn as file")
		}

		uri := cfg.SrcConn.URL()
		m["stream_full_name"] = filesys.NormalizeURI(fc, uri)

		filePath, err := fc.GetPath(uri)
		if err != nil {
			return m, names, g.Error(err, "could not parse file path")
		}
		if filePath != "" {
			m["stream_file_path"] = strings.Trim(filePath, "/")
		}

		pathArr := strings.Split(strings.TrimPrefix(strings.TrimSuffix(filePath, "/"), "/"), "/")
		fileName := pathArr[len(pathArr)-1]
		m["stream_file_name"] = fileName

		fileFolder := ""
		if len(pathArr) > 1 {
			fileFolder = pathArr[len(pathArr)-2]
			m["stream_file_folder"] = strings.Trim(fileFolder, "/")
		}

		switch cfg.SrcConn.Type {
		case dbio.TypeFileS3, dbio.TypeFileGoogle:
			m["source_bucket"] = cfg.SrcConn.Data["bucket"]
		case dbio.TypeFileAzure:
			m["source_account"] = cfg.SrcConn.Data["account"]
			m["source_container"] = cfg.SrcConn.Data["container"]
		}

		if fileNameArr := strings.Split(fileName, "."); len(fileNameArr) > 1 {
			// remove extension
			m["stream_file_ext"] = fileNameArr[len(fileNameArr)-1]
			if len(fileNameArr) >= 3 {
				// in case of compression (2 extension tokens)
				for _, suff := range []string{"gz", "zst", "snappy"} {
					if m["stream_file_ext"] == suff {
						m["stream_file_ext"] = fileNameArr[len(fileNameArr)-2] + "_" + fileNameArr[len(fileNameArr)-1]
						break
					}
				}
			}

			m["stream_file_name"] = strings.TrimSuffix(
				cast.ToString(m["stream_file_name"]),
				"."+cast.ToString(m["stream_file_ext"]),
			)
		}

		// duckdb sql on files, make `stream_scanner`
		if cfg.Source.Query != "" {
			// get file format in order to match scanner
			fileFormat := dbio.FileTypeNone
			if cfg.Source.Options != nil && cfg.Source.Options.Format != nil {
				fileFormat = *cfg.Source.Options.Format
			}
			if fileFormat == dbio.FileTypeNone {
				fileFormat = filesys.InferFileFormat(uri, dbio.FileTypeNone)
			}
			if fileFormat == dbio.FileTypeNone {
				g.Warn("%s: stream format is empty, cannot determine stream_scanner", names.streamName)
			} else {
				duck := iop.NewDuckDb(context.Background())
				streamScanner := dbio.TypeDbDuckDb.GetTemplateValue("function." + duck.GetScannerFunc(fileFormat))
				m["stream_scanner"] = g.R(streamScanner, "uri", strings.TrimPrefix(uri, "file://"))
			}
			if cfg.Source.UpdateKey != "" {
				m["update_key"] = dbio.TypeDbDuckDb.Quote(cfg.Source.UpdateKey)
			}
		}
	}

	if t := cfg.TgtConn.Type; t.IsFile() {

		fc, err := cfg.TgtConn.AsFile(connection.AsConnOptions{UseCache: true})
		if err != nil {
			return m, names, g.Error(err, "could not init target conn as file")
		}

		m["object_name"] = strings.ToLower(names.targetObject)
		m["object_full_name"] = filesys.NormalizeURI(fc, names.targetObject)

		switch t {
		case dbio.TypeFileS3:
			m["target_bucket"] = cfg.Target.Data["bucket"]
		case dbio.TypeFileGoogle:
			m["target_bucket"] = cfg.Target.Data["bucket"]
		case dbio.TypeFileAzure:
			m["target_account"] = cfg.Target.Data["account"]
			m["target_container"] = cfg.Target.Data["container"]
		}
	}

	if cfg.SrcConn.Type.IsAPI() {
		streamName := strings.TrimSpace(names.streamName)
		if streamName == "" {
			streamName = strings.TrimSpace(names.sourceStream)
		}
		if streamName != "" {
			m["stream_name"] = strings.ToLower(streamName)
			// API endpoints have no table; {stream_table} resolves to the
			// endpoint name so object templates and DuckDB temp tables render.
			tableName := iop.CleanName(streamName)
			if tableName != "" {
				m["stream_table"] = tableName
				m["stream_table_lower"] = strings.ToLower(tableName)
				m["stream_table_upper"] = strings.ToUpper(tableName)
			}
		}
	}

	// pass env values
	for k, v := range cfg.Env {
		if _, found := m[k]; !found && v != "" {
			m[k] = v
		}
	}

	// check that no value is blank
	blankKeys := []string{}
	for k, v := range m {
		if cast.ToString(v) == "" {
			blankKeys = append(blankKeys, k)
		}
	}

	if len(blankKeys) > 0 && g.IsDebug() {
		// return g.Error("blank values for: %s", strings.Join(blankKeys, ", "))
		g.Trace("Could not successfully get format values. Blank values for: %s", strings.Join(blankKeys, ", "))
	}

	// Refresh nested maps so object_* / file stream keys added above are included
	cfg.applyNestedFormatMaps(m, execStateMap, storeMap, stateMap)

	return
}

// applyNestedFormatMaps builds jmespath-friendly nested maps (source.type, stream.table, …)
// from flat keys (source_type, stream_table, …) and writes them onto m.
func (cfg *Config) applyNestedFormatMaps(m map[string]any, execStateMap, storeMap, stateMap map[string]any) {
	now := time.Now()

	envMap := make(map[string]any, len(cfg.Env))
	for k, v := range cfg.Env {
		envMap[k] = v
	}

	nm := map[string]map[string]any{
		"timestamp": {
			"file_name": now.Format("2006_01_02_150405"),
			"rfc3339":   now.Format(time.RFC3339),
			"date":      now.Format(time.DateOnly),
			"datetime":  now.Format(time.DateTime),
		},
		"env":       envMap,
		"execution": execStateMap,
		"store":     storeMap,
		"state":     stateMap,
		"source":    {},
		"target":    {},
		"stream":    {},
		"object":    {},
	}

	// apply date variables
	for k, v := range iop.GetISO8601DateMap(now) {
		m[k] = v
		nm["timestamp"][k] = v
	}

	for origKey, v := range m {
		for _, prefix := range lo.Keys(nm) {
			if strings.HasPrefix(origKey, prefix+"_") {
				newSuffix := strings.TrimPrefix(origKey, prefix+"_")
				nm[prefix][newSuffix] = v
			}
		}
	}

	// copy over (keep old for legacy)
	for k, v := range nm {
		m[k] = v
	}
}

// Config is the new config struct
type Config struct {
	Source     Source            `json:"source,omitempty" yaml:"source,omitempty"`
	Target     Target            `json:"target" yaml:"target"`
	Mode       Mode              `json:"mode,omitempty" yaml:"mode,omitempty"`
	Transforms any               `json:"transforms,omitempty" yaml:"transforms,omitempty"`
	Options    ConfigOptions     `json:"options,omitempty" yaml:"options,omitempty"`
	Env        map[string]string `json:"env,omitempty" yaml:"env,omitempty"`

	StreamName        string                   `json:"stream_name,omitempty" yaml:"stream_name,omitempty"`
	ReplicationStream *ReplicationStreamConfig `json:"replication_stream,omitempty" yaml:"replication_stream,omitempty"`
	DependsOn         []string                 `json:"depends_on,omitempty" yaml:"depends_on,omitempty"`
	QueueStreaming    bool                     `json:"queue_streaming,omitempty" yaml:"queue_streaming,omitempty"`

	SrcConn  connection.Connection `json:"-" yaml:"-"`
	TgtConn  connection.Connection `json:"-" yaml:"-"`
	Prepared bool                  `json:"-" yaml:"-"`

	IncrementalVal    any    `json:"incremental_val" yaml:"incremental_val"`
	IncrementalValStr string `json:"incremental_val_str" yaml:"incremental_val_str"`
	IncrementalGTE    bool   `json:"incremental_gte,omitempty" yaml:"incremental_gte,omitempty"`

	MetadataLoadedAt  *bool `json:"-" yaml:"-"`
	MetadataSyncedAt  *bool `json:"-" yaml:"-"`
	MetadataStreamURL bool  `json:"-" yaml:"-"`
	MetadataRowNum    bool  `json:"-" yaml:"-"`
	MetadataRowID     bool  `json:"-" yaml:"-"`
	MetadataExecID    bool  `json:"-" yaml:"-"`

	evaluator *iop.Evaluator
}

// Scan scan value into Jsonb, implements sql.Scanner interface
func (cfg *Config) Scan(value any) error {
	return g.JSONScanner(cfg, value)
}

// ReplicationMode returns true for replication mode
func (cfg *Config) ReplicationMode() bool {
	return cfg.ReplicationStream != nil
}

// IgnoreExisting returns true target_options.ignore_existing is true
func (cfg *Config) IgnoreExisting() bool {
	return cfg.Target.Options.IgnoreExisting != nil && *cfg.Target.Options.IgnoreExisting
}

// HasIncrementalVal returns true there is a non-null incremental value
func (cfg *Config) HasIncrementalVal() bool {
	return cfg.IncrementalValStr != "" && cfg.IncrementalValStr != "null"
}

// ColumnsPrepared builds the prepared columns from cfg.Target.Columns and parses
func (cfg *Config) ColumnsPrepared() (columns iop.Columns, err error) {
	if cfg.Target.Columns == nil {
		return nil, nil
	}

	switch colsCasted := cfg.Target.Columns.(type) {
	case map[string]any:
		for colName, colType := range colsCasted {
			col := iop.Column{
				Name: colName,
				Type: iop.ColumnType(cast.ToString(colType)),
			}
			columns = append(columns, col)
		}
	case map[any]any:
		for colName, colType := range colsCasted {
			col := iop.Column{
				Name: cast.ToString(colName),
				Type: iop.ColumnType(cast.ToString(colType)),
			}
			columns = append(columns, col)
		}
	case []map[string]any:
		for _, colItem := range colsCasted {
			col := iop.Column{}
			g.Unmarshal(g.Marshal(colItem), &col)
			columns = append(columns, col)
		}
	case []any:
		for _, colItem := range colsCasted {
			col := iop.Column{}
			g.Unmarshal(g.Marshal(colItem), &col)
			columns = append(columns, col)
		}
	case iop.Columns:
		columns = colsCasted
	default:
		g.Warn("Config.Target.Columns not handled: %T", cfg.Target.Columns)
	}

	// parse constraint, modifiers, length, precision, scale
	for i := range columns {
		columns[i].SetConstraint()
		if e := columns[i].ParseModifiers(); e != nil && err == nil {
			err = g.Error(e, "invalid column modifier")
		}
		columns[i].SetLengthPrecisionScale()
	}

	// set as string so that StreamProcessor parses it
	columns = iop.NewColumns(columns...)

	return columns, err
}

// TransformsPrepared returns the transforms columns
func (cfg *Config) TransformsPrepared() (stageTransforms []map[string]string) {

	if cfg.Transforms == nil {
		return nil
	}

	stageTransforms, err := iop.ParseStageTransforms(cfg.Transforms)
	if err != nil {
		g.Warn("could not parse transforms: %s", err.Error())
	}

	return
}

// Value return json value, implement driver.Valuer interface
func (cfg Config) Value() (driver.Value, error) {
	jBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, g.Error(err, "could not marshal")
	}

	out := string(jBytes)
	out = strings.ReplaceAll(out, `,"_src_conn":{}`, ``)
	out = strings.ReplaceAll(out, `,"_tgt_conn":{}`, ``)
	out = strings.ReplaceAll(out, `,"primary_key":null`, ``)

	return []byte(out), err
}

func (cfg *Config) MD5() string {
	payload := g.Marshal([]any{
		g.M("source", cfg.Source.MD5()),
		g.M("target", cfg.Target.MD5()),
		g.M("mode", cfg.Mode),
		g.M("options", cfg.Options),
	})

	// clean up
	if strings.Contains(cfg.Source.Conn, "://") {
		payload = cleanConnURL(payload, cfg.Source.Conn)
	}

	if strings.Contains(cfg.Target.Conn, "://") {
		payload = cleanConnURL(payload, cfg.Target.Conn)
	}

	return g.MD5(payload)
}

func (cfg *Config) SrcConnMD5() string {
	c := cfg.SrcConn.Copy()
	if c.Type.IsFile() {
		delete(c.Data, "url") // so we can reset to base url
	}
	return g.MD5(c.URL())
}

func (cfg *Config) TgtConnMD5() string {
	c := cfg.TgtConn.Copy()
	if c.Type.IsFile() {
		delete(c.Data, "url") // so we can reset to base url
	}
	return g.MD5(c.URL())
}

func (cfg *Config) StreamID() string {
	return g.MD5(cfg.Source.Conn, cfg.Target.Conn, cfg.StreamName, cfg.Target.Object)
}

// CDCChangeFeed returns the configured change_feed name (the pre-provisioned,
// DBA-managed CDC object to read from), or "" if unset (use engine default).
func (cfg *Config) CDCChangeFeed() string {
	if cfg.ReplicationStream != nil && cfg.ReplicationStream.CDCOptions != nil {
		return g.PtrVal(cfg.ReplicationStream.CDCOptions.ChangeFeed)
	}
	return ""
}

func (cfg *Config) icebergNeedsMerge(tgtConn database.Connection) bool {
	if tgtConn.GetType() != dbio.TypeDbIceberg {
		return false
	}
	return cfg.needsMergeByPK()
}

// needsMergeByPK is true for change-capture and for incremental with a primary key.
func (cfg *Config) needsMergeByPK() bool {
	if cfg.Mode == ChangeCaptureMode {
		return true
	}
	return cfg.Mode == IncrementalMode && len(cfg.Source.PrimaryKey()) > 0
}

// needsRowLevelDML is true when the run sends DELETE, UPDATE or MERGE to the target.
func (cfg *Config) needsRowLevelDML() bool {
	switch cfg.Mode {
	case ChangeCaptureMode, TruncateMode:
		return true
	case IncrementalMode, BackfillMode:
		if len(cfg.Source.PrimaryKey()) == 0 {
			return false
		}
		ms := cfg.Target.Options.MergeStrategy
		return ms == nil || *ms != database.MergeStrategyInsert
	}
	return false
}

// rowLevelDMLOperation describes the run for the Hive table error.
func (cfg *Config) rowLevelDMLOperation(defaultStrategy string) string {
	switch cfg.Mode {
	case ChangeCaptureMode, TruncateMode:
		return g.F("mode '%s'", cfg.Mode)
	}
	strategy := defaultStrategy
	if ms := cfg.Target.Options.MergeStrategy; ms != nil && *ms != database.MergeStrategyNone {
		strategy = string(*ms)
	}
	return g.F("mode '%s' with primary_key (merge strategy %s)", cfg.Mode, strategy)
}

// duckSidecarTarget reports whether the target is a DuckDB, DuckLake or
// MotherDuck connection that runs on the CLI sidecar (not ADBC, not Quack).
func (cfg *Config) duckSidecarTarget(tgtConn database.Connection) bool {
	return g.In(tgtConn.GetType(), dbio.TypeDbDuckDb, dbio.TypeDbDuckLake, dbio.TypeDbMotherDuck) &&
		!tgtConn.UseADBC() &&
		!strings.HasPrefix(cast.ToString(cfg.TgtConn.Data["instance"]), "quack:")
}

// duckDirectLoad reports whether the stream loads into the final table in
// one sidecar transaction, without a temp table. Merge modes, chunks,
// pre_merge hooks and a user table_tmp keep the temp table, and so does
// direct_insert: false (option or SLING_DIRECT_INSERT).
func (cfg *Config) duckDirectLoad(tgtConn database.Connection) bool {
	if !cfg.duckSidecarTarget(tgtConn) {
		return false
	}

	switch cfg.Mode {
	case FullRefreshMode, TruncateMode, SnapshotMode:
	case IncrementalMode:
		if len(cfg.Source.PrimaryKey()) > 0 {
			return false
		}
	default:
		return false
	}

	if cfg.WithChunking() || cfg.Target.TmpTableSet {
		return false
	} else if opts := cfg.Target.Options; opts != nil && opts.DirectInsert != nil {
		return false
	} else if val := os.Getenv("SLING_DIRECT_INSERT"); val != "" && !cast.ToBool(val) {
		return false
	} else if rs := cfg.ReplicationStream; rs != nil && len(rs.Hooks.PreMerge) > 0 {
		return false
	}
	return true
}

// CDCSlotLevel returns the effective slot level after applying defaults
func (cfg *Config) CDCSlotLevel() database.CDCSlotLevel {
	supported := cfg.SrcConn.Type.IsPostgresLike() || cfg.SrcConn.Type.IsMySQLLike()

	var level database.CDCSlotLevel
	if cfg.ReplicationStream != nil && cfg.ReplicationStream.CDCOptions != nil {
		level = g.PtrVal(cfg.ReplicationStream.CDCOptions.SlotLevel)
	}

	if level == "" {
		if supported {
			return database.CDCSlotLevelShared
		}
		return database.CDCSlotLevelStream
	}

	if level == database.CDCSlotLevelShared && !supported {
		return database.CDCSlotLevelStream
	}

	return level
}

// ConfigOptions are configuration options
type ConfigOptions struct {
	Debug   bool `json:"debug,omitempty" yaml:"debug,omitempty"`
	StdIn   bool `json:"-"`                                          // whether stdin is passed
	StdOut  bool `json:"stdout,omitempty" yaml:"stdout,omitempty"`   // whether to output to stdout
	Dataset bool `json:"dataset,omitempty" yaml:"dataset,omitempty"` // whether to output to dataset
}

// Source is a source of data
type Source struct {
	Conn        string         `json:"conn,omitempty" yaml:"conn,omitempty"`
	Type        dbio.Type      `json:"type,omitempty" yaml:"type,omitempty"`
	Stream      string         `json:"stream,omitempty" yaml:"stream,omitempty"`
	Select      []string       `json:"select,omitempty" yaml:"select,omitempty"` // Select or exclude columns. Exclude with prefix "-".
	Files       []string       `json:"files,omitempty" yaml:"files,omitempty"`   // include/exclude files
	Where       string         `json:"where,omitempty" yaml:"where,omitempty"`
	Query       string         `json:"query,omitempty" yaml:"query,omitempty"`
	PrimaryKeyI any            `json:"primary_key,omitempty" yaml:"primary_key,omitempty"`
	UpdateKey   string         `json:"update_key,omitempty" yaml:"update_key,omitempty"`
	Options     *SourceOptions `json:"options,omitempty" yaml:"options,omitempty"`

	Data  map[string]any `json:"-" yaml:"-"`
	table database.Table `json:"-" yaml:"-"`
}

func (s *Source) Limit() int {
	if val := os.Getenv("SLING_LIMIT"); val != "" {
		return cast.ToInt(val)
	}

	if s.Options.Limit == nil {
		return 0
	}
	return *s.Options.Limit
}

func (s *Source) Offset() int {
	if s.Options.Offset == nil {
		return 0
	}
	return *s.Options.Offset
}

func (s *Source) HasUpdateKey() bool {
	return s.UpdateKey != ""
}

func (s *Source) HasPrimaryKey() bool {
	return strings.Join(s.PrimaryKey(), "") != ""
}

func (s *Source) PrimaryKey() []string {
	return castKeyArray(s.PrimaryKeyI)
}

// Flatten returns the flatten depth
func (s *Source) Flatten() int {
	switch {
	case s.Options.Flatten == nil:
		return -1
	case s.Options.Flatten == false || s.Options.Flatten == "false":
		return -1
	case s.Options.Flatten == true || s.Options.Flatten == "true":
		return 0 // infinite depth
	default:
		return cast.ToInt(s.Options.Flatten)
	}
}

func (s *Source) MD5() string {
	payload := g.Marshal([]any{
		g.M("conn", s.Conn),
		g.M("type", s.Type),
		g.M("stream", s.Stream),
	})

	if strings.Contains(s.Conn, "://") {
		payload = cleanConnURL(payload, s.Conn)
	}

	return g.MD5(payload)
}

// Target is a target of data
type Target struct {
	Conn    string         `json:"conn,omitempty" yaml:"conn,omitempty"`
	Type    dbio.Type      `json:"type,omitempty" yaml:"type,omitempty"`
	Object  string         `json:"object,omitempty" yaml:"object,omitempty"`
	Columns any            `json:"columns,omitempty" yaml:"columns,omitempty"`
	Options *TargetOptions `json:"options,omitempty" yaml:"options,omitempty"`

	Data map[string]any `json:"-" yaml:"-"`

	TmpTableCreated bool        `json:"-" yaml:"-"`
	TmpTableSet     bool        `json:"-" yaml:"-"` // the user gave table_tmp
	columns         iop.Columns `json:"-" yaml:"-"`
}

func (t *Target) ObjectFileFormat() dbio.FileType {
	if t.Options != nil && t.Options.Format != dbio.FileTypeNone {
		return t.Options.Format
	}
	return filesys.InferFileFormat(t.Object)
}

func (t *Target) MD5() string {
	payload := g.Marshal([]any{
		g.M("conn", t.Conn),
		g.M("type", t.Type),
		g.M("object", t.Object),
	})

	if strings.Contains(t.Conn, "://") {
		payload = cleanConnURL(payload, t.Conn)
	}

	return g.MD5(payload)
}

// SourceOptions are connection and stream processing options
type SourceOptions struct {
	EmptyAsNull    *bool               `json:"empty_as_null,omitempty" yaml:"empty_as_null,omitempty"`
	Header         *bool               `json:"header,omitempty" yaml:"header,omitempty"`
	Flatten        any                 `json:"flatten,omitempty" yaml:"flatten,omitempty"`
	FieldsPerRec   *int                `json:"fields_per_rec,omitempty" yaml:"fields_per_rec,omitempty"`
	Compression    *iop.CompressorType `json:"compression,omitempty" yaml:"compression,omitempty"`
	Format         *dbio.FileType      `json:"format,omitempty" yaml:"format,omitempty"`
	NullIf         *string             `json:"null_if,omitempty" yaml:"null_if,omitempty"`
	DatetimeFormat string              `json:"datetime_format,omitempty" yaml:"datetime_format,omitempty"`
	SkipBlankLines *bool               `json:"skip_blank_lines,omitempty" yaml:"skip_blank_lines,omitempty"`
	SkipLines      *int                `json:"skip_lines,omitempty" yaml:"skip_lines,omitempty"`
	Delimiter      string              `json:"delimiter,omitempty" yaml:"delimiter,omitempty"`
	Escape         string              `json:"escape,omitempty" yaml:"escape,omitempty"`
	Quote          string              `json:"quote,omitempty" yaml:"quote,omitempty"`
	MaxDecimals    *int                `json:"max_decimals,omitempty" yaml:"max_decimals,omitempty"`
	JmesPath       *string             `json:"jmespath,omitempty" yaml:"jmespath,omitempty"`
	Jq             *string             `json:"jq,omitempty" yaml:"jq,omitempty"`
	Sheet          *string             `json:"sheet,omitempty" yaml:"sheet,omitempty"`
	Range          *string             `json:"range,omitempty" yaml:"range,omitempty"`
	Limit          *int                `json:"limit,omitempty" yaml:"limit,omitempty"`
	Offset         *int                `json:"offset,omitempty" yaml:"offset,omitempty"`
	ChunkSize      any                 `json:"chunk_size,omitempty" yaml:"chunk_size,omitempty"`
	ChunkCount     *int                `json:"chunk_count,omitempty" yaml:"chunk_count,omitempty"`
	ChunkExpr      *string             `json:"chunk_expr,omitempty" yaml:"chunk_expr,omitempty"`
	ParallelScan   *int                `json:"parallel_scan,omitempty" yaml:"parallel_scan,omitempty"`
	Encoding       *iop.Encoding       `json:"encoding,omitempty" yaml:"encoding,omitempty"`

	// columns & transforms were moved out of source_options
	// https://github.com/slingdata-io/sling-cli/issues/348
	Columns    any `json:"columns,omitempty" yaml:"columns,omitempty"`       // legacy
	Transforms any `json:"transforms,omitempty" yaml:"transforms,omitempty"` // legacy
}

func (so *SourceOptions) RangeStartEnd() (start, end string) {
	if so != nil && so.Range != nil {
		values := strings.Split(g.PtrVal(so.Range), ",")
		if len(values) >= 2 {
			return values[0], values[1]
		}
	}
	return
}

// TargetOptions are target connection and stream processing options
type TargetOptions struct {
	Header           *bool               `json:"header,omitempty" yaml:"header,omitempty"`
	Compression      *iop.CompressorType `json:"compression,omitempty" yaml:"compression,omitempty"`
	Concurrency      int                 `json:"concurrency,omitempty" yaml:"concurrency,omitempty"`
	BatchLimit       *int64              `json:"batch_limit,omitempty" yaml:"batch_limit,omitempty"`
	BatchMaxDuration *string             `json:"batch_max_duration,omitempty" yaml:"batch_max_duration,omitempty"`
	DatetimeFormat   string              `json:"datetime_format,omitempty" yaml:"datetime_format,omitempty"`
	Delimiter        string              `json:"delimiter,omitempty" yaml:"delimiter,omitempty"`
	FileMaxRows      *int64              `json:"file_max_rows,omitempty" yaml:"file_max_rows,omitempty"`
	FileMaxBytes     *int64              `json:"file_max_bytes,omitempty" yaml:"file_max_bytes,omitempty"`
	Format           dbio.FileType       `json:"format,omitempty" yaml:"format,omitempty"`
	MaxDecimals      *int                `json:"max_decimals,omitempty" yaml:"max_decimals,omitempty"`
	UseBulk          *bool               `json:"use_bulk,omitempty" yaml:"use_bulk,omitempty"`
	IgnoreExisting   *bool               `json:"ignore_existing,omitempty" yaml:"ignore_existing,omitempty"`
	DeleteMissing    any                 `json:"delete_missing,omitempty" yaml:"delete_missing,omitempty"`
	AddNewColumns    *bool               `json:"add_new_columns,omitempty" yaml:"add_new_columns,omitempty"`
	AdjustColumnType *bool               `json:"adjust_column_type,omitempty" yaml:"adjust_column_type,omitempty"`
	ColumnCasing     *iop.ColumnCasing   `json:"column_casing,omitempty" yaml:"column_casing,omitempty"`
	ColumnTyping     *iop.ColumnTyping   `json:"column_typing,omitempty" yaml:"column_typing,omitempty"`
	Encoding         *iop.Encoding       `json:"encoding,omitempty" yaml:"encoding,omitempty"`
	DirectInsert     *bool               `json:"direct_insert,omitempty" yaml:"direct_insert,omitempty"`

	// InsertConcurrency is the number of concurrent inserts into a database
	// target (ADBC and native ClickHouse). Default 1.
	InsertConcurrency *int `json:"insert_concurrency,omitempty" yaml:"insert_concurrency,omitempty"`

	TableKeys      database.TableKeys       `json:"table_keys,omitempty" yaml:"table_keys,omitempty"`
	TableTmp       string                   `json:"table_tmp,omitempty" yaml:"table_tmp,omitempty"`
	TableDDL       *string                  `json:"table_ddl,omitempty" yaml:"table_ddl,omitempty"`
	PreSQL         *string                  `json:"pre_sql,omitempty" yaml:"pre_sql,omitempty"`
	PostSQL        *string                  `json:"post_sql,omitempty" yaml:"post_sql,omitempty"`
	IsolationLevel *database.IsolationLevel `json:"isolation_level,omitempty" yaml:"isolation_level,omitempty"`
	MergeStrategy  *database.MergeStrategy  `json:"merge_strategy,omitempty" yaml:"merge_strategy,omitempty"`

	// Maintenance compacts and expires lake targets (DuckLake, Iceberg) after a write
	Maintenance *database.LakeMaintenance `json:"maintenance,omitempty" yaml:"maintenance,omitempty"`
}

// CDCOptions are options for change data capture mode
type CDCOptions struct {

	// Snapshot (Initial Load)
	SnapshotStart       *string `json:"snapshot_start,omitempty" yaml:"snapshot_start,omitempty"`
	SnapshotChunkSize   *int    `json:"snapshot_chunk_size,omitempty" yaml:"snapshot_chunk_size,omitempty"`
	SnapshotRunDuration *string `json:"snapshot_run_duration,omitempty" yaml:"snapshot_run_duration,omitempty"`

	// Batching
	RunMaxEvents   *int    `json:"run_max_events,omitempty" yaml:"run_max_events,omitempty"`
	RunMaxDuration *string `json:"run_max_duration,omitempty" yaml:"run_max_duration,omitempty"`

	// Delete behavior
	SoftDelete *bool `json:"soft_delete,omitempty" yaml:"soft_delete,omitempty"`

	// Error Recovery
	RetryAttempts *int    `json:"retry_attempts,omitempty" yaml:"retry_attempts,omitempty"`
	RetryDelay    *string `json:"retry_delay,omitempty" yaml:"retry_delay,omitempty"`

	// Backfill / Replay
	ReplayFrom *string `json:"replay_from,omitempty" yaml:"replay_from,omitempty"`

	// SlotLevel controls how the replication slot/reader is scoped for sources
	SlotLevel *database.CDCSlotLevel `json:"slot_level,omitempty" yaml:"slot_level,omitempty"`

	// ChangeFeed names a pre-provisioned, DBA-managed server-side CDC object to
	// read from. Engine-neutral; maps to: PostgreSQL publication, SQL Server
	// capture_instance, Oracle GoldenGate data stream. Empty means "use the
	// engine default" (derive or expect the conventional object).
	ChangeFeed *string `json:"change_feed,omitempty" yaml:"change_feed,omitempty"`
}

// ContinuousConfig is the replication-level `continuous:` block.
type ContinuousConfig struct {
	Interval       *string `json:"interval,omitempty" yaml:"interval,omitempty"`               // default "1m"
	MaxRows        *int    `json:"max_rows,omitempty" yaml:"max_rows,omitempty"`               // default: resolved run_max_events
	MaxBytes       *int64  `json:"max_bytes,omitempty" yaml:"max_bytes,omitempty"`             // default 0 (none)
	MinInterval    *string `json:"min_interval,omitempty" yaml:"min_interval,omitempty"`       // default "auto"
	StatusInterval *string `json:"status_interval,omitempty" yaml:"status_interval,omitempty"` // default "60s"
	BehindAfter    *string `json:"behind_after,omitempty" yaml:"behind_after,omitempty"`       // default "5m"
	MaxSession     *string `json:"max_session,omitempty" yaml:"max_session,omitempty"`         // default "24h"
	OnStreamError  *string `json:"on_stream_error,omitempty" yaml:"on_stream_error,omitempty"` // "stop" | "quarantine"
}

// ContinuousSettings is the resolved form that the runner uses.
type ContinuousSettings struct {
	Interval, MinInterval, StatusInterval, BehindAfter, MaxSession time.Duration
	MaxRows                                                        int
	MaxBytes                                                       int64
	OnStreamError                                                  string
	RetryAttempts                                                  int           // from change_capture_options
	RetryDelay                                                     time.Duration // first delay, doubles each attempt
}

// Resolve applies the defaults and parses the durations.
// A nil receiver gives the defaults.
func (cc *ContinuousConfig) Resolve(tgtType dbio.Type, runMaxEvents int) (s ContinuousSettings, err error) {
	c := ContinuousConfigDefault
	if cc != nil {
		if cc.Interval != nil {
			c.Interval = cc.Interval
		}
		if cc.MaxRows != nil {
			c.MaxRows = cc.MaxRows
		}
		if cc.MaxBytes != nil {
			c.MaxBytes = cc.MaxBytes
		}
		if cc.MinInterval != nil {
			c.MinInterval = cc.MinInterval
		}
		if cc.StatusInterval != nil {
			c.StatusInterval = cc.StatusInterval
		}
		if cc.BehindAfter != nil {
			c.BehindAfter = cc.BehindAfter
		}
		if cc.MaxSession != nil {
			c.MaxSession = cc.MaxSession
		}
		if cc.OnStreamError != nil {
			c.OnStreamError = cc.OnStreamError
		}
	}

	// positive: zero is an error. Negative is always an error.
	parse := func(key, val string, positive bool) (time.Duration, error) {
		d, err := time.ParseDuration(strings.TrimSpace(val))
		if err != nil {
			return 0, g.Error(err, "invalid continuous.%s: %s", key, val)
		} else if d < 0 || (positive && d == 0) {
			return 0, g.Error("continuous.%s must be greater than 0 (got %s)", key, val)
		}
		return d, nil
	}

	if s.Interval, err = parse("interval", *c.Interval, true); err != nil {
		return
	}
	if s.StatusInterval, err = parse("status_interval", *c.StatusInterval, true); err != nil {
		return
	}
	if s.MaxSession, err = parse("max_session", *c.MaxSession, true); err != nil {
		return
	}
	if s.BehindAfter, err = parse("behind_after", *c.BehindAfter, false); err != nil {
		return
	}

	if minInterval := strings.ToLower(strings.TrimSpace(*c.MinInterval)); minInterval == "auto" {
		switch tgtType {
		case dbio.TypeDbSnowflake:
			s.MinInterval = time.Minute
		case dbio.TypeDbBigQuery:
			s.MinInterval = 5 * time.Minute
		}
	} else if s.MinInterval, err = parse("min_interval", minInterval, false); err != nil {
		return
	}

	// 0 means not set
	s.MaxRows = runMaxEvents
	if c.MaxRows != nil && *c.MaxRows != 0 {
		s.MaxRows = *c.MaxRows
	}
	if s.MaxRows == 0 {
		s.MaxRows = *CDCOptionsDefault.RunMaxEvents
	}
	if s.MaxRows < 0 {
		return s, g.Error("continuous.max_rows must not be negative (got %d)", s.MaxRows)
	}

	if s.MaxBytes = *c.MaxBytes; s.MaxBytes < 0 {
		return s, g.Error("continuous.max_bytes must not be negative (got %d)", s.MaxBytes)
	}

	s.OnStreamError = strings.ToLower(strings.TrimSpace(*c.OnStreamError))
	if s.OnStreamError != "stop" && s.OnStreamError != "quarantine" {
		return s, g.Error("invalid continuous.on_stream_error: %s (use stop or quarantine)", *c.OnStreamError)
	}

	return s, nil
}

// IsZero returns true if no option is set
func (o *CDCOptions) IsZero() bool {
	return o == nil || *o == CDCOptions{}
}

// SetDefaults sets default values for CDCOptions from a provided defaults CDCOptions
func (o *CDCOptions) SetDefaults(cdcOptions CDCOptions) {
	if o == nil {
		o = &cdcOptions
		return
	}
	if o.RunMaxEvents == nil {
		o.RunMaxEvents = cdcOptions.RunMaxEvents
	}
	if o.RunMaxDuration == nil {
		o.RunMaxDuration = cdcOptions.RunMaxDuration
	}
	if o.SnapshotStart == nil {
		o.SnapshotStart = cdcOptions.SnapshotStart
	}
	if o.SoftDelete == nil {
		o.SoftDelete = cdcOptions.SoftDelete
	}
	if o.RetryAttempts == nil {
		o.RetryAttempts = cdcOptions.RetryAttempts
	}
	if o.RetryDelay == nil {
		o.RetryDelay = cdcOptions.RetryDelay
	}
	if o.SnapshotChunkSize == nil {
		o.SnapshotChunkSize = cdcOptions.SnapshotChunkSize
	}
	if o.SnapshotRunDuration == nil {
		o.SnapshotRunDuration = cdcOptions.SnapshotRunDuration
	}
	if o.ReplayFrom == nil {
		o.ReplayFrom = cdcOptions.ReplayFrom
	}
	if o.SlotLevel == nil {
		o.SlotLevel = cdcOptions.SlotLevel
	}
	if o.ChangeFeed == nil {
		o.ChangeFeed = cdcOptions.ChangeFeed
	}
}

// DeleteMissingConfig represents extended delete_missing configuration
type DeleteMissingConfig struct {
	Type        string `json:"type,omitempty" yaml:"type,omitempty"`                 // "soft" or "hard"
	Where       string `json:"where,omitempty" yaml:"where,omitempty"`               // applied to both source and target
	SourceWhere string `json:"source_where,omitempty" yaml:"source_where,omitempty"` // source-specific where clause
	TargetWhere string `json:"target_where,omitempty" yaml:"target_where,omitempty"` // target-specific where clause
}

// GetSourceWhere returns the effective source where clause
func (dmc *DeleteMissingConfig) GetSourceWhere() string {
	if dmc.SourceWhere != "" {
		return dmc.SourceWhere
	}
	return dmc.Where
}

// GetTargetWhere returns the effective target where clause
func (dmc *DeleteMissingConfig) GetTargetWhere() string {
	if dmc.TargetWhere != "" {
		return dmc.TargetWhere
	}
	return dmc.Where
}

// GetDeleteMissingConfig parses the delete_missing field into a structured config
// Returns nil if delete_missing is not set
// IsDirectInsert is true when the direct_insert option or SLING_DIRECT_INSERT
// is set.
func (o *TargetOptions) IsDirectInsert() bool {
	return g.PtrVal(o.DirectInsert) || cast.ToBool(os.Getenv("SLING_DIRECT_INSERT"))
}

func (o *TargetOptions) GetDeleteMissingConfig() *DeleteMissingConfig {
	if o == nil || o.DeleteMissing == nil {
		return nil
	}

	cfg := o.parseDeleteMissing()
	if cfg == nil {
		return nil
	}

	// "none", "false" or "off" disable delete_missing
	cfg.Type = strings.ToLower(strings.TrimSpace(cfg.Type))
	if g.In(cfg.Type, "none", "false", "off") {
		return nil
	}
	return cfg
}

func (o *TargetOptions) parseDeleteMissing() *DeleteMissingConfig {
	switch v := o.DeleteMissing.(type) {
	case string:
		// Simple format: "soft" or "hard"
		return &DeleteMissingConfig{Type: v}
	case *string:
		if v == nil {
			return nil
		}
		return &DeleteMissingConfig{Type: *v}
	case map[string]any:
		// Extended format with type, where, source_where, target_where
		cfg := &DeleteMissingConfig{}
		if t, ok := v["type"].(string); ok {
			cfg.Type = t
		}
		if w, ok := v["where"].(string); ok {
			cfg.Where = w
		}
		if sw, ok := v["source_where"].(string); ok {
			cfg.SourceWhere = sw
		}
		if tw, ok := v["target_where"].(string); ok {
			cfg.TargetWhere = tw
		}
		return cfg
	case map[any]any:
		// YAML unmarshals to map[any]any sometimes
		cfg := &DeleteMissingConfig{}
		if t, ok := v["type"].(string); ok {
			cfg.Type = t
		}
		if w, ok := v["where"].(string); ok {
			cfg.Where = w
		}
		if sw, ok := v["source_where"].(string); ok {
			cfg.SourceWhere = sw
		}
		if tw, ok := v["target_where"].(string); ok {
			cfg.TargetWhere = tw
		}
		return cfg
	}
	return nil
}

var SourceFileOptionsDefault = SourceOptions{
	EmptyAsNull:    g.Bool(false),
	Header:         g.Bool(true),
	Flatten:        g.Bool(false),
	Compression:    iop.CompressorTypePtr(iop.AutoCompressorType),
	NullIf:         g.String("NULL"),
	DatetimeFormat: "AUTO",
	SkipBlankLines: g.Bool(false),
	SkipLines:      g.Int(0),
	// Delimiter:      ",",
	FieldsPerRec: g.Int(-1),
	MaxDecimals:  g.Int(-1),
}

var SourceDBOptionsDefault = SourceOptions{
	EmptyAsNull:    g.Bool(false),
	DatetimeFormat: "AUTO",
	MaxDecimals:    g.Int(-1),
}

var TargetFileOptionsDefault = TargetOptions{
	Header: g.Bool(true),
	Compression: lo.Ternary(
		os.Getenv("COMPRESSION") != "",
		iop.CompressorTypePtr(iop.CompressorType(strings.ToLower(os.Getenv("COMPRESSION")))),
		iop.CompressorTypePtr(iop.AutoCompressorType),
	),
	Concurrency: lo.Ternary(
		os.Getenv("CONCURRENCY") != "",
		cast.ToInt(os.Getenv("CONCURRENCY")),
		7,
	),
	FileMaxRows: lo.Ternary(
		os.Getenv("FILE_MAX_ROWS") != "",
		g.Int64(cast.ToInt64(os.Getenv("FILE_MAX_ROWS"))),
		g.Int64(0),
	),
	FileMaxBytes: lo.Ternary(
		os.Getenv("FILE_MAX_BYTES") != "",
		g.Int64(cast.ToInt64(os.Getenv("FILE_MAX_BYTES"))),
		g.Int64(0),
	),
	Format:         dbio.FileTypeNone,
	UseBulk:        g.Bool(true),
	AddNewColumns:  g.Bool(true),
	DatetimeFormat: "auto",
	Delimiter:      ",",
	MaxDecimals:    g.Int(-1),
	ColumnCasing:   g.Ptr(iop.NormalizeColumnCasing),
}

var TargetDBOptionsDefault = TargetOptions{
	FileMaxRows: lo.Ternary(
		os.Getenv("FILE_MAX_ROWS") != "",
		g.Int64(cast.ToInt64(os.Getenv("FILE_MAX_ROWS"))),
		g.Int64(0),
	),
	UseBulk:          g.Bool(true),
	AddNewColumns:    g.Bool(true),
	AdjustColumnType: g.Bool(false),
	DatetimeFormat:   "auto",
	MaxDecimals:      g.Int(-1),
	ColumnCasing:     g.Ptr(iop.NormalizeColumnCasing),
}

var CDCOptionsDefault = CDCOptions{
	RunMaxEvents:      g.Int(100000),
	RunMaxDuration:    g.String("10m"),
	SnapshotStart:     g.String("now"),
	SoftDelete:        g.Bool(false),
	RetryAttempts:     g.Int(3),
	RetryDelay:        g.String("5s"),
	SnapshotChunkSize: g.Int(100000),
}

var ContinuousConfigDefault = ContinuousConfig{
	Interval:       g.String("1m"),
	MaxBytes:       g.Int64(0),
	MinInterval:    g.String("auto"),
	StatusInterval: g.String("60s"),
	BehindAfter:    g.String("5m"),
	MaxSession:     g.String("24h"),
	OnStreamError:  g.String("stop"),
}

func (o *SourceOptions) SetDefaults(sourceOptions SourceOptions) {

	if o == nil {
		o = &sourceOptions
	}
	if o.EmptyAsNull == nil {
		o.EmptyAsNull = sourceOptions.EmptyAsNull
	}
	if o.Header == nil {
		o.Header = sourceOptions.Header
	}
	if o.Compression == nil {
		o.Compression = sourceOptions.Compression
	}
	if o.NullIf == nil {
		o.NullIf = sourceOptions.NullIf
	}
	if o.FieldsPerRec == nil {
		o.FieldsPerRec = sourceOptions.FieldsPerRec
	}
	if o.JmesPath == nil {
		o.JmesPath = sourceOptions.JmesPath
	}
	if o.Jq == nil {
		o.Jq = sourceOptions.Jq
	}
	if o.Sheet == nil {
		o.Sheet = sourceOptions.Sheet
	}
	if o.Range == nil {
		o.Range = sourceOptions.Range
	}
	if o.ChunkCount == nil {
		o.ChunkCount = sourceOptions.ChunkCount
	}
	if o.ParallelScan == nil {
		o.ParallelScan = sourceOptions.ParallelScan
	}
	if o.DatetimeFormat == "" {
		o.DatetimeFormat = sourceOptions.DatetimeFormat
	}
	if o.SkipBlankLines == nil {
		o.SkipBlankLines = sourceOptions.SkipBlankLines
	}
	if o.SkipLines == nil {
		o.SkipLines = sourceOptions.SkipLines
	}
	if o.Delimiter == "" {
		o.Delimiter = sourceOptions.Delimiter
	}
	if o.Escape == "" {
		o.Escape = sourceOptions.Escape
	}
	if o.Quote == "" {
		o.Quote = sourceOptions.Quote
	}
	if o.MaxDecimals == nil {
		o.MaxDecimals = sourceOptions.MaxDecimals
	}
	if o.Encoding == nil {
		o.Encoding = sourceOptions.Encoding
	}
	if o.Columns == nil {
		o.Columns = sourceOptions.Columns // legacy
	}
	if o.Transforms == nil {
		o.Transforms = sourceOptions.Transforms // legacy
	}

}

func (o *TargetOptions) SetDefaults(targetOptions TargetOptions) {

	if o == nil {
		o = &targetOptions
	}
	if o.Header == nil {
		o.Header = targetOptions.Header
	}
	if o.Compression == nil {
		o.Compression = targetOptions.Compression
	}
	if o.Compression != nil {
		o.Compression = o.Compression.Normalize()
	}

	if o.Format == dbio.FileTypeNone {
		o.Format = targetOptions.Format
	}
	if o.Concurrency == 0 {
		o.Concurrency = targetOptions.Concurrency
	}
	if o.BatchLimit == nil {
		o.BatchLimit = targetOptions.BatchLimit
	}
	if o.BatchMaxDuration == nil {
		o.BatchMaxDuration = targetOptions.BatchMaxDuration
	}
	if o.FileMaxRows == nil {
		o.FileMaxRows = targetOptions.FileMaxRows
	}
	if o.FileMaxBytes == nil {
		o.FileMaxBytes = targetOptions.FileMaxBytes
	}
	if o.UseBulk == nil {
		o.UseBulk = targetOptions.UseBulk
	}
	if o.IgnoreExisting == nil {
		o.IgnoreExisting = targetOptions.IgnoreExisting
	}
	if o.DeleteMissing == nil {
		o.DeleteMissing = targetOptions.DeleteMissing
	}
	if o.PreSQL == nil {
		o.PreSQL = targetOptions.PreSQL
	}
	if o.PostSQL == nil {
		o.PostSQL = targetOptions.PostSQL
	}
	if o.IsolationLevel == nil {
		o.IsolationLevel = targetOptions.IsolationLevel
	}
	if o.MergeStrategy == nil {
		o.MergeStrategy = targetOptions.MergeStrategy
	}
	if o.Maintenance == nil {
		o.Maintenance = targetOptions.Maintenance
	}
	if o.TableTmp == "" {
		o.TableTmp = targetOptions.TableTmp
	}
	if o.TableDDL == nil {
		o.TableDDL = targetOptions.TableDDL
	}
	if o.AdjustColumnType == nil {
		o.AdjustColumnType = targetOptions.AdjustColumnType
	}

	if o.AddNewColumns == nil {
		o.AddNewColumns = targetOptions.AddNewColumns
	}
	if o.DirectInsert == nil {
		o.DirectInsert = targetOptions.DirectInsert
	}
	if o.InsertConcurrency == nil {
		o.InsertConcurrency = targetOptions.InsertConcurrency
	}
	if o.DatetimeFormat == "" {
		o.DatetimeFormat = targetOptions.DatetimeFormat
	}
	if o.Delimiter == "" {
		o.Delimiter = targetOptions.Delimiter
	}
	if o.MaxDecimals == nil {
		o.MaxDecimals = targetOptions.MaxDecimals
	}
	if o.ColumnCasing == nil {
		o.ColumnCasing = targetOptions.ColumnCasing
	}
	if o.ColumnTyping == nil {
		o.ColumnTyping = targetOptions.ColumnTyping
	}
	if o.Encoding == nil {
		o.Encoding = targetOptions.Encoding
	}
	if o.TableKeys == nil {
		o.TableKeys = targetOptions.TableKeys
		if o.TableKeys == nil {
			o.TableKeys = database.TableKeys{}
		}
	}
}

func castKeyArray(keyI any) (key []string) {
	switch keyV := keyI.(type) {
	case nil:
		return []string{}
	case []string:
		if keyV == nil {
			return []string{}
		}
		return append([]string{}, keyV...)
	case string:
		if keyV == "" {
			return []string{}
		}
		return []string{keyV}
	case *string:
		if keyV == nil || *keyV == "" {
			return []string{}
		}
		return []string{*keyV}
	case []any:
		for _, v := range keyV {
			val := cast.ToString(v)
			if val == "" {
				continue
			}
			key = append(key, val)
		}
		return key
	}
	return
}

func cleanConnURL(payload, connURL string) string {
	cleanSource := strings.Split(connURL, "://")[0] + "://"
	payload = strings.ReplaceAll(payload, g.Marshal(connURL), g.Marshal(cleanSource))
	return payload
}

type RunFileType string

const (
	RunFileReplication RunFileType = "replication"
	RunFilePipeline    RunFileType = "pipeline"
)

type RunFile struct {
	Type   RunFileType
	File   g.FileItem
	Body   string
	loaded bool
}

func (rf *RunFile) Load() error {
	content, err := os.ReadFile(rf.File.FullPath)
	if err != nil {
		return g.Error(err, "could not read file: %s", rf.File.RelPath)
	}
	rf.Body = string(content)

	rf.Type = rf.inferFileType()

	return nil
}

func (rf *RunFile) IsValid() (bool, error) {
	if !rf.loaded {
		err := rf.Load()
		if err != nil {
			return false, g.Error(err, "could not load file: %s", rf.File.RelPath)
		}
	}
	return rf.Type != "", nil
}

func (rf *RunFile) hasLinePrefix(prefix string) bool {
	pattern := fmt.Sprintf(`(?m)^\s*%s`, prefix)
	re, err := regexp.Compile(pattern)
	if err != nil {
		return false
	}
	return re.MatchString(rf.Body)
}

func (rf *RunFile) inferFileType() (t RunFileType) {

	if rf.hasLinePrefix("source:") &&
		rf.hasLinePrefix("target:") &&
		rf.hasLinePrefix("streams:") &&
		!rf.hasLinePrefix("steps:") &&
		!rf.hasLinePrefix("routines:") {
		return RunFileReplication
	}

	if rf.hasLinePrefix("steps:") {
		return RunFilePipeline
	}

	return ""
}

type RunFiles []RunFile

func (rfs RunFiles) Order() (ordered RunFiles) {
	ordered = rfs
	return
}
