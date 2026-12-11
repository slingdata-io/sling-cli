package sling

import (
	"context"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	_ "net/http/pprof"

	"github.com/slingdata-io/sling-cli/core"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/api"
	"github.com/slingdata-io/sling-cli/core/dbio/connection"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

var (
	start time.Time
)

var deleteMissing func(*TaskExecution, database.Connection, database.Connection) error = func(_ *TaskExecution, _, _ database.Connection) error {
	g.Warn("use the official release of sling-cli to use delete_missing")
	return nil
}

// Execute runs a Sling task.
// This may be a file/db to file/db transfer
func (t *TaskExecution) Execute() error {

	done := make(chan struct{})
	now := time.Now()
	t.StartTime = &now
	t.lastIncrement = now

	if t.Context == nil {
		t.Context = g.NewContext(context.Background())
	}

	// get stats of process at beginning
	t.ProcStatsStart = g.GetProcStats(os.Getpid())

	// set defaults
	t.Config.SetDefault()

	// stream hooks need a replication state (e.g. legacy pre_sql / post_sql hooks)
	if rs := t.Config.ReplicationStream; t.Replication == nil && rs != nil &&
		len(rs.Hooks.Pre)+len(rs.Hooks.Post)+len(rs.Hooks.PreMerge)+len(rs.Hooks.PostMerge) > 0 {
		t.Replication = &ReplicationConfig{
			Source: t.Config.Source.Conn,
			Target: t.Config.Target.Conn,
			Env:    g.CastToMapAny(t.Config.Env),
		}
	}

	// print for debugging
	g.Trace("using Config:\n%s", g.Pretty(t.Config))
	env.SetTelVal("stage", "2 - task-execution")

	if StoreSet != nil {
		// the ticker must exit before Execute returns. A late StateSet
		// would read the state while the next stream is set up.
		tickerStop := make(chan struct{})
		tickerExited := make(chan struct{})
		defer func() {
			close(tickerStop)
			<-tickerExited
		}()

		ticker5s := time.NewTicker(5 * time.Second)
		go func() {
			defer close(tickerExited)
			defer ticker5s.Stop()
			for {
				select {
				case <-tickerStop:
					return
				case <-t.Context.Ctx.Done():
					return
				case <-ticker5s.C:
					t.StateSet()
				}
			}
		}()
	}

	// using newStatus to not signal that the run is done
	// especially when we have post-hooks. Set t.Status at the end.
	var newStatus ExecStatus

	go func() {
		defer close(done)
		defer t.PBar.Finish()

		// recover from panic
		defer func() {
			if r := recover(); r != nil {
				t.setErr(g.Error("panic occurred! %#v\n%s", r, string(debug.Stack())))
			}
		}()

		if args := os.Getenv("SLING_CLI_ARGS"); args != "" {
			t.AppendOutput(&g.LogLine{Level: 9, Text: " -- args: " + args})
		}

		t.setStatus(ExecStatusRunning)

		if t.Err != nil {
			return
		}

		// update into store
		t.StateSet()

		g.Debug("Sling version: %s (%s %s)", core.Version, runtime.GOOS, runtime.GOARCH)
		g.DebugLow("type is %s", t.Type)
		g.Debug("using: %s", g.Marshal(g.M("mode", t.Config.Mode, "columns", t.Config.Target.Columns, "transforms", t.Config.Transforms, "select", t.Config.Source.Select)))
		g.Debug("using source options: %s", g.Marshal(t.Config.Source.Options))
		g.Debug("using target options: %s", g.Marshal(t.Config.Target.Options))

		// pre-hooks
		if t.setErr(t.ExecuteHooks(HookStagePre)); t.Err != nil {
			return
		} else if t.skipStream {
			t.SetProgress("skipping stream")
			newStatus = ExecStatusSkipped
			return
		}

		switch t.Type {
		case DbSQL:
			t.setErr(t.runDbSQL())
		case FileToDB:
			t.setErr(t.runFileToDB())
		case DbToDb:
			t.setErr(t.runDbToDb())
		case DbToFile:
			t.setErr(t.runDbToFile())
		case FileToFile:
			t.setErr(t.runFileToFile())
		case ApiToDB:
			t.setErr(t.runApiToDb())
		case ApiToFile:
			t.setErr(t.runApiToFile())
		default:
			t.SetProgress("task execution configuration is invalid")
			t.setErr(g.Error("Cannot Execute. Task Type is not specified"))
		}

		// warn constrains
		if df := t.Df(); df != nil {
			for _, col := range df.Columns {
				if c := col.Constraint; c != nil && c.FailCnt > 0 {
					g.Warn("column '%s' had %d constraint failures (%s) ", col.Name, c.FailCnt, c.Expression)
					newStatus = ExecStatusWarning // set as warning status
				}
			}
		}

		// warn infinity dates that the target cannot keep
		if t.Err == nil {
			if hint := t.infinityHint(); hint != "" {
				g.Warn("%s", hint)
				newStatus = ExecStatusWarning
			}
		}
	}()

	select {
	case <-done:
		t.Cleanup()
	case <-t.Context.Ctx.Done():
		// let the writer stop first, so cleanup does not drop a temp table
		// that is still in use. Clean up anyway if the writer hangs.
		select {
		case <-done:
			t.Cleanup()
		case <-time.After(5 * time.Second):
			go t.Cleanup()
		}

		// an error from the writer after the cancel is a result of the cancel
		if t.Err != nil {
			g.Debug("error after interrupt: %s", t.Err.Error())
		}
		newStatus = ExecStatusTerminated
		t.setErr(g.Error("Execution interrupted"))
	}

	if t.Err == nil {
		if newStatus == ExecStatusWarning {
			t.SetProgress("execution succeeded (with warnings)")
		} else {
			t.SetProgress("execution succeeded")
			newStatus = ExecStatusSuccess
		}
	} else {

		// check for timeout
		if isTimeoutDeadlinePassed(t.Context) {
			t.SetProgress("execution failed (timed-out)")
			newStatus = ExecStatusTimedOut
		} else if newStatus != ExecStatusTerminated {
			t.SetProgress("execution failed")
			newStatus = ExecStatusError
		}
		if df := t.Df(); df != nil {
			if err := df.Context.Err(); err != nil && err.Error() != t.Err.Error() {
				eG := g.ErrorGroup{}
				eG.Add(err)
				eG.Add(t.Err)
				t.setErr(g.Error(eG.Err()))
			} else {
				t.setErr(g.Error(t.Err))
			}
		} else {
			t.setErr(g.Error(t.Err))
		}
	}

	if t.Err != nil && newStatus != ExecStatusTerminated {
		if hint := t.infinityHint(); hint != "" {
			t.setErr(appendErrHint(t.Err, hint))
		}
	}

	now2 := time.Now()
	t.setEndTime(now2)

	// since t.Status is still "running", let's use the context.Map for real status
	t.Context.Map.Set("new_status", newStatus)
	defer t.Context.Map.Remove("new_status") // clean up

	// update into store
	t.StateSet()

	// post-hooks
	if hookErr := t.ExecuteHooks(HookStagePost); hookErr != nil {
		if t.Err == nil {
			t.setErr(hookErr)
			newStatus = ExecStatusError
		}
	}

	t.setStatus(newStatus)

	return t.Err
}

// appendErrHint adds the hint to the root text of the error. Error(),
// Debug() and ErrMsgSimple() of the result all show it.
func appendErrHint(err error, hint string) error {
	if E, ok := err.(*g.ErrType); ok {
		cp := *E
		cp.Err = E.Err + "\n\n" + hint
		return &cp
	}
	return g.Error(err.Error() + "\n\n" + hint)
}

// isTimeoutDeadlinePassed reports whether SLING_TIMEOUT was configured and has elapsed.
// Returns false when no deadline was set or when it has not yet been reached.
func isTimeoutDeadlinePassed(c *g.Context) bool {
	if c == nil {
		return false
	}
	deadline, ok := c.Map.Get("timeout-deadline")
	return ok && cast.ToInt64(deadline) <= (time.Now().Unix()+1)
}

func (t *TaskExecution) ExecuteHooks(stage HookStage) (err error) {
	if t.Config == nil || t.Config.ReplicationStream == nil {
		return nil
	}

	hooks, err := t.Replication.ParseStreamHook(stage, t.Config.ReplicationStream)
	if err != nil {
		return g.Error(err, "could not parse hooks")
	} else if len(hooks) > 0 {
		if err = hooks.Execute(); err != nil {
			return g.Error(err, "error executing %s hooks", stage)
		}
	}

	return nil
}

func (t *TaskExecution) getSrcApiConn(ctx context.Context) (conn *api.APIConnection, err error) {

	// use cached connection so that we re-use the queues
	conn, err = t.Config.SrcConn.AsAPIContext(ctx, connection.AsConnOptions{UseCache: true})
	if err != nil {
		err = g.Error(err, "Could not initialize source connection")
		return
	}

	// set replication store. The API gets a copy, mergeApiStore writes it back.
	state, err := t.Replication.RuntimeState()
	if err != nil {
		g.Warn("could not get replication store to put into API context: " + err.Error())
	} else {
		conn.SetReplicationStore(state.GetStore())
	}

	if err := conn.Authenticate(); err != nil {
		return nil, g.Error(err, "could not authenticate")
	}

	return conn, nil
}

func (t *TaskExecution) getSrcDBConn(ctx context.Context) (conn database.Connection, err error) {

	// sets metadata
	metadata := t.setGetMetadata()

	options := t.getSourceOptionsMap()
	options["METADATA"] = g.Marshal(metadata)

	// merge options
	opt := connection.AsConnOptions{UseCache: t.isUsingPool(), Extra: options}
	conn, err = t.Config.SrcConn.AsDatabaseContext(ctx, opt)
	if err != nil {
		err = g.Error(err, "Could not initialize source connection")
		return
	}

	err = conn.Connect()
	if err != nil {
		err = g.Error(err, "Could not connect to source connection")
		return
	}

	// set read_only if sqlite / duckdb since it's a source
	if g.In(conn.GetType(), dbio.TypeDbSQLite, dbio.TypeDbD1, dbio.TypeDbDuckDb, dbio.TypeDbMotherDuck) {
		conn.SetProp("read_only", "true")
	}

	return
}

func (t *TaskExecution) getTgtDBConn(ctx context.Context) (conn database.Connection, err error) {

	options := g.M()
	err = g.Unmarshal(g.Marshal(t.Config.Target.Options), &options)
	if err != nil {
		g.Warn("could not unmarshal target options: %w", err)
	}

	// merge options
	opt := connection.AsConnOptions{UseCache: t.isUsingPool(), Extra: options}
	tgtConn := &t.Config.TgtConn
	if limit, ok := t.Config.duckLakeInliningDefault(); ok {
		if t.isUsingPool() {
			// the pool key is the connection hash, and an open session keeps its
			// first ATTACH: a copy with the limit in its data gets its own key
			tgtConn = tgtConn.Copy()
			tgtConn.Data["data_inlining_limit"] = limit
		} else {
			options["data_inlining_limit"] = limit
		}
	}
	conn, err = tgtConn.AsDatabaseContext(ctx, opt)
	if err != nil {
		err = g.Error(err, "Could not initialize target connection")
		return
	}

	if tgtConn != &t.Config.TgtConn {
		t.Config.TgtConn.Database = conn // keep the original closable
	}

	err = conn.Connect()
	if err != nil {
		err = g.Error(err, "Could not connect to target connection")
		return
	}

	// set bulk
	if val := t.Config.Target.Options.UseBulk; val != nil && !*val {
		conn.SetProp("use_bulk", "false")
		conn.SetProp("allow_bulk_import", "false")
	}
	return
}

func (t *TaskExecution) runDbSQL() (err error) {

	start = time.Now()

	t.SetProgress("connecting to target database (%s)", t.Config.TgtConn.Type)
	tgtConn, err := t.getTgtDBConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize target connection")
		return
	}

	if !t.isUsingPool() {
		defer tgtConn.Close()
	}

	t.SetProgress("executing sql on target database")
	result, err := tgtConn.Exec(t.Config.Target.Object)
	if err != nil {
		err = g.Error(err, "Could not complete sql execution on %s (%s)", t.Config.TgtConn.Info().Name, tgtConn.GetType())
		return
	}

	rowAffCnt, err := result.RowsAffected()
	if err == nil {
		t.SetProgress("%d rows affected", rowAffCnt)
	}

	return
}

func (t *TaskExecution) runDbToFile() (err error) {

	start = time.Now()

	t.SetProgress("connecting to source database (%s)", t.Config.SrcConn.Type)
	srcConn, err := t.getSrcDBConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize source connection")
		return
	}

	if !t.isUsingPool() {
		t.AddCleanupTaskLast(func() { srcConn.Close() })
	}

	if t.isIncrementalStateWithUpdateKey() {
		if err = getIncrementalValueViaState(t, srcConn.GetType()); err != nil {
			err = g.Error(err, "Could not get incremental value")
			return err
		}
		t.Context.Map.Set("incremental_value", t.Config.IncrementalValStr)
	} else if t.isIncrementalWithUpdateKey() {
		return g.Error("Please use the SLING_STATE environment variable for writing to files incrementally")
	}

	if !t.isUsingPool() {
		defer srcConn.Close()
	}

	// arrow lane: a parquet or arrow file target takes the records as they are
	if err = t.setArrowLane(arrowLaneSource{conn: srcConn}, nil); err != nil {
		return err
	}

	t.SetProgress("reading from source database")
	defer t.Cleanup()
	df, err := t.ReadFromDB(t.Config, srcConn)
	t.setDf(df)
	if err != nil {
		err = g.Error(err, "Could not ReadFromDB")
		return
	}
	defer t.df.Close()

	if t.isIncrementalStateWithUpdateKey() {
		if err = t.checkIncrementalFileUpdateKey(df); err != nil {
			return err
		}
	}

	if t.Config.Options.StdOut {
		t.SetProgress("writing to target stream (stdout)")
	} else {
		t.SetProgress("writing to target file system (%s)", t.Config.TgtConn.Type)
	}
	cnt, err := t.WriteToFile(t.Config, t.df)
	if err != nil {
		err = g.Error(err, "Could not WriteToFile")
		return
	}

	t.SetProgress("wrote %d rows [%s r/s] to %s", cnt, getRate(cnt), t.getTargetObjectValue())

	if err = t.df.Err(); err != nil {
		err = g.Error(err, "Error running runDbToFile")
	}

	if cnt > 0 && t.hasStateWithUpdateKey() {
		if err = setIncrementalValueViaState(t); err != nil {
			err = g.Error(err, "Could not set incremental value")
			return err
		}
	}

	return

}

// checkIncrementalFileUpdateKey checks that the update key can set the partition
// state, before the run writes a file.
func (t *TaskExecution) checkIncrementalFileUpdateKey(df *iop.Dataflow) error {
	if !t.Config.TgtConn.Type.IsFile() {
		return nil
	}
	col := df.Columns.GetColumn(t.Config.Source.UpdateKey)
	if col == nil || !(col.Type.IsDatetime() || col.Type.IsDate()) {
		return g.Error("incremental/update column must be timestamp or date for writing to files")
	}
	return nil
}

func (t *TaskExecution) runFileToDB() (err error) {

	start = time.Now()

	t.SetProgress("connecting to target database (%s)", t.Config.TgtConn.Type)
	tgtConn, err := t.getTgtDBConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize target connection")
		return
	}

	if !t.isUsingPool() {
		t.AddCleanupTaskLast(func() { tgtConn.Close() })
	}

	// check if table exists by getting target columns
	// only pull if ignore_existing is specified (don't need columns yet otherwise)
	if t.Config.IgnoreExisting() {
		if cols, _ := pullTargetTableColumns(t.Config, tgtConn, false); len(cols) > 0 {
			g.Debug("not writing since table exists at %s (ignore_existing=true)", t.Config.Target.Object)
			return nil
		}
	}

	if t.Config.IsFileStreamWithStateAndParts() {
		if err = getIncrementalValueViaState(t, t.Config.SrcConn.Type); err != nil {
			err = g.Error(err, "Could not get incremental value")
			return err
		}
		t.Context.Map.Set("incremental_value", t.Config.IncrementalValStr)
	} else if t.isIncrementalWithUpdateKey() && !t.Config.IsIncrementalWithRange() {
		if t.Config.Source.UpdateKey == "." {
			t.Config.Source.UpdateKey = env.ReservedFields.LoadedAt
		}
		t.SetProgress("getting checkpoint value (%s)", t.Config.Source.UpdateKey)

		if err = getIncrementalValueViaDB(t.Config, tgtConn, dbio.TypeDbDuckDb); err != nil {
			err = g.Error(err, "Could not get incremental value")
			return err
		}
		t.Context.Map.Set("incremental_value", t.Config.IncrementalValStr)
	}

	if t.Config.Options.StdIn && t.Config.SrcConn.Type.IsUnknown() {
		t.SetProgress("reading from stream (stdin)")
	} else {
		t.SetProgress("reading from source file system (%s)", t.Config.SrcConn.Type)
	}
	df, err := t.ReadFromFile(t.Config, tgtConn)
	t.setDf(df)
	if err != nil {
		if strings.Contains(err.Error(), "Provided 0 files") {
			if t.isIncrementalWithUpdateKey() && t.Config.HasIncrementalVal() && !t.Config.IsFileStreamWithStateAndParts() {
				t.SetProgress("no new files found since latest timestamp (%s)", time.Unix(cast.ToInt64(t.Config.IncrementalValStr), 0))
			} else {
				t.SetProgress("no files found")
			}
			return nil
		} else if len(t.df.Streams) == 1 && t.df.Streams[0].IsClosed() {
			return nil
		}
		err = g.Error(err, "could not read from file")
		return
	}
	defer t.df.Close()

	t.SetProgress("writing to target database [mode: %s]", t.Config.Mode)
	defer t.Cleanup()
	cnt, err := t.WriteToDb(t.Config, t.df, tgtConn)
	if err != nil {
		err = g.Error(err, "could not write to database")
		return
	}

	elapsed := int(time.Since(start).Seconds())
	t.SetProgress("inserted %d rows into %s in %d secs [%s r/s]", cnt, t.getTargetObjectValue(), elapsed, getRate(cnt))

	if cnt > 0 && t.Config.IsFileStreamWithStateAndParts() {
		if err = setIncrementalValueViaState(t); err != nil {
			err = g.Error(err, "Could not set incremental value")
			return err
		}
	}

	// if delete missing is specified
	if t.Config.Target.Options.DeleteMissing != nil {
		g.Warn("`delete_missing` is only supported for database-to-database run types.")
	}

	return
}

// mergeApiStore writes the store of the API connection back to the replication state.
func (t *TaskExecution) mergeApiStore(conn *api.APIConnection) {
	if state, err := t.Replication.RuntimeState(); err == nil {
		state.MergeStore(conn.GetReplicationStore())
	}
}

func (t *TaskExecution) runApiToDb() (err error) {

	start = time.Now()

	t.SetProgress("connecting to target database (%s)", t.Config.TgtConn.Type)
	tgtConn, err := t.getTgtDBConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize target connection")
		return
	}

	if !t.isUsingPool() {
		t.AddCleanupTaskLast(func() { tgtConn.Close() })
	}

	t.SetProgress("connecting to source api (%s)", t.Config.SrcConn.Type)

	srcConn, err := t.getSrcApiConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize source connection")
		return
	}
	defer t.mergeApiStore(srcConn)

	if t.Config.Mode == IncrementalMode {
		syncState := map[string]any{}
		if os.Getenv("SLING_STATE") == "" {
			// try to use the update key, fetch the max value database side
			syncKey, updateKey, err := srcConn.GetSyncUpdateKey(t.Config.StreamName)
			if err != nil {
				return g.Error(err, "cannot get sync/update key for incremental run")
			} else if syncKey != "" && updateKey != "" {
				if t.Config.Source.UpdateKey == "" {
					t.Config.Source.UpdateKey = updateKey
				}
				if err = getIncrementalValueViaDB(t.Config, tgtConn, dbio.TypeDbDuckDb); err != nil {
					err = g.Error(err, "Could not get incremental value")
					return err
				}

				// set sync key/value
				if t.Config.IncrementalVal != nil {
					value := g.CastToString(t.Config.IncrementalVal)
					g.Debug("fetched incremental value from DB, setting sync value for key `%s` => %s", syncKey, value)
					syncState[syncKey] = value
				}
			} else {
				if syncKey != "" && len(srcConn.State.Store) == 0 && !t.hasRange() {
					// warn if no store/range is provided
					g.Warn("Please use the SLING_STATE environment variable for incremental mode with APIs")
				}
				goto skipGetState
			}
		} else {
			if err = getIncrementalValueViaState(t, t.Config.SrcConn.Type); err != nil {
				err = g.Error(err, "Could not get incremental value")
				return err
			}

			if t.Config.IncrementalVal != nil {
				err = g.Unmarshal(cast.ToString(t.Config.IncrementalVal), &syncState)
				if err != nil {
					err = g.Error(err, "Could not parse sync state value")
					return err
				}
			}
		}

		if err = srcConn.PutSyncedState(t.Config.StreamName, syncState); err != nil {
			err = g.Error(err, "Could not put API sync state value")
			return err
		}
	}
skipGetState:

	df, err := t.ReadFromApi(t.Config, srcConn)
	t.setDf(df)
	if err != nil {
		err = g.Error(err, "Could not ReadFromApi")
		return
	} else if len(t.df.Columns) == 1 && t.df.Columns[0].Name == "_sling_queue_only" {
		t.SetProgress("%d items pushed to queue", t.df.Count())
		return
	}
	defer t.df.Close()

	t.SetProgress("writing to target database [mode: %s]", t.Config.Mode)
	defer t.Cleanup()
	cnt, err := t.WriteToDb(t.Config, t.df, tgtConn)
	if err != nil {
		err = g.Error(err, "could not write to database")
		return
	}

	elapsed := int(time.Since(start).Seconds())
	if len(t.df.Columns) > 0 {
		t.SetProgress("inserted %d rows into %s in %d secs [%s r/s]", cnt, t.getTargetObjectValue(), elapsed, getRate(cnt))
	} else {
		t.SetProgress("inserted %d rows in %d secs [%s r/s]", cnt, elapsed, getRate(cnt))
	}

	syncState, err := srcConn.GetSyncedState(t.Config.StreamName)
	if err != nil {
		err = g.Error(err, "could not get state to sync")
		return
	}

	if cnt > 0 && len(syncState) > 0 {
		// sync state if we're truncating/full-refreshing
		if t.isIncrementalState() || t.isFullRefreshWithState() || t.isTruncateWithState() {
			// if t.isIncrementalState() {
			syncStatePayload := g.Marshal(syncState)
			t.Context.Map.Set("sync_state_payload", syncStatePayload)
			if err = setIncrementalValueViaState(t); err != nil {
				err = g.Error(err, "Could not set sync state")
				return err
			}
		}
	}

	// if delete missing is specified
	if t.Config.Target.Options.DeleteMissing != nil {
		g.Warn("`delete_missing` is only supported for database-to-database run types.")
	}

	return
}

func (t *TaskExecution) runApiToFile() (err error) {

	start = time.Now()
	t.SetProgress("connecting to source api (%s)", strings.ToLower(t.Config.SrcConn.Name))

	srcConn, err := t.getSrcApiConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize source connection")
		return
	}
	defer t.mergeApiStore(srcConn)

	if t.Config.Mode == IncrementalMode {
		if os.Getenv("SLING_STATE") == "" {
			if len(srcConn.State.Store) == 0 && !t.hasRange() {
				// warn if no store/range is provided
				g.Warn("Please use the SLING_STATE environment variable for incremental mode with APIs")
			}
			goto skipGetState
		}
		if err = getIncrementalValueViaState(t, t.Config.SrcConn.Type); err != nil {
			err = g.Error(err, "Could not get incremental value")
			return err
		}

		var syncState map[string]any
		if t.Config.IncrementalVal != nil {
			err = g.Unmarshal(cast.ToString(t.Config.IncrementalVal), &syncState)
			if err != nil {
				err = g.Error(err, "Could not parse sync state value")
				return err
			}
		}

		if err = srcConn.PutSyncedState(t.Config.StreamName, syncState); err != nil {
			err = g.Error(err, "Could not put API sync state value")
			return err
		}
	}
skipGetState:

	df, err := t.ReadFromApi(t.Config, srcConn)
	t.setDf(df)
	if err != nil {
		err = g.Error(err, "Could not ReadFromApi")
		return
	} else if len(t.df.Columns) == 1 && t.df.Columns[0].Name == "_sling_queue_only" {
		t.SetProgress("%d items pushed to queue", t.df.Count())
		return
	}
	defer t.df.Close()

	if t.Config.Options.StdOut {
		t.SetProgress("writing to target stream (stdout)")
	} else {
		t.SetProgress("writing to target file system (%s)", t.Config.TgtConn.Type)
	}
	defer t.Cleanup()
	cnt, err := t.WriteToFile(t.Config, t.df)
	if err != nil {
		err = g.Error(err, "Could not WriteToFile")
		return
	}

	elapsed := int(time.Since(start).Seconds())
	t.SetProgress("wrote %d rows to %s in %d secs [%s r/s]", cnt, t.getTargetObjectValue(), elapsed, getRate(cnt))

	if t.df.Err() != nil {
		err = g.Error(t.df.Err(), "Error in runApiToFile")
	}

	syncState, err := srcConn.GetSyncedState(t.Config.StreamName)
	if err != nil {
		err = g.Error(err, "could not get state to sync")
		return
	}

	if cnt > 0 && len(syncState) > 0 && t.isIncrementalState() {
		syncStatePayload := g.Marshal(syncState)
		t.Context.Map.Set("sync_state_payload", syncStatePayload)
		if err = setIncrementalValueViaState(t); err != nil {
			err = g.Error(err, "Could not set sync state")
			return err
		}
	}

	return
}

func (t *TaskExecution) runFileToFile() (err error) {

	start = time.Now()

	if t.Config.Options.StdIn && t.Config.SrcConn.Type.IsUnknown() {
		t.SetProgress("reading from stream (stdin)")
	} else {
		t.SetProgress("reading from source file system (%s)", t.Config.SrcConn.Type)
	}
	df, err := t.ReadFromFile(t.Config, nil)
	t.setDf(df)
	if err != nil {
		if strings.Contains(err.Error(), "Provided 0 files") {
			if t.isIncrementalWithUpdateKey() && t.Config.HasIncrementalVal() {
				t.SetProgress("no new files found since latest timestamp (%s)", time.Unix(cast.ToInt64(t.Config.IncrementalValStr), 0))
			} else {
				t.SetProgress("no files found")
			}
			return nil
		} else if len(t.df.Streams) == 1 && t.df.Streams[0].IsClosed() {
			return nil
		}
		err = g.Error(err, "Could not ReadFromFile")
		return
	}
	defer t.df.Close()

	if t.Config.Options.StdOut {
		t.SetProgress("writing to target stream (stdout)")
	} else {
		t.SetProgress("writing to target file system (%s)", t.Config.TgtConn.Type)
	}
	defer t.Cleanup()
	cnt, err := t.WriteToFile(t.Config, t.df)
	if err != nil {
		err = g.Error(err, "Could not WriteToFile")
		return
	}

	elapsed := int(time.Since(start).Seconds())
	t.SetProgress("wrote %d rows to %s in %d secs [%s r/s]", cnt, t.getTargetObjectValue(), elapsed, getRate(cnt))

	if t.df.Err() != nil {
		err = g.Error(t.df.Err(), "Error in runFileToFile")
	}
	return
}

func (t *TaskExecution) runDbToDb() (err error) {
	start = time.Now()
	if t.Config.Mode == Mode("") {
		t.Config.Mode = FullRefreshMode
	}

	// CDC mode has its own execution path
	if t.Config.Mode == ChangeCaptureMode || t.isFullRefreshCDC() {
		return executeCDC(t)
	}

	// Initiate connections
	t.SetProgress("connecting to source database (%s)", t.Config.SrcConn.Type)
	srcConn, err := t.getSrcDBConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize source connection")
		return
	}

	t.SetProgress("connecting to target database (%s)", t.Config.TgtConn.Type)
	tgtConn, err := t.getTgtDBConn(t.Context.Ctx)
	if err != nil {
		err = g.Error(err, "Could not initialize target connection")
		return
	}

	if !t.isUsingPool() {
		t.AddCleanupTaskLast(func() { srcConn.Close() })
		t.AddCleanupTaskLast(func() { tgtConn.Close() })
	}

	// check if table exists by getting target columns
	if cols, _ := pullTargetTableColumns(t.Config, tgtConn, false); len(cols) > 0 {
		if t.Config.IgnoreExisting() {
			g.Debug("not writing since table exists at %s (ignore_existing=true)", t.Config.Target.Object)
			return nil
		}
	}

	// arrow lane: decide before the read, so the stream mode never changes
	// after it starts (D26)
	if err = t.setArrowLane(arrowLaneSource{conn: srcConn}, tgtConn); err != nil {
		return err
	}

	// get watermark
	if t.isIncrementalStateWithUpdateKey() {
		if err = getIncrementalValueViaState(t, srcConn.GetType()); err != nil {
			err = g.Error(err, "Could not get incremental value")
			return err
		}
		t.Context.Map.Set("incremental_value", t.Config.IncrementalValStr)
	} else if t.isIncrementalWithUpdateKey() && !t.Config.IsIncrementalWithRange() {
		t.SetProgress("getting checkpoint value (%s)", t.Config.Source.UpdateKey)
		if err = getIncrementalValueViaDB(t.Config, tgtConn, srcConn.GetType()); err != nil {
			err = g.Error(err, "Could not get incremental value")
			return err
		}
		t.Context.Map.Set("incremental_value", t.Config.IncrementalValStr)
	}

	t.SetProgress("reading from source database")
	df, err := t.ReadFromDB(t.Config, srcConn)
	t.setDf(df)
	if err != nil {
		err = g.Error(err, "Could not ReadFromDB")
		return
	}
	defer t.df.Close()

	// to DirectLoad if possible
	if t.df.FsURL != "" {
		data := g.M("url", t.df.FsURL)
		for k, v := range srcConn.Props() {
			data[k] = v
		}
		t.Config.Source.Data["SOURCE_FILE"] = g.M("data", data)
	}

	t.SetProgress("writing to target database [mode: %s]", t.Config.Mode)
	defer t.Cleanup()
	cnt, err := t.WriteToDb(t.Config, t.df, tgtConn)
	if err != nil {
		err = g.Error(err, "Could not WriteToDb")
		return
	}

	bytesStr := ""
	if val := t.GetBytesString(); val != "" {
		bytesStr = "[" + val + "]"
	}
	elapsed := int(time.Since(start).Seconds())
	t.SetProgress("inserted %d rows into %s in %d secs [%s r/s] %s", cnt, t.getTargetObjectValue(), elapsed, getRate(cnt), bytesStr)

	if t.df.Err() != nil {
		err = g.Error(t.df.Err(), "Error running runDbToDb")
	}

	if cnt > 0 && t.hasStateWithUpdateKey() {
		if err = setIncrementalValueViaState(t); err != nil {
			err = g.Error(err, "Could not set incremental value")
			return err
		}
	}

	// if delete missing is specified with incremental mode
	if t.Config.Target.Options.GetDeleteMissingConfig() != nil {
		if g.In(t.Config.Mode, IncrementalMode) && len(t.Config.Source.PrimaryKey()) > 0 {
			if err = deleteMissing(t, srcConn, tgtConn); err != nil {
				err = g.Error(err, "could not delete missing records")
			}
		} else {
			g.Warn("must set mode to incremental with a primary-key to use `delete_missing`")
		}
	}

	return
}
