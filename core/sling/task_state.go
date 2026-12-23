package sling

import (
	"errors"
	"maps"
	"os"
	"path"
	"sync"
	"time"

	"github.com/flarco/g"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

type RuntimeState interface {
	SetStateData(id string, data map[string]any)
	SetStateKeyValue(id, key string, value any)
	SetStoreData(key string, value any, del bool)
	GetStore() map[string]any
	Marshall() string
	TaskExecution() *TaskExecution
	StepExecution() *PipelineStepExecution
}

// ReplicationState is for runtime state
type ReplicationState struct {
	State     map[string]map[string]any `json:"state,omitempty"`
	Store     map[string]any            `json:"store,omitempty"`
	Env       map[string]any            `json:"env,omitempty"`
	Timestamp DateTimeState             `json:"timestamp,omitempty"`
	Execution ExecutionState            `json:"execution,omitempty"`
	Source    ConnState                 `json:"source,omitempty"`
	Target    ConnState                 `json:"target,omitempty"`
	Stream    *StreamState              `json:"stream,omitempty"`
	Object    *ObjectState              `json:"object,omitempty"`
	Runs      map[string]*RunState      `json:"runs,omitempty"`
	Run       *RunState                 `json:"run,omitempty"`

	mu *sync.RWMutex `json:"-" yaml:"-"`
}

func NewReplicationState() *ReplicationState {
	return &ReplicationState{
		mu: &sync.RWMutex{},
	}
}

func (rs *ReplicationState) Lock() {
	rs.lock()
}

func (rs *ReplicationState) Unlock() {
	rs.unlock()
}

func (rs *ReplicationState) lock() {
	if rs.mu == nil {
		rs.mu = &sync.RWMutex{}
	}
	rs.mu.Lock()
}

func (rs *ReplicationState) unlock() { rs.mu.Unlock() }

func (rs *ReplicationState) rlock() {
	if rs.mu == nil {
		rs.mu = &sync.RWMutex{}
	}
	rs.mu.RLock()
}

func (rs *ReplicationState) runlock() { rs.mu.RUnlock() }

// GetStore returns a copy of the store, safe to read without the lock.
func (rs *ReplicationState) GetStore() map[string]any {
	rs.rlock()
	defer rs.runlock()
	return maps.Clone(rs.Store)
}

func (rs *ReplicationState) MergeStore(store map[string]any) {
	rs.lock()
	defer rs.unlock()
	if rs.Store == nil {
		rs.Store = map[string]any{}
	}
	maps.Copy(rs.Store, store)
}

func (rs *ReplicationState) SetStoreData(key string, value any, del bool) {
	rs.lock()
	defer rs.unlock()
	if del {
		delete(rs.Store, key)
	} else {
		rs.Store[key] = value
	}
}

// WritePipelineStore writes the store and the execution totals to the pipeline store file.
// The replication step of the pipeline reads them.
func (rs *ReplicationState) WritePipelineStore() {
	rs.MergeStore(map[string]any{
		"_replication_total_rows":  rs.Execution.TotalRows,
		"_replication_total_bytes": rs.Execution.TotalBytes,
	})
	SetPipelineStoreEnv(rs.GetStore())
}

func (rs *ReplicationState) SetStateData(id string, data map[string]any) {
	rs.lock()
	defer rs.unlock()
	rs.State[id] = data
}

func (rs *ReplicationState) SetStateKeyValue(id, key string, value any) {
	rs.lock()
	defer rs.unlock()
	if rs.State[id] == nil {
		rs.State[id] = map[string]any{}
	}
	rs.State[id][key] = value
}

func (rs *ReplicationState) Marshall() string {
	rs.rlock()
	defer rs.runlock()
	return g.Marshal(rs)
}

func (rs *ReplicationState) TaskExecution() *TaskExecution {
	if rs.Run != nil && rs.Run.Task != nil {
		return rs.Run.Task
	}
	return nil
}

func (rs *ReplicationState) StepExecution() *PipelineStepExecution {
	return nil
}

type DateTimeState struct {
	Timestamp time.Time `json:"timestamp,omitempty"`
	Unix      int64     `json:"unix,omitempty"`
	FileName  string    `json:"file_name,omitempty"`
	Rfc3339   string    `json:"rfc3339,omitempty"`
	Date      string    `json:"date,omitempty"`
	Datetime  string    `json:"datetime,omitempty"`
	YYYY      string    `json:"YYYY,omitempty"`
	YY        string    `json:"YY,omitempty"`
	MMM       string    `json:"MMM,omitempty"`
	MM        string    `json:"MM,omitempty"`
	DD        string    `json:"DD,omitempty"`
	DDD       string    `json:"DDD,omitempty"`
	HH        string    `json:"HH,omitempty"`
}

func (dts *DateTimeState) Update() {
	now := time.Now()
	dts.Timestamp = now
	dts.Unix = now.Unix()
	dts.FileName = now.Format("2006_01_02_150405")
	dts.Rfc3339 = now.Format(time.RFC3339)
	dts.Date = now.Format(time.DateOnly)
	dts.Datetime = now.Format(time.DateTime)
	dts.YYYY = now.Format("2006")
	dts.YY = now.Format("06")
	dts.MMM = now.Format("Jan")
	dts.MM = now.Format("01")
	dts.DD = now.Format("02")
	dts.HH = now.Format("15")
	dts.DDD = now.Format("Mon")
}

type ExecutionState struct {
	ID         string         `json:"id"`
	FilePath   string         `json:"file_path"`
	FileName   string         `json:"file_name"`
	TotalBytes uint64         `json:"total_bytes"`
	TotalRows  uint64         `json:"total_rows"`
	Status     StatusMap      `json:"status"`
	StartTime  *time.Time     `json:"start_time"`
	EndTime    *time.Time     `json:"end_time"`
	Duration   int64          `json:"duration"`
	Error      *string        `json:"error"`
	CLIArgs    map[string]any `json:"cli_args"` // cli input args
}

func (es *ExecutionState) Map() (m map[string]any) {
	if es == nil {
		return nil
	}

	m = map[string]any{}
	g.Unmarshal(g.Marshal(es), &m)
	return m
}

type StatusMap struct {
	Count     int `json:"count"`
	Success   int `json:"success"`
	Running   int `json:"running"`
	Skipped   int `json:"skipped"`
	Cancelled int `json:"cancelled"`
	Warning   int `json:"warning"`
	Error     int `json:"error"`
}

type RunState struct {
	ID         string                  `json:"id,omitempty"`
	Stream     *StreamState            `json:"stream"`
	Object     *ObjectState            `json:"object"`
	TotalBytes uint64                  `json:"total_bytes"`
	TotalRows  uint64                  `json:"total_rows"`
	Status     ExecStatus              `json:"status"`
	StartTime  *time.Time              `json:"start_time"`
	EndTime    *time.Time              `json:"end_time"`
	Duration   int64                   `json:"duration"`
	Error      *string                 `json:"error"`
	IncrValue  any                     `json:"incremental_value,omitempty"`
	Range      string                  `json:"range,omitempty"`
	Config     ReplicationStreamConfig `json:"config"`
	Task       *TaskExecution          `json:"-"`
	Step       *PipelineStepExecution  `json:"-"`
}

type ConnState struct {
	Name      string    `json:"name,omitempty"`
	Type      dbio.Type `json:"type,omitempty"`
	Kind      dbio.Kind `json:"kind,omitempty"`
	Bucket    string    `json:"bucket,omitempty"`
	Container string    `json:"container,omitempty"`
	Database  string    `json:"database,omitempty"`
	Instance  string    `json:"instance,omitempty"`
	Schema    string    `json:"schema,omitempty"`
}

type StreamState struct {
	FileFolder  string `json:"file_folder,omitempty"`
	FileName    string `json:"file_name,omitempty"`
	FileExt     string `json:"file_ext,omitempty"`
	FilePath    string `json:"file_path,omitempty"`
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
	Schema      string `json:"schema,omitempty"`
	SchemaLower string `json:"schema_lower,omitempty"`
	SchemaUpper string `json:"schema_upper,omitempty"`
	Table       string `json:"table,omitempty"`
	TableLower  string `json:"table_lower,omitempty"`
	TableUpper  string `json:"table_upper,omitempty"`
	FullName    string `json:"full_name,omitempty"`
	ID          string `json:"id,omitempty"`
}

type ObjectState struct {
	Schema   string `json:"schema,omitempty"`
	Table    string `json:"table,omitempty"`
	Name     string `json:"name,omitempty"`
	FullName string `json:"full_name,omitempty"`

	TempSchema   string `json:"temp_schema,omitempty"`
	TempTable    string `json:"temp_table,omitempty"`
	TempFullName string `json:"temp_full_name,omitempty"`
}

func (t *TaskExecution) StateSet() {

	if t.Replication != nil && t.Config != nil && t.Context != nil {
		t.Context.Lock()
		defer t.Context.Unlock()

		state, err := t.Replication.RuntimeState()
		if err != nil {
			return
		}

		// threaded streams share the replication state: write it under its lock
		state.lock()

		state.Execution.FilePath = t.Config.Env["SLING_CONFIG_PATH"]
		state.Execution.FileName = path.Base(state.Execution.FilePath)
		state.Execution.CLIArgs = map[string]any{
			`streams`: nil, `select`: nil, `limit`: nil, `range`: nil, `where`: nil}
		if args := os.Getenv("SLING_CLI_ARGS_MAP"); args != "" {
			g.Unmarshal(args, &state.Execution.CLIArgs)
		}

		fMap, _, _ := t.Config.formatMap(false)

		runID := iop.CleanName(t.Replication.Normalize(t.Config.StreamName))
		if id := cast.ToString(fMap["stream_run_id"]); id != "" {
			runID = id
		}

		run := state.Runs[runID]
		if run == nil {
			run = &RunState{
				Status: ExecStatusCreated,
				Stream: &StreamState{},
				Object: &ObjectState{},
			}
		}

		run.ID = runID
		run.Stream.FileFolder = cast.ToString(fMap["stream_file_folder"])
		run.Stream.FileName = cast.ToString(fMap["stream_file_name"])
		run.Stream.FileExt = cast.ToString(fMap["stream_file_ext"])
		run.Stream.FilePath = cast.ToString(fMap["stream_file_path"])
		run.Stream.Name = cast.ToString(fMap["stream_name"])
		run.Stream.Description = cast.ToString(fMap["stream_description"])
		run.Stream.FullName = cast.ToString(fMap["stream_full_name"])
		run.Stream.Schema = cast.ToString(fMap["stream_schema"])
		run.Stream.SchemaLower = cast.ToString(fMap["stream_schema_lower"])
		run.Stream.SchemaUpper = cast.ToString(fMap["stream_schema_upper"])
		run.Stream.Table = cast.ToString(fMap["stream_table"])
		run.Stream.TableLower = cast.ToString(fMap["stream_table_lower"])
		run.Stream.TableUpper = cast.ToString(fMap["stream_table_upper"])
		run.Stream.ID = t.Config.StreamID()

		run.Object.Name = cast.ToString(fMap["object_name"])
		run.Object.FullName = cast.ToString(fMap["object_full_name"])
		run.Object.Schema = cast.ToString(fMap["object_schema"])
		run.Object.Table = cast.ToString(fMap["object_table"])
		run.Object.TempSchema = cast.ToString(fMap["object_temp_schema"])
		run.Object.TempTable = cast.ToString(fMap["object_temp_table"])
		run.Object.TempFullName = cast.ToString(fMap["object_temp_full_name"])

		state.Runs[runID] = run

		state.Stream = run.Stream
		state.Object = run.Object

		st := t.StatusSnapshot()
		bytes, _ := t.GetBytes()
		run.TotalBytes = bytes
		run.TotalRows = t.GetCount()
		run.Status = st.Status
		run.StartTime = st.StartTime
		run.EndTime = st.EndTime
		run.IncrValue = t.Config.IncrementalVal
		run.Range = g.PtrVal(g.PtrVal(t.Config.Source.Options).Range)
		run.Config = g.PtrVal(t.Config.ReplicationStream)
		run.Config.Hooks = HookMap{} // no nested values
		if run.StartTime != nil {
			if run.EndTime != nil {
				run.Duration = cast.ToInt64(run.EndTime.Sub(g.PtrVal(run.StartTime)).Seconds())
			} else {
				run.Duration = cast.ToInt64(time.Since(g.PtrVal(run.StartTime)).Seconds())
			}
		}
		run.Task = t

		if st.Err != nil {
			run.Error = g.Ptr(st.Err.Error())
		}

		// aggregate statuses, rows and bytes
		errGroup := g.ErrorGroup{}
		state.Execution.Status = StatusMap{}
		state.Execution.TotalBytes = 0
		state.Execution.TotalRows = 0

		for _, run := range state.Runs {
			state.Execution.TotalBytes = state.Execution.TotalBytes + run.TotalBytes
			state.Execution.TotalRows = state.Execution.TotalRows + run.TotalRows

			switch run.Status {
			case ExecStatusSuccess:
				state.Execution.Status.Success++
			case ExecStatusError:
				state.Execution.Status.Error++
			case ExecStatusWarning:
				state.Execution.Status.Warning++
			case ExecStatusSkipped:
				state.Execution.Status.Skipped++
			case ExecStatusRunning:
				state.Execution.Status.Running++
			}
			state.Execution.Status.Count++

			if run.Error != nil {
				errGroup.Add(errors.New(*run.Error)) // no caller stack, this runs for each failed run
			}
		}

		// determine if ended
		if state.Execution.Status.Count == (state.Execution.Status.Success+state.Execution.Status.Error+state.Execution.Status.Warning+state.Execution.Status.Skipped) && state.Execution.Status.Running == 0 {
			state.Execution.EndTime = g.Ptr(time.Now())
			state.Execution.Duration = state.Execution.EndTime.Unix() - state.Execution.StartTime.Unix()
		} else {
			state.Execution.Duration = time.Now().Unix() - state.Execution.StartTime.Unix()
		}

		if err := errGroup.Err(); err != nil {
			state.Execution.Error = g.Ptr(err.Error())
		}

		// look for new_status override
		if val, ok := t.Context.Map.Get("new_status"); ok {
			run.Status = val.(ExecStatus)
		}

		// set as active run
		state.Run = run
		state.unlock()

		// set log details
		t.setLogDetails()

		// write runtime state file if finished
		if env.IsThreadChild && st.Status.IsFinished() {
			stateFile := env.RuntimeFilePath(t.Config.StreamName)
			if err := os.WriteFile(stateFile, []byte(state.Marshall()), 0755); err != nil {
				g.Warn("could not write runtime state file (%s): %s", stateFile, err.Error())
			}
		}
	}

	StoreSet(t)
}
