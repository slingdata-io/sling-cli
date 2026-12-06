package store

import (
	"database/sql/driver"
	"maps"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/flarco/g"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/slingdata-io/sling-cli/core"
	"github.com/slingdata-io/sling-cli/core/dbio/connection"
	"github.com/slingdata-io/sling-cli/core/sling"
	"github.com/spf13/cast"
)

var Store = cmap.New[*Execution]()

// execMu serializes the update and the sync of a shared *Execution
var execMu sync.Mutex

func init() {

	sling.StoreSet = func(val any) error {
		switch v := val.(type) {
		case *sling.TaskExecution:
			StoreSetReplicationExec(v)
		case *sling.Pipeline:
			StoreSetPipelineExec(v)
		case *sling.PipelineStepExecution:
			StoreSetPipelineExec(v.Pipeline)
		case *BuildStatus:
			StoreSetBuildExec(v)
		case *BuildModelStatus:
			StoreSetBuildModelExec(v)
		}
		return nil
	}
}

var syncStatus = func(val any) {}

// Execution is a task execute in the store. PK = exec_id + stream_id
type Execution struct {
	// ID auto-increments
	ID int64 `json:"id,omitempty" gorm:"primaryKey"`

	ExecID string `json:"exec_id,omitempty" gorm:"index"`

	// StreamID represents the stream inside the replication that is running.
	// Is an MD5 construct:`md5(Source, Target, Stream, Object)`.
	StreamID string `json:"stream_id,omitempty" sql:"not null" gorm:"index"`

	// ConfigMD5 points to config table. not null
	TaskMD5        string `json:"task_md5,omitempty" sql:"not null" gorm:"index"`
	ReplicationMD5 string `json:"replication_md5,omitempty" sql:"not null" gorm:"index"`

	Status    sling.ExecStatus `json:"status,omitempty" gorm:"index"`
	Err       *string          `json:"error,omitempty"`
	StartTime *time.Time       `json:"start_time,omitempty" gorm:"index"`
	EndTime   *time.Time       `json:"end_time,omitempty" gorm:"index"`
	Bytes     uint64           `json:"bytes,omitempty"`
	ExitCode  int              `json:"exit_code,omitempty"`
	Output    string           `json:"output,omitempty" sql:"default ''"`
	Rows      uint64           `json:"rows,omitempty"`
	Pid       int              `json:"pid,omitempty"`
	Version   string           `json:"version,omitempty"`

	// ProjectID represents the project or the repository.
	// If .git exists, grab first commit with `git rev-list --max-parents=0 HEAD`.
	// if not, use md5 of path of folder. Can be `null` if using task.
	ProjectID *string `json:"project_id,omitempty" gorm:"index"`

	// FilePath represents the path to a file.
	// We would need this to refer back to the same file, even if
	// the contents change. So this should just be the relative path
	// of the replication.yaml or task.yaml from the root of the project.
	// If Ad-hoc from CLI flags, let it be `null`.
	FilePath *string `json:"file_path,omitempty" gorm:"index"`

	// WorkPath is where the sling process ran from
	WorkPath *string `json:"work_path,omitempty"`

	CreatedDt time.Time `json:"created_dt,omitempty" gorm:"autoCreateTime"`
	UpdatedDt time.Time `json:"updated_dt,omitempty" gorm:"autoUpdateTime"`

	Task        *Task        `json:"task,omitempty" gorm:"-"`
	Replication *Replication `json:"replication,omitempty" gorm:"-"`

	TaskExec *sling.TaskExecution `json:"-" gorm:"-"`
}

type Task struct {
	ProjectID *string `json:"project_id,omitempty" gorm:"index"`

	// MD5 is MD5 of Config json string
	MD5 string `json:"md5" gorm:"primaryKey"`

	Type sling.JobType `json:"type"  gorm:"index"`

	Config sling.Config `json:"config"`

	CreatedDt time.Time `json:"created_dt" gorm:"autoCreateTime"`
	UpdatedDt time.Time `json:"updated_dt" gorm:"autoUpdateTime"`
}

// Scan scan value into Jsonb, implements sql.Scanner interface
func (t *Task) Scan(value interface{}) error {
	return g.JSONScanner(t, value)
}

// Value return json value, implement driver.Valuer interface
func (t Task) Value() (driver.Value, error) {
	return g.JSONValuer(t, "{}")
}

type Replication struct {
	Name string `json:"name"  gorm:"index"`

	ProjectID *string `json:"project_id,omitempty" gorm:"index"`

	// MD5 is MD5 of Config json string
	MD5 string `json:"md5" gorm:"primaryKey"`

	Type sling.JobType `json:"type"  gorm:"index"`

	Config string `json:"config"` // Original config

	ID *string `json:"id"  gorm:"index"`

	CreatedDt time.Time `json:"created_dt" gorm:"autoCreateTime"`
	UpdatedDt time.Time `json:"updated_dt" gorm:"autoUpdateTime"`
}

// Scan scan value into Jsonb, implements sql.Scanner interface
func (r *Replication) Scan(value interface{}) error {
	return g.JSONScanner(r, value)
}

// Value return json value, implement driver.Valuer interface
func (r Replication) Value() (driver.Value, error) {
	return g.JSONValuer(r, "{}")
}

// Store saves the task into the local sqlite
func ToExecutionObject(t *sling.TaskExecution) *Execution {

	bytes, _ := t.GetBytes()

	st := t.StatusSnapshot()
	exec := Execution{
		ExecID:    t.ExecID,
		StreamID:  t.Config.StreamID(),
		Status:    st.Status,
		StartTime: st.StartTime,
		EndTime:   st.EndTime,
		Bytes:     bytes,
		Rows:      t.GetCount(),
		ProjectID: g.String(t.Config.Env["SLING_PROJECT_ID"]),
		FilePath:  g.String(t.Config.Env["SLING_CONFIG_PATH"]),
		WorkPath:  g.String(t.Config.Env["SLING_WORK_PATH"]),
		Pid:       os.Getpid(),
		Version:   core.Version,
		TaskExec:  t,
	}

	if st.Err != nil {
		err, ok := st.Err.(*g.ErrType)
		if ok {
			exec.Err = g.String(err.Debug())
		} else {
			exec.Err = g.String(st.Err.Error())
		}
	}

	if fileName := os.Getenv("SLING_FILE_NAME"); fileName != "" {
		exec.FilePath = g.String(fileName)
	} else if t.Replication != nil && t.Replication.Env["SLING_CONFIG_PATH"] != nil {
		exec.FilePath = g.String(cast.ToString(t.Replication.Env["SLING_CONFIG_PATH"]))
	}

	exec.Task, exec.Replication = ToConfigObject(t)
	exec.TaskMD5 = exec.Task.MD5

	if exec.Replication != nil {
		exec.ReplicationMD5 = exec.Replication.MD5
	}

	return &exec
}

func ToConfigObject(t *sling.TaskExecution) (task *Task, replication *Replication) {
	if t.Config == nil {
		return
	}

	task = &Task{
		Type:   t.Type,
		Config: *t.Config,
	}

	projID := t.Config.Env["SLING_PROJECT_ID"]
	if projID != "" {
		task.ProjectID = g.String(projID)
	}

	if t.Replication != nil {
		replication = &Replication{
			Name:   t.Config.Env["SLING_CONFIG_PATH"],
			Type:   t.Type,
			MD5:    t.Replication.MD5(),
			Config: t.Replication.OriginalCfg(),
		}
		if id := os.Getenv("SLING_REPLICATION_ID"); id != "" {
			replication.ID = g.String(id)
		}

		if projID != "" {
			replication.ProjectID = g.String(projID)
		}
	}

	// clean up
	if strings.Contains(task.Config.Source.Conn, "://") {
		task.Config.Source.Conn = strings.Split(task.Config.Source.Conn, "://")[0] + "://"
	}

	if strings.Contains(task.Config.Target.Conn, "://") {
		task.Config.Target.Conn = strings.Split(task.Config.Target.Conn, "://")[0] + "://"
	}

	task.Config.Source.Data = nil
	task.Config.Target.Data = nil

	task.Config.SrcConn = connection.Connection{}
	task.Config.TgtConn = connection.Connection{}

	task.Config.Prepared = false

	// own copy: the Env map is shared with the running task
	task.Config.Env = maps.Clone(t.Config.Env)
	delete(task.Config.Env, "SLING_PROJECT_ID")
	delete(task.Config.Env, "SLING_CONFIG_PATH")
	delete(task.Config.Env, "SLING_WORK_PATH")

	// set md5
	task.MD5 = t.Config.MD5()

	return
}

// Store saves the task into the local sqlite
func StoreSetReplicationExec(t *sling.TaskExecution) {
	e := ToExecutionObject(t)
	key := g.F("%s-%s", e.ExecID, e.StreamID)

	execMu.Lock()
	defer execMu.Unlock()
	exec, ok := Store.Get(key)
	if ok {
		exec.StartTime = e.StartTime
		exec.EndTime = e.EndTime
		exec.Status = e.Status
		exec.Err = e.Err
		exec.Bytes = e.Bytes
		exec.Rows = e.Rows
		exec.Replication = e.Replication
		exec.Task = e.Task
	} else {
		exec = e
	}

	// set in memory store
	Store.Set(key, exec)

	// sync status
	syncStatus(exec)
}

func StoreSetPipelineExec(pl *sling.Pipeline) {
	syncStatus(pl)
}

// BuildStatus is the parent-level build run payload
type BuildStatus struct {
	ProjectID    *string          `json:"project_id,omitempty"`
	JobID        string           `json:"job_id,omitempty"`
	ExecID       string           `json:"exec_id,omitempty"`
	FileName     *string          `json:"file_name"`
	Target       string           `json:"target,omitempty"`
	Select       []string         `json:"select,omitempty"`
	Exclude      []string         `json:"exclude,omitempty"`
	FullRefresh  bool             `json:"full_refresh,omitempty"`
	Status       sling.ExecStatus `json:"status,omitempty"`
	Error        *string          `json:"error,omitempty"`
	ExitCode     int              `json:"exit_code,omitempty"`
	Version      string           `json:"version,omitempty"`
	ModelCount   int              `json:"model_count"`
	OkCount      int              `json:"ok_count"`
	FailedCount  int              `json:"failed_count"`
	SkippedCount int              `json:"skipped_count"`
	Rows         uint64           `json:"rows,omitempty"`
	Bytes        uint64           `json:"bytes,omitempty"`
	Tries        int              `json:"tries,omitempty"`
	NewLines     g.LogLines       `json:"new_lines,omitempty"`

	TimeNs       int64          `json:"time_ns,omitempty"`
	StartTimeNs  *int64         `json:"start_time_ns,omitempty"`
	EndTimeNs    *int64         `json:"end_time_ns,omitempty"`
	TelemetryMap map[string]any `json:"telemetry_map,omitempty"`
	Hostname     string         `json:"hostname,omitempty"`
	AgentID      string         `json:"agent_id,omitempty"`
	TryNumber    int            `json:"try_number,omitempty"`
}

// BuildModelStatus is the per-model/seed/test payload.
type BuildModelStatus struct {
	ProjectID  *string          `json:"project_id,omitempty"`
	JobID      string           `json:"job_id,omitempty"`
	ExecID     string           `json:"exec_id,omitempty"`
	FileName   *string          `json:"file_name"`
	Target     string           `json:"target,omitempty"`
	ModelName  string           `json:"model_name"`
	NodeType   string           `json:"node_type,omitempty"`
	ObjectName string           `json:"object_name,omitempty"`
	Mode       string           `json:"mode,omitempty"`
	Status     sling.ExecStatus `json:"status,omitempty"`
	Error      *string          `json:"error,omitempty"`
	Rows       uint64           `json:"rows,omitempty"`
	Bytes      uint64           `json:"bytes,omitempty"`
	Order      int              `json:"order,omitempty"`
	Tries      int              `json:"tries,omitempty"`
	NewLines   g.LogLines       `json:"new_lines,omitempty"`

	TimeNs       int64          `json:"time_ns,omitempty"`
	StartTimeNs  *int64         `json:"start_time_ns,omitempty"`
	EndTimeNs    *int64         `json:"end_time_ns,omitempty"`
	TelemetryMap map[string]any `json:"telemetry_map,omitempty"`
	Hostname     string         `json:"hostname,omitempty"`
	AgentID      string         `json:"agent_id,omitempty"`
	TryNumber    int            `json:"try_number,omitempty"`
}

func StoreSetBuildExec(bs *BuildStatus) {
	syncStatus(bs)
}

func StoreSetBuildModelExec(ms *BuildModelStatus) {
	syncStatus(ms)
}
