package env

import (
	"os"
	"strings"
	"sync"
)

// frozenPythonSettings holds SLING_PYTHON_SETTINGS at process start. A later
// os.Setenv (pipeline env, set step, env file) cannot change it.
var frozenPythonSettings = os.Getenv("SLING_PYTHON_SETTINGS")

// FrozenPythonSettings returns the value of SLING_PYTHON_SETTINGS at process start.
func FrozenPythonSettings() string { return frozenPythonSettings }

// SetFrozenPythonSettingsForTest sets the frozen value. It returns the restore function.
func SetFrozenPythonSettingsForTest(v string) func() {
	old := frozenPythonSettings
	frozenPythonSettings = v
	return func() { frozenPythonSettings = old }
}

// childEnvDrop and childEnvDropPrefix list the platform secrets that a child
// process must not see. This is a defensive list. The license and project
// tokens of the user stay, so that a nested `sling` command keeps working.
var childEnvDrop = []string{"SLING_AGENT_KEY", "SLING_RUNNER_KEY", "SLING_POOL_UNIT_TOKEN", "SLING_OAUTH_FILE", "SLING_PLATFORM_ENCRYPTION_KEY"}
var childEnvDropPrefix = []string{"CONTROL_", "SLING_POOL_", "MASTER_"}

func isChildEnvDropped(key string) bool {
	for _, name := range childEnvDrop {
		if key == name {
			return true
		}
	}
	for _, prefix := range childEnvDropPrefix {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

// ChildEnv returns the environment of a child process: the current environment
// without platform secrets, plus extra. SLING_PYTHON_SETTINGS is the frozen value.
func ChildEnv(extra map[string]string) map[string]string {
	childEnv := map[string]string{}
	for _, kv := range os.Environ() {
		if key, val, ok := strings.Cut(kv, "="); ok && key != "" && !isChildEnvDropped(key) {
			childEnv[key] = val
		}
	}
	for key, val := range extra {
		if !isChildEnvDropped(key) {
			childEnv[key] = val
		}
	}
	if frozenPythonSettings != "" {
		childEnv["SLING_PYTHON_SETTINGS"] = frozenPythonSettings
	} else {
		delete(childEnv, "SLING_PYTHON_SETTINGS")
	}
	return childEnv
}

// liveChildProcs holds the running child processes. Some of them (e.g. the
// duckdb sidecar) are not in sling's process group, so the CLI must kill them
// itself on exit.
var liveChildProcs = &childProcs{procs: map[*os.Process]struct{}{}}

type childProcs struct {
	mu    sync.Mutex
	procs map[*os.Process]struct{}
}

func (cp *childProcs) add(p *os.Process) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.procs[p] = struct{}{}
}

func (cp *childProcs) remove(p *os.Process) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	delete(cp.procs, p)
}

func (cp *childProcs) killAll() {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	for p := range cp.procs {
		p.Kill() // an exited process returns an error, which is fine
		delete(cp.procs, p)
	}
}

// AddChildProc registers a child process, so KillChildProcs can stop it.
// Call RemoveChildProc when the process ends.
func AddChildProc(p *os.Process) {
	if p != nil {
		liveChildProcs.add(p)
	}
}

// RemoveChildProc unregisters a child process.
func RemoveChildProc(p *os.Process) {
	if p != nil {
		liveChildProcs.remove(p)
	}
}

// KillChildProcs kills all registered child processes. Call it before the process exits.
func KillChildProcs() {
	liveChildProcs.killAll()
}
