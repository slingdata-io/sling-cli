package sling

import (
	"time"

	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/spf13/cast"
	"gopkg.in/yaml.v3"
)

type HookType string
type HookKind string
type OnFailType string

const (
	HookKindHook HookKind = "hook"
	HookKindStep HookKind = "step"
)

const (
	OnFailAbort OnFailType = "abort"
	OnFailError OnFailType = "error"
	OnFailWarn  OnFailType = "warn"
	OnFailSkip  OnFailType = "skip" // skip the stream
	OnFailQuiet OnFailType = "quiet"
	OnFailBreak OnFailType = "break" // break the hook
	OnFailRetry OnFailType = "retry"
	OnFailDefer OnFailType = "defer" // defer failure (in groups)
)

var HookRunReplication func(string, *Config, ...string) error

// HookRunBuild runs a sling build project from a pipeline step or replication hook.
// Registered by the build package (avoids import cycle: build imports sling).
// Returns a state map (results, counts, path, target) for state.<step_id>.
var HookRunBuild func(path string, opts HookBuildRunOptions) (map[string]any, error)

// HookBuildRunOptions are options passed from a type: build step into HookRunBuild.
type HookBuildRunOptions struct {
	Target      string
	Select      []string
	Exclude     []string
	Vars        map[string]any
	FailFast    bool
	FullRefresh bool
	Threads     int
	Schema      string
	Prod        bool
	NoSeeds     bool
	Range       string
	Recursive   bool
	Test        bool
	Compile     bool
	List        bool
}

type Hook interface {
	Type() HookType
	ID() string
	Context() *g.Context
	SetExtra(map[string]any)
	SetContext(*g.Context)
	Stage() HookStage
	Status() ExecStatus
	Execute() error
	PayloadMap() map[string]any
	ExecuteOnDone(error) (OnFailType, error)
}

type Hooks []Hook

type HookMap struct {
	Start     []any `json:"start,omitempty" yaml:"start,omitempty"`
	End       []any `json:"end,omitempty" yaml:"end,omitempty"`
	Pre       []any `json:"pre,omitempty" yaml:"pre,omitempty"`
	Post      []any `json:"post,omitempty" yaml:"post,omitempty"`
	PreMerge  []any `json:"pre_merge,omitempty" yaml:"pre_merge,omitempty"`
	PostMerge []any `json:"post_merge,omitempty" yaml:"post_merge,omitempty"`

	// modifiers: "+stage" prepends to and "stage+" appends to the default hooks
	PrePrepend       []any `json:"+pre,omitempty" yaml:"+pre,omitempty"`
	PreAppend        []any `json:"pre+,omitempty" yaml:"pre+,omitempty"`
	PostPrepend      []any `json:"+post,omitempty" yaml:"+post,omitempty"`
	PostAppend       []any `json:"post+,omitempty" yaml:"post+,omitempty"`
	PreMergePrepend  []any `json:"+pre_merge,omitempty" yaml:"+pre_merge,omitempty"`
	PreMergeAppend   []any `json:"pre_merge+,omitempty" yaml:"pre_merge+,omitempty"`
	PostMergePrepend []any `json:"+post_merge,omitempty" yaml:"+post_merge,omitempty"`
	PostMergeAppend  []any `json:"post_merge+,omitempty" yaml:"post_merge+,omitempty"`
}

func (hm HookMap) IsEmpty() bool {
	return len(hm.Start)+len(hm.End)+len(hm.Pre)+len(hm.Post)+len(hm.PreMerge)+len(hm.PostMerge) == 0
}

// WithDefaults resolves stream hooks against the default hooks, one stage at a time.
// A stage set on the stream replaces the default stage. Modifier hooks go
// before ("+stage") or after ("stage+") the stream or default stage.
func (hm HookMap) WithDefaults(defaults HookMap) HookMap {
	resolve := func(own, prepend, appended, def []any) []any {
		base := lo.Ternary(len(own) > 0, own, def)
		if len(prepend)+len(appended) == 0 {
			return base
		}
		out := make([]any, 0, len(prepend)+len(base)+len(appended))
		out = append(out, prepend...)
		out = append(out, base...)
		return append(out, appended...)
	}

	return HookMap{
		Start:     hm.Start,
		End:       hm.End,
		Pre:       resolve(hm.Pre, hm.PrePrepend, hm.PreAppend, defaults.Pre),
		Post:      resolve(hm.Post, hm.PostPrepend, hm.PostAppend, defaults.Post),
		PreMerge:  resolve(hm.PreMerge, hm.PreMergePrepend, hm.PreMergeAppend, defaults.PreMerge),
		PostMerge: resolve(hm.PostMerge, hm.PostMergePrepend, hm.PostMergeAppend, defaults.PostMerge),
	}
}

type ParseOptions struct {
	stage    HookStage
	kind     HookKind
	index    int
	state    RuntimeState
	md5      string
	context  *g.Context
	yamlNode *yaml.Node
}

type HookStage string

const (
	HookStagePre       HookStage = "pre"
	HookStagePost      HookStage = "post"
	HookStagePreMerge  HookStage = "pre_merge"
	HookStagePostMerge HookStage = "post_merge"
	HookStageStart     HookStage = "start"
	HookStageEnd       HookStage = "end"
)

var ParseHook = func(any, ParseOptions) (Hook, error) {
	return nil, g.Error("please use the official sling-cli release for using hooks and pipelines")
}

// newLegacySQLHook makes the query hook for target_options pre_sql / post_sql (key).
var newLegacySQLHook = func(conn, sql, key string) (map[string]any, error) {
	return nil, g.Error("please use the official sling-cli release for using pre_sql / post_sql")
}

// NewParseOptions creates ParseOption
func NewParseOptions(stage HookStage, kind HookKind, index int, state RuntimeState, ctx *g.Context) ParseOptions {
	return ParseOptions{
		stage:   stage,
		kind:    kind,
		index:   index,
		state:   state,
		context: ctx,
	}
}

func (hs Hooks) Execute() (err error) {
	idHookMap := map[string]int{}
	for i, step := range hs {
		idHookMap[step.ID()] = i
	}

	for i := 0; i < len(hs); i++ {
		hook := hs[i]

		if !g.In(hook.Type(), "log") {
			g.Debug(`executing hook "%s" (type: %s)`, hook.ID(), hook.Type())
		}

	retry:
		hookErr := hook.Execute()
		onFail, err := hook.ExecuteOnDone(hookErr)

		if err != nil {
			retried, _ := hook.Context().Map.Get("retried")
			if onFail == "retry" && !cast.ToBool(retried) {
				hook.Context().Map.Set("retried", true) // only retry once
				g.Debug(`retrying hook "%s" (type: %s)`, hook.ID(), hook.Type())
				time.Sleep(5 * time.Second)
				goto retry
			}
			return g.Error(err, "error executing hook")
		} else if br, _ := hook.Context().Map.Get("break"); br == true {
			break
		}

		// check for goto
		if gotoID := hook.PayloadMap()["goto"]; gotoID != nil {
			if gotoIndex, ok := idHookMap[cast.ToString(gotoID)]; ok {
				i = gotoIndex - 1 // -1 because i++ will increment it
			} else {
				g.Warn("did not find hook ID (%s) for goto", gotoID)
			}
		}
	}
	return nil
}

// ValidatePythonRequirement checks one package of a python step. The python
// step sets it. Without the python step, it accepts all packages.
var ValidatePythonRequirement = func(string) error { return nil }
