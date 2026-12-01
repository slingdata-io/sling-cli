package sling

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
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

const (
	PythonSettingsEnvKey = "SLING_PYTHON_SETTINGS"
	DefaultPythonVersion = "3.12"
	MaxPythonPackages    = 100

	maxPythonRequirementLen = 200
	maxPythonExtraIndexURLs = 10
	maxPythonMinAgeDays     = 365
)

// PythonPolicyMode sets how the package list applies. Empty means open.
type PythonPolicyMode string

const (
	PythonPolicyOpen  PythonPolicyMode = "open"
	PythonPolicyBlock PythonPolicyMode = "block"
	PythonPolicyAllow PythonPolicyMode = "allow"
)

type PythonPackagePolicy struct {
	Mode PythonPolicyMode `json:"mode,omitempty" yaml:"mode,omitempty"`
	List []string         `json:"list,omitempty" yaml:"list,omitempty"`
}

// PythonSettings are the project settings for the python step.
// The platform sends them in SLING_PYTHON_SETTINGS.
type PythonSettings struct {
	Version           string              `json:"version,omitempty" yaml:"version,omitempty"`
	Packages          []string            `json:"packages,omitempty" yaml:"packages,omitempty"`
	IndexURL          string              `json:"index_url,omitempty" yaml:"index_url,omitempty"`
	ExtraIndexURLs    []string            `json:"extra_index_urls,omitempty" yaml:"extra_index_urls,omitempty"`
	Policy            PythonPackagePolicy `json:"policy" yaml:"policy"`
	WheelsOnly        bool                `json:"wheels_only,omitempty" yaml:"wheels_only,omitempty"`
	MinPackageAgeDays int                 `json:"min_package_age_days,omitempty" yaml:"min_package_age_days,omitempty"`
}

// PythonRequirement is a parsed PEP 508 requirement (no URLs, paths or VCS).
type PythonRequirement struct {
	Raw       string
	Name      string
	Extras    []string
	Specifier string
	Marker    string
}

// PythonRequirementError is a requirement that fails the validator.
// Line is 0 when the input is not part of a list.
type PythonRequirementError struct {
	Line   int
	Input  string
	Reason string
}

func (e *PythonRequirementError) Error() string {
	input := e.Input
	if len(input) > 100 {
		input = input[:100] + "..."
	}
	if e.Line > 0 {
		return fmt.Sprintf("line %d: %q: %s", e.Line, input, e.Reason)
	}
	return fmt.Sprintf("%q: %s", input, e.Reason)
}

var (
	pyNameRe          = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$`)
	pySpecRe          = regexp.MustCompile(`^(===|~=|==|!=|<=|>=|<|>)\s*(.+)$`)
	pyVersionRe       = regexp.MustCompile(`(?i)^v?(?:\d+!)?(\d+(?:\.\d+)*)(?:(?:a|b|rc)\d+)?(?:\.post\d+)?(?:\.dev\d+)?(?:\+[a-z0-9]+(?:\.[a-z0-9]+)*)?$`)
	pyDriveRe         = regexp.MustCompile(`^[A-Za-z]:`)
	pyNormalizeRe     = regexp.MustCompile(`[-_.]+`)
	pyPythonVersionRe = regexp.MustCompile(`^3\.\d{1,2}(\.\d{1,2})?$`)
	pyMarkerStringRe  = regexp.MustCompile(`^[A-Za-z0-9 ._+-]*$`)
	pyCommentRe       = regexp.MustCompile(`\s#`)

	pyVersionOps  = []string{"~=", "==", "!=", "<=", ">=", "<", ">", "==="}
	pyMarkerVars  = []string{"python_version", "python_full_version", "os_name", "sys_platform", "platform_release", "platform_system", "platform_version", "platform_machine", "platform_python_implementation", "implementation_name", "implementation_version", "extra"}
	pyVCSPrefixes = []string{"git+", "hg+", "svn+", "bzr+"}
	pyArchiveExts = []string{".whl", ".tar.gz", ".tgz", ".zip"}
)

// NormalizePythonName normalizes a package name (PEP 503).
func NormalizePythonName(name string) string {
	return pyNormalizeRe.ReplaceAllString(strings.ToLower(name), "-")
}

func (r PythonRequirement) NormalizedName() string { return NormalizePythonName(r.Name) }

// String returns the canonical form, for `uv --with`.
func (r PythonRequirement) String() string {
	var b strings.Builder
	b.WriteString(r.Name)
	if len(r.Extras) > 0 {
		b.WriteString("[" + strings.Join(r.Extras, ",") + "]")
	}
	b.WriteString(r.Specifier)
	if r.Marker != "" {
		b.WriteString("; " + r.Marker)
	}
	return b.String()
}

// ParsePythonRequirement validates one requirement. The error is a *PythonRequirementError.
func ParsePythonRequirement(s string) (PythonRequirement, error) {
	raw := strings.TrimSpace(s)
	fail := func(format string, a ...any) (PythonRequirement, error) {
		return PythonRequirement{}, &PythonRequirementError{Input: raw, Reason: fmt.Sprintf(format, a...)}
	}

	if raw == "" {
		return fail("empty requirement")
	} else if len([]rune(raw)) > maxPythonRequirementLen {
		return fail("requirement is longer than %d characters", maxPythonRequirementLen)
	}

	lower := strings.ToLower(raw)
	switch {
	case strings.HasPrefix(raw, "-"):
		return fail("option lines are not allowed")
	case slices.ContainsFunc(pyVCSPrefixes, func(p string) bool { return strings.HasPrefix(lower, p) }):
		return fail("VCS references are not allowed")
	case strings.Contains(raw, "@"): // before URLs, so "foo @ https://x" is a direct reference
		return fail("direct references are not allowed")
	case strings.Contains(raw, "://"):
		return fail("URLs are not allowed")
	case strings.ContainsAny(raw[:1], "./~\\"), pyDriveRe.MatchString(raw),
		slices.ContainsFunc(pyArchiveExts, func(e string) bool { return strings.HasSuffix(lower, e) }):
		return fail("paths and archives are not allowed")
	}
	allowed := func(r rune) bool {
		return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune(" ._-+[],<>=!~*;'\"()", r)
	}
	if i := strings.IndexFunc(raw, func(r rune) bool { return !allowed(r) }); i >= 0 {
		r, _ := utf8.DecodeRuneInString(raw[i:])
		return fail("character %q is not allowed", r)
	}
	if strings.Count(raw, ";") > 1 {
		return fail("character %q is not allowed", ';')
	}

	body, marker, hasMarker := strings.Cut(raw, ";")
	body, marker = strings.TrimSpace(body), strings.TrimSpace(marker)

	req := PythonRequirement{Raw: raw}
	rest := ""
	if i := strings.IndexAny(body, " [(<>=!~,"); i >= 0 {
		req.Name, rest = body[:i], strings.TrimSpace(body[i:])
	} else {
		req.Name = body
	}
	if !pyNameRe.MatchString(req.Name) {
		return fail("invalid package name %q", req.Name)
	}

	if strings.HasPrefix(rest, "[") {
		end := strings.Index(rest, "]")
		if end < 0 {
			return fail("invalid extra %q", rest[1:])
		}
		if inner := strings.TrimSpace(rest[1:end]); inner != "" {
			for _, extra := range strings.Split(inner, ",") {
				extra = strings.TrimSpace(extra)
				if !pyNameRe.MatchString(extra) {
					return fail("invalid extra %q", extra)
				}
				req.Extras = append(req.Extras, extra)
			}
		}
		rest = strings.TrimSpace(rest[end+1:])
	}

	if strings.HasPrefix(rest, "(") {
		if !strings.HasSuffix(rest, ")") {
			return fail("invalid version specifier %q", rest)
		}
		rest = strings.TrimSpace(rest[1 : len(rest)-1])
	}
	if rest != "" {
		specs := []string{}
		for _, part := range strings.Split(rest, ",") {
			part = strings.TrimSpace(part)
			m := pySpecRe.FindStringSubmatch(part)
			if m == nil || !validPythonVersion(m[1], strings.TrimSpace(m[2])) {
				return fail("invalid version specifier %q", part)
			}
			specs = append(specs, m[1]+strings.TrimSpace(m[2]))
		}
		req.Specifier = strings.Join(specs, ",")
	}

	if hasMarker {
		if err := (&markerParser{}).parse(marker); err != nil {
			return fail("invalid marker: %s", err.Error())
		}
		req.Marker = marker
	}
	return req, nil
}

// validPythonVersion checks the version of one specifier (PEP 440 public version).
func validPythonVersion(op, v string) bool {
	if op == "===" {
		return v != "" && !strings.ContainsAny(v, " ,;")
	}
	wildcard := strings.HasSuffix(v, ".*")
	if wildcard {
		if op != "==" && op != "!=" {
			return false
		}
		v = strings.TrimSuffix(v, ".*")
	}
	m := pyVersionRe.FindStringSubmatch(v)
	switch {
	case m == nil:
		return false
	case wildcard && strings.Contains(v, "+"):
		return false
	case op == "~=" && strings.Count(m[1], ".") < 1:
		return false
	}
	return true
}

// markerParser checks the syntax of a PEP 508 environment marker.
type markerParser struct {
	toks []string
	pos  int
}

func (p *markerParser) parse(marker string) (err error) {
	if marker == "" {
		return fmt.Errorf("empty marker")
	}
	if p.toks, err = tokenizeMarker(marker); err != nil {
		return err
	}
	if err = p.or(); err != nil {
		return err
	}
	if p.pos < len(p.toks) {
		return fmt.Errorf("unexpected token %q", p.toks[p.pos])
	}
	return nil
}

func tokenizeMarker(s string) (toks []string, err error) {
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == ' ':
			i++
		case c == '(' || c == ')':
			toks = append(toks, string(c))
			i++
		case c == '\'' || c == '"':
			end := strings.IndexByte(s[i+1:], c)
			if end < 0 {
				return nil, fmt.Errorf("unterminated string")
			}
			if !pyMarkerStringRe.MatchString(s[i+1 : i+1+end]) {
				return nil, fmt.Errorf("invalid string %s", s[i:i+end+2])
			}
			toks = append(toks, s[i:i+end+2])
			i += end + 2
		case strings.IndexByte("<>=!~", c) >= 0:
			j := i
			for j < len(s) && strings.IndexByte("<>=!~", s[j]) >= 0 {
				j++
			}
			if !slices.Contains(pyVersionOps, s[i:j]) {
				return nil, fmt.Errorf("invalid operator %q", s[i:j])
			}
			toks = append(toks, s[i:j])
			i = j
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			j := i
			for j < len(s) && (s[j] == '_' || s[j] >= 'a' && s[j] <= 'z' || s[j] >= 'A' && s[j] <= 'Z' || s[j] >= '0' && s[j] <= '9') {
				j++
			}
			toks = append(toks, s[i:j])
			i = j
		default:
			return nil, fmt.Errorf("unexpected character %q", c)
		}
	}
	return toks, nil
}

func (p *markerParser) peek() string {
	if p.pos < len(p.toks) {
		return p.toks[p.pos]
	}
	return ""
}

func (p *markerParser) next() (string, error) {
	if p.pos >= len(p.toks) {
		return "", fmt.Errorf("unexpected end of marker")
	}
	p.pos++
	return p.toks[p.pos-1], nil
}

func (p *markerParser) or() error {
	if err := p.and(); err != nil {
		return err
	}
	for p.peek() == "or" {
		p.pos++
		if err := p.and(); err != nil {
			return err
		}
	}
	return nil
}

func (p *markerParser) and() error {
	if err := p.atom(); err != nil {
		return err
	}
	for p.peek() == "and" {
		p.pos++
		if err := p.atom(); err != nil {
			return err
		}
	}
	return nil
}

func (p *markerParser) atom() error {
	if p.peek() == "(" {
		p.pos++
		if err := p.or(); err != nil {
			return err
		}
		if tok, err := p.next(); err != nil || tok != ")" {
			if err == nil {
				err = fmt.Errorf("unexpected token %q", tok)
			}
			return err
		}
		return nil
	}
	if err := p.value(); err != nil {
		return err
	}
	op, err := p.next()
	if err != nil {
		return err
	}
	switch {
	case op == "not":
		if in, err := p.next(); err != nil || in != "in" {
			return lo.Ternary(err != nil, err, fmt.Errorf("unexpected token %q", in))
		}
	case op != "in" && !slices.Contains(pyVersionOps, op):
		return fmt.Errorf("unexpected token %q", op)
	}
	return p.value()
}

func (p *markerParser) value() error {
	tok, err := p.next()
	switch {
	case err != nil:
		return err
	case strings.HasPrefix(tok, "'") || strings.HasPrefix(tok, `"`), slices.Contains(pyMarkerVars, tok):
		return nil
	case tok[0] == '_' || tok[0] >= 'a' && tok[0] <= 'z' || tok[0] >= 'A' && tok[0] <= 'Z':
		return fmt.Errorf("unknown variable %q", tok)
	}
	return fmt.Errorf("unexpected token %q", tok)
}

type pythonEntry struct {
	line int
	text string
}

// parsePythonEntries parses the entries, rejects duplicates and applies the cap.
func parsePythonEntries(entries []pythonEntry) ([]PythonRequirement, error) {
	reqs := make([]PythonRequirement, 0, len(entries))
	seen := map[string]bool{}
	for _, e := range entries {
		if len(reqs) >= MaxPythonPackages {
			return nil, &PythonRequirementError{Line: e.line, Input: strings.TrimSpace(e.text), Reason: fmt.Sprintf("too many packages (max %d)", MaxPythonPackages)}
		}
		req, err := ParsePythonRequirement(e.text)
		if err != nil {
			err.(*PythonRequirementError).Line = e.line
			return nil, err
		}
		if name := req.NormalizedName(); seen[name] {
			return nil, &PythonRequirementError{Line: e.line, Input: req.Raw, Reason: fmt.Sprintf("duplicate package %q", name)}
		} else {
			seen[name] = true
		}
		reqs = append(reqs, req)
	}
	return reqs, nil
}

// ParsePythonRequirementLines parses a requirements text. It skips blank
// lines and comments. The line numbers in errors are the lines of the text.
func ParsePythonRequirementLines(text string) ([]PythonRequirement, error) {
	entries := []pythonEntry{}
	for i, line := range strings.Split(text, "\n") {
		if loc := pyCommentRe.FindStringIndex(line); loc != nil {
			line = line[:loc[0]]
		}
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			entries = append(entries, pythonEntry{line: i + 1, text: line})
		}
	}
	return parsePythonEntries(entries)
}

// parsePythonPackages parses a list of requirements. The line is the position in the list.
func parsePythonPackages(items []string) ([]PythonRequirement, error) {
	entries := make([]pythonEntry, len(items))
	for i, item := range items {
		entries[i] = pythonEntry{line: i + 1, text: item}
	}
	return parsePythonEntries(entries)
}

func (p PythonPackagePolicy) Validate() error {
	switch p.Mode {
	case "", PythonPolicyOpen, PythonPolicyBlock, PythonPolicyAllow:
	default:
		return fmt.Errorf("invalid policy mode %q", p.Mode)
	}
	for _, name := range p.List {
		if !pyNameRe.MatchString(name) {
			return fmt.Errorf("policy list entry %q is not a package name", name)
		}
	}
	return nil
}

// Check returns an error that names the first package that the policy rejects.
func (p PythonPackagePolicy) Check(reqs ...PythonRequirement) error {
	listed := map[string]bool{}
	for _, name := range p.List {
		listed[NormalizePythonName(name)] = true
	}
	for _, req := range reqs {
		switch p.Mode {
		case PythonPolicyBlock:
			if listed[req.NormalizedName()] {
				return fmt.Errorf("package %q is blocked", req.Name)
			}
		case PythonPolicyAllow:
			if !listed[req.NormalizedName()] {
				return fmt.Errorf("package %q is not in the allow list", req.Name)
			}
		}
	}
	return nil
}

func (s PythonSettings) Validate() error {
	if s.Version != "" && !pyPythonVersionRe.MatchString(s.Version) {
		return fmt.Errorf("version: invalid python version %q", s.Version)
	}
	if err := validatePythonIndexURL(s.IndexURL); err != nil {
		return fmt.Errorf("index_url: %w", err)
	}
	if len(s.ExtraIndexURLs) > maxPythonExtraIndexURLs {
		return fmt.Errorf("extra_index_urls: too many URLs (max %d)", maxPythonExtraIndexURLs)
	}
	for _, u := range s.ExtraIndexURLs {
		if u == "" {
			return fmt.Errorf("extra_index_urls: empty URL")
		} else if err := validatePythonIndexURL(u); err != nil {
			return fmt.Errorf("extra_index_urls: %w", err)
		}
	}
	if s.MinPackageAgeDays < 0 || s.MinPackageAgeDays > maxPythonMinAgeDays {
		return fmt.Errorf("min_package_age_days: must be between 0 and %d", maxPythonMinAgeDays)
	}
	if err := s.Policy.Validate(); err != nil {
		return fmt.Errorf("policy: %w", err)
	}
	reqs, err := parsePythonPackages(s.Packages)
	if err != nil {
		return fmt.Errorf("packages: %w", err)
	}
	if err = s.Policy.Check(reqs...); err != nil {
		return fmt.Errorf("packages: %w", err)
	}
	return nil
}

// validatePythonIndexURL accepts an empty URL. It does not echo a URL with credentials.
func validatePythonIndexURL(raw string) error {
	if raw == "" {
		return nil
	}
	if strings.ContainsAny(raw, " \t\r\n") {
		return fmt.Errorf("URL must not contain whitespace")
	}
	u, err := url.Parse(raw)
	switch {
	case err != nil:
		return fmt.Errorf("invalid URL")
	case u.Scheme != "http" && u.Scheme != "https":
		return fmt.Errorf("URL %q must use http or https", raw)
	case u.User != nil:
		return fmt.Errorf("URL must not contain credentials")
	case u.Host == "":
		return fmt.Errorf("URL %q has no host", raw)
	}
	return nil
}

// UVArgs returns the uv flags of the settings.
func (s PythonSettings) UVArgs(now time.Time) []string {
	args := []string{"--python", lo.Ternary(s.Version != "", s.Version, DefaultPythonVersion)}
	if s.IndexURL != "" {
		args = append(args, "--index-url", s.IndexURL)
	}
	for _, u := range s.ExtraIndexURLs {
		args = append(args, "--extra-index-url", u)
	}
	if s.WheelsOnly {
		args = append(args, "--no-build")
	}
	if s.MinPackageAgeDays > 0 {
		cutoff := now.UTC().Add(-time.Duration(s.MinPackageAgeDays) * 24 * time.Hour)
		args = append(args, "--exclude-newer", cutoff.Format(time.RFC3339))
	}
	return args
}

// Enforced says if the policy limits the packages.
func (s PythonSettings) Enforced() bool {
	return s.Policy.Mode == PythonPolicyBlock || s.Policy.Mode == PythonPolicyAllow
}

// LoadPythonSettings reads the settings that the process got at start.
func LoadPythonSettings() (s PythonSettings, err error) {
	payload := env.FrozenPythonSettings()
	if strings.TrimSpace(payload) == "" {
		return s, nil
	}
	if err = json.Unmarshal([]byte(payload), &s); err != nil {
		return PythonSettings{}, fmt.Errorf("invalid %s: %s", PythonSettingsEnvKey, err.Error())
	}
	return s, nil
}

// scriptMetadataBlock returns the TOML of the PEP 723 "script" block of a Python source.
func scriptMetadataBlock(source string) (string, bool) {
	lines := strings.Split(strings.ReplaceAll(source, "\r\n", "\n"), "\n")
	for i, line := range lines {
		if strings.TrimRight(line, " \t") != "# /// script" {
			continue
		}
		content, end := []string{}, -1
		for _, next := range lines[i+1:] {
			next = strings.TrimRight(next, " \t")
			if next != "#" && !strings.HasPrefix(next, "# ") {
				break
			}
			content = append(content, strings.TrimPrefix(strings.TrimPrefix(next, "#"), " "))
			if next == "# ///" {
				end = len(content) - 1
			}
		}
		if end >= 0 {
			return strings.Join(content[:end], "\n"), true
		}
	}
	return "", false
}

// checkScriptMetadata checks the PEP 723 block of a script against the policy.
// A [tool.uv] table can change the index and the sources, so it is not allowed.
func (s PythonSettings) checkScriptMetadata(source string) error {
	block, found := scriptMetadataBlock(source)
	if !found {
		return nil
	}

	var meta struct {
		Dependencies []string       `toml:"dependencies"`
		Tool         map[string]any `toml:"tool"`
	}
	if _, err := toml.Decode(block, &meta); err != nil {
		return fmt.Errorf("invalid TOML: %s", err.Error())
	}
	if _, ok := meta.Tool["uv"]; ok && s.Enforced() {
		return fmt.Errorf("[tool.uv] is not allowed when a package policy is set")
	}

	reqs, err := parsePythonPackages(meta.Dependencies)
	if err != nil {
		return err
	}
	return s.Policy.Check(reqs...)
}

// UVVersion is the uv version that Sling downloads when uv is missing.
const UVVersion = "0.13.8"

// uvAssets are the uv release archives and their SHA-256, by GOOS/GOARCH.
// The linux builds use musl: they are static and run on each distribution.
var uvAssets = map[string][2]string{
	"linux/amd64":   {"uv-x86_64-unknown-linux-musl.tar.gz", "61fb26dabc4f0cf1d050fc6c67d40e43e4fae2994af21ebc1e050b233bf2b5ed"},
	"linux/arm64":   {"uv-aarch64-unknown-linux-musl.tar.gz", "0c6f8593fcf1eadfc60e663b685c408267559d7c5d61c689bbb9f3a7e369ba32"},
	"darwin/arm64":  {"uv-aarch64-apple-darwin.tar.gz", "6b71028a6b904f2ae3340ef52e595512de807d06c0a20eaef2f692581b246558"},
	"darwin/amd64":  {"uv-x86_64-apple-darwin.tar.gz", "a04c2ffeac28b2003a2c13caf538ab425fcd7def3e4a41571f4a8fb370a66af3"},
	"windows/amd64": {"uv-x86_64-pc-windows-msvc.zip", "529e78a9cec6cd7e3e014f7ecd8bda0c113969d4ed0f2efeedb85c30943325b8"},
	"windows/arm64": {"uv-aarch64-pc-windows-msvc.zip", "59e6d919bed1f72035e622a7c930058f08a8931c4c78ceaf9f56e7fb74dd2c48"},
	"windows/386":   {"uv-i686-pc-windows-msvc.zip", "4fbc1489e659e46acc9f39215c2f849a8f6cca76cea2a34ab88bb203d6be4548"},
}

// uvBinPath is the path of the uv that Sling downloads. SLING_UV_DIR sets the
// parent folder (default ~/.sling/bin/uv).
func uvBinPath() string {
	dir := os.Getenv("SLING_UV_DIR")
	if dir == "" {
		dir = filepath.Join(env.HomeBinDir(), "uv")
	}
	return filepath.Join(dir, UVVersion, "uv"+lo.Ternary(runtime.GOOS == "windows", ".exe", ""))
}

// FindBinUV returns the uv binary without a download: UV_PATH, else the uv
// that Sling downloaded, else uv on the PATH. It returns "" if there is none.
func FindBinUV() string {
	if p := os.Getenv("UV_PATH"); p != "" {
		return p
	}
	if p := uvBinPath(); g.PathExists(p) {
		return p
	}
	p, _ := exec.LookPath("uv")
	return p
}

// EnsureBinUV returns the uv binary: UV_PATH, else the pinned uv in
// SLING_UV_DIR. It downloads the pinned uv if it is missing. If the download
// fails, it uses uv on the PATH.
func EnsureBinUV() (string, error) {
	if p := os.Getenv("UV_PATH"); p != "" {
		if !g.PathExists(p) {
			return "", g.Error("uv binary not found: %s (UV_PATH)", p)
		}
		return p, nil
	}
	binPath := uvBinPath()
	if g.PathExists(binPath) {
		return binPath, nil
	}
	err := downloadUV(binPath)
	if err == nil {
		return binPath, nil
	}
	if p, lookErr := exec.LookPath("uv"); lookErr == nil {
		g.Warn("could not download uv, using %s: %s", p, err.Error())
		return p, nil
	}
	return "", g.Error(err, "could not install uv. Install uv (https://docs.astral.sh/uv) or set UV_PATH")
}

// downloadUV downloads the pinned uv, checks its SHA-256 and moves it to
// binPath. Parallel processes extract to their own temp folders, and the
// first rename wins.
func downloadUV(binPath string) error {
	asset, ok := uvAssets[runtime.GOOS+"/"+runtime.GOARCH]
	if !ok {
		return g.Error("no uv download for %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	name, sum := asset[0], asset[1]

	verDir := filepath.Dir(binPath)
	if err := os.MkdirAll(filepath.Dir(verDir), 0755); err != nil {
		return g.Error(err, "could not create uv folder")
	}
	tmpDir, err := os.MkdirTemp(filepath.Dir(verDir), ".download-")
	if err != nil {
		return g.Error(err, "could not create temp folder for uv download")
	}
	defer os.RemoveAll(tmpDir)

	g.Info("downloading uv %s for %s/%s", UVVersion, runtime.GOOS, runtime.GOARCH)
	archive := filepath.Join(tmpDir, name)
	src := g.F("https://github.com/astral-sh/uv/releases/download/%s/%s", UVVersion, name)
	if err = net.DownloadFile(src, archive); err != nil {
		return g.Error(err, "could not download %s", src)
	}

	f, err := os.Open(archive)
	if err != nil {
		return g.Error(err, "could not open uv archive")
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	f.Close()
	if err != nil {
		return g.Error(err, "could not read uv archive")
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sum {
		return g.Error("uv archive %s has SHA-256 %s, expected %s", name, got, sum)
	}

	extractDir := filepath.Join(tmpDir, "x")
	if strings.HasSuffix(name, ".zip") {
		_, err = iop.Unzip(archive, extractDir)
	} else {
		_, err = iop.UntarGz(archive, extractDir)
	}
	if err != nil {
		return g.Error(err, "could not extract %s", name)
	}

	// the binary is at the root (zip) or in a sub-folder (tar.gz)
	binName := filepath.Base(binPath)
	var extracted string
	filepath.WalkDir(extractDir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == binName {
			extracted = p
			return fs.SkipAll
		}
		return nil
	})
	if extracted == "" {
		return g.Error("no %s in %s", binName, name)
	}

	outDir := filepath.Join(tmpDir, "out")
	if err = os.MkdirAll(outDir, 0755); err != nil {
		return g.Error(err, "could not create uv folder")
	}
	if err = os.Rename(extracted, filepath.Join(outDir, binName)); err != nil {
		return g.Error(err, "could not move uv binary")
	}
	if err = os.Chmod(filepath.Join(outDir, binName), 0755); err != nil {
		return g.Error(err, "could not set the mode of the uv binary")
	}
	if err = os.Rename(outDir, verDir); err != nil && !g.PathExists(binPath) {
		return g.Error(err, "could not install uv to %s", verDir)
	}
	return nil
}

// UVCacheLimit is the size limit of the uv folders (SLING_UV_CACHE_MAX_MB).
// The cloud pool sets it. NewUVCacheLimit reads the env of the process, so a
// step env cannot change it. The limit needs UV_CACHE_DIR, so that Sling never
// clears the default uv cache, which other tools of the host can use.
type UVCacheLimit struct {
	MaxMB int64
	Dirs  []string // the uv binary, Python and package folders
}

var uvCacheLimit = NewUVCacheLimit()

func NewUVCacheLimit() UVCacheLimit {
	l := UVCacheLimit{MaxMB: cast.ToInt64(os.Getenv("SLING_UV_CACHE_MAX_MB"))}
	if os.Getenv("UV_CACHE_DIR") == "" {
		return l
	}
	for _, k := range []string{"UV_CACHE_DIR", "UV_PYTHON_INSTALL_DIR", "SLING_UV_DIR"} {
		if v := os.Getenv(k); v != "" {
			l.Dirs = append(l.Dirs, v)
		}
	}
	return l
}

func (l UVCacheLimit) Enabled() bool { return l.MaxMB > 0 && len(l.Dirs) > 0 }

var uvCacheLimitWarn sync.Once

// WarnIgnored warns one time when the limit is set without UV_CACHE_DIR.
func (l UVCacheLimit) WarnIgnored() {
	if l.MaxMB > 0 && len(l.Dirs) == 0 {
		uvCacheLimitWarn.Do(func() {
			g.Warn("SLING_UV_CACHE_MAX_MB is set, but UV_CACHE_DIR is not set. No limit applies.")
		})
	}
}

func (l UVCacheLimit) SizeMB() int64 {
	var total int64
	for _, dir := range l.Dirs {
		filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() {
				if info, err := d.Info(); err == nil {
					total += info.Size()
				}
			}
			return nil
		})
	}
	return total >> 20
}

// Clean removes the package cache. It keeps uv and the Python versions.
func (l UVCacheLimit) Clean(uvPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, uvPath, "cache", "clean").CombinedOutput()
	if err != nil {
		return g.Error(err, "could not clear the uv cache: %s", strings.TrimSpace(string(out)))
	}
	return nil
}

// Check makes room before a python step. When the folders are over the limit,
// it clears the package cache. The error tells that the limit is still exceeded.
func (l UVCacheLimit) Check(uvPath string) error {
	size := l.SizeMB()
	if size <= l.MaxMB {
		return nil
	}
	g.Warn("the uv folder is %d MB, over the limit of %d MB. Clearing the uv cache.", size, l.MaxMB)
	if err := l.Clean(uvPath); err != nil {
		g.Warn(err.Error())
	}
	if size = l.SizeMB(); size > l.MaxMB {
		return g.Error("the uv folder is %d MB, over the limit of %d MB, also after Sling cleared the uv cache. Use fewer Python versions or packages", size, l.MaxMB)
	}
	return nil
}

// Watch measures the folders while a step runs, and calls stop when they are
// over the limit. The returned func ends the watch and gives the size in MB
// that made it stop, or 0.
func (l UVCacheLimit) Watch(stop func()) (end func() int64) {
	done := make(chan struct{})
	var over int64
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		interval, last := 2*time.Second, int64(-1)
		for {
			select {
			case <-done:
				return
			case <-time.After(interval):
			}
			size := l.SizeMB()
			if size > l.MaxMB {
				over = size
				stop()
				return
			}
			// measure less often while the size does not grow
			if size > last {
				interval = 2 * time.Second
			} else if interval < 30*time.Second {
				interval *= 2
			}
			last = size
		}
	}()
	return func() int64 {
		close(done)
		<-finished
		return over
	}
}
