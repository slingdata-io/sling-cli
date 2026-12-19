package build

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/flarco/g"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/slingdata-io/sling-cli/core/sling"
	"github.com/spf13/cast"
	"gopkg.in/yaml.v3"
)

// BuildProject represents a sling build project discovered from a directory.
type BuildProject struct {
	Dir            string
	Config         *BuildConfig            // from sling_build.yml (nil if missing)
	Models         map[string]*Model       // keyed by unique model name
	Seeds          map[string]*Seed        // keyed by unique seed name
	Macros         []*MacroFile            // collected .macros.sql files
	Mode           string                  // "dev" or "prod"
	SchemaOverride string                  // dev mode schema
	DefaultSchema  string                  // default schema for root-level files (default: "public")
	ChildConfigs   map[string]*BuildConfig // child sling_build.yml configs keyed by relative dir
	SubProjects    []*BuildProject         // independent build projects (when no root yml)
	Recursive      bool                    // CLI --recursive: keep immediate child projects
}

// Model represents a SQL model file in the project.
type Model struct {
	Name              string      // file stem, unique across the project, e.g. "events"
	FilePath          string      // absolute path
	RelPath           string      // relative path from project root
	Schema            string      // derived from first folder or override
	Database          string      // optional catalog; three-part dialects only
	FullTableName     string      // [database.]schema.name (current mode)
	ProdFullTableName string      // [database.]schema.name (always prod-mode, for SQL matching)
	RawSQL            string      // raw file content (frontmatter stripped)
	CompiledSQL       string      // after Jinja rendering
	PreStatements     []string    // SQL statements before the model query (from multi-statement splitting)
	PostStatements    []string    // SQL statements after the model query (from multi-statement splitting)
	Config            ModelConfig // from YAML frontmatter or config() block
	HasFrontmatter    bool        // true if config was set via YAML frontmatter (config() becomes no-op)
	Style             Style       // detected incremental pattern: StyleDbt or StyleSling (populated at load)
	Refs              []string    // ref() dependencies
	Sources           []string    // src() references
	DependsOn         []string    // all DAG dependencies (refs + bare refs + auto-detected)
	startHooks        sling.Hooks // parsed start hooks (populated at execution time)
	endHooks          sling.Hooks // parsed end hooks (populated at execution time)
}

// ModelConfig holds configuration extracted from the config() block in a SQL model.
type ModelConfig struct {
	Mode          string        `yaml:"mode,omitempty"`
	Materialized  string        `yaml:"materialized,omitempty"` // dbt alias for mode
	UniqueKey     any           `yaml:"unique_key,omitempty"`   // string or []string
	MergeStrategy string        `yaml:"merge_strategy,omitempty"`
	UpdateKey     string        `yaml:"update_key,omitempty"`
	Tags          []string      `yaml:"tags,omitempty"`
	Hooks         sling.HookMap `yaml:"hooks,omitempty"`
	PreHook       string        `yaml:"pre_hook,omitempty"`  // deprecated: kept for validation only
	PostHook      string        `yaml:"post_hook,omitempty"` // deprecated: kept for validation only
	Schema        string        `yaml:"schema,omitempty"`
	Database      string        `yaml:"database,omitempty"`
	Enabled       *bool         `yaml:"enabled,omitempty"`
	Engine        string        `yaml:"engine,omitempty"`
	Range         *RangeConfig  `yaml:"range,omitempty"`
	DropCascade   *bool         `yaml:"drop_cascade,omitempty"` // default false; CASCADE on DROP when true
	Rewrite       *bool         `yaml:"rewrite,omitempty"`      // default true; set false to skip bare-name rewrite
	Tests         []any         `yaml:"tests,omitempty"`        // declarative data tests
	OrderBy       string        `yaml:"order_by,omitempty"`     // raw ClickHouse expression
	PartitionBy   ExprList      `yaml:"partition_by,omitempty"`
	ClusterBy     ExprList      `yaml:"cluster_by,omitempty"`
	PrimaryKey    string        `yaml:"primary_key,omitempty"`
	TTL           string        `yaml:"ttl,omitempty"`
	Transient     *bool         `yaml:"transient,omitempty"`
	Unlogged      *bool         `yaml:"unlogged,omitempty"`
	Dist          string        `yaml:"dist,omitempty"` // even, all, auto, or a column expression
	Sort          ExprList      `yaml:"sort,omitempty"`
	Settings      ModelSettings `yaml:"settings,omitempty"`
}

// ExprList is a list of raw SQL expressions. YAML accepts a string or a list of strings.
type ExprList []string

// UnmarshalYAML decodes a string or a list of strings.
func (l *ExprList) UnmarshalYAML(node *yaml.Node) error {
	errMsg := "must be a string or a list of strings"
	switch node.Kind {
	case yaml.ScalarNode:
		if node.Value == "" {
			*l = nil
			return nil
		}
		*l = ExprList{node.Value}
	case yaml.SequenceNode:
		items := make(ExprList, 0, len(node.Content))
		for _, item := range node.Content {
			if item.Kind != yaml.ScalarNode {
				return g.Error(errMsg)
			}
			items = append(items, item.Value)
		}
		*l = items
	default:
		return g.Error(errMsg)
	}
	return nil
}

// SQL joins the items with ", ".
func (l ExprList) SQL() string {
	return strings.Join(l, ", ")
}

var settingNameRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

// SettingValues maps a ClickHouse setting name to a string, number or bool.
type SettingValues map[string]any

// isSettingScalar reports whether val is a string, number or bool.
func isSettingScalar(val any) bool {
	switch val.(type) {
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	}
	return false
}

// validate checks the name and the value type of each setting.
// Only the settings.table scope accepts lists of scalars and maps of scalars.
func (v SettingValues) validate(scope string) error {
	for _, key := range sortedKeys(v) {
		if !settingNameRegex.MatchString(key) {
			return g.Error("%s.%s: not a valid setting name", scope, key)
		}
		val := v[key]
		if isSettingScalar(val) {
			continue
		}
		if scope == "settings.table" {
			ok := false
			switch x := val.(type) {
			case []any:
				ok = lo.EveryBy(x, isSettingScalar)
			case map[string]any:
				ok = lo.EveryBy(lo.Values(x), isSettingScalar)
			}
			if ok {
				continue
			}
			return g.Error("%s.%s: value type %T is not supported, use a string, number, bool, list or map", scope, key, val)
		}
		return g.Error("%s.%s: value type %T is not supported, use a string, number or bool", scope, key, val)
	}
	return nil
}

// merge returns a new map with o on top of v. It returns nil when both are empty.
func (v SettingValues) merge(o SettingValues) SettingValues {
	if len(v)+len(o) == 0 {
		return nil
	}
	out := make(SettingValues, len(v)+len(o))
	for k, val := range v {
		out[k] = val
	}
	for k, val := range o {
		out[k] = val
	}
	return out
}

// ModelSettings holds the ClickHouse table and query settings of a model.
type ModelSettings struct {
	Table SettingValues `json:"table,omitempty" yaml:"table,omitempty"`
	Query SettingValues `json:"query,omitempty" yaml:"query,omitempty"`
}

// newModelSettings builds and validates settings from a raw map.
func newModelSettings(raw map[string]any) (ModelSettings, error) {
	var s ModelSettings
	for _, key := range sortedKeys(raw) {
		scope := "settings." + key
		if key != "table" && key != "query" {
			return ModelSettings{}, g.Error("unknown settings key '%s', use settings.table or settings.query", key)
		}
		values, ok := raw[key].(map[string]any)
		if !ok {
			return ModelSettings{}, g.Error("%s must be a map", scope)
		}
		if err := SettingValues(values).validate(scope); err != nil {
			return ModelSettings{}, err
		}
		if key == "table" {
			s.Table = values
		} else {
			s.Query = values
		}
	}
	return s, nil
}

// UnmarshalYAML decodes and validates the settings block.
func (s *ModelSettings) UnmarshalYAML(node *yaml.Node) error {
	var raw map[string]any
	if err := node.Decode(&raw); err != nil {
		return err
	}
	parsed, err := newModelSettings(raw)
	if err != nil {
		return err
	}
	*s = parsed
	return nil
}

// Merge returns s with o on top, key by key. The result shares no map.
func (s *ModelSettings) Merge(o ModelSettings) ModelSettings {
	return ModelSettings{
		Table: s.Table.merge(o.Table),
		Query: s.Query.merge(o.Query),
	}
}

// RangeConfig holds the range block from model front-matter. It drives the
// unified incremental / lookback / paged-backfill behavior (sling style only).
type RangeConfig struct {
	Start    string `yaml:"start,omitempty"`    // literal value; parsed lazily at execution time
	Advance  string `yaml:"advance,omitempty"`  // duration (5m, 5h, 5d, 5w, 1mo, 1y) — per-run forward advance
	Lookback string `yaml:"lookback,omitempty"` // duration
}

// HasAdvance returns true if paged-advance mode is enabled.
func (r *RangeConfig) HasAdvance() bool { return r != nil && r.Advance != "" }

// HasLookback returns true if a lookback window is configured.
func (r *RangeConfig) HasLookback() bool { return r != nil && r.Lookback != "" }

// durationRegex matches a positive integer followed by a unit: ms, s, m, h, d, w, mo, y.
// Longer units must come first in the alternation so "mo" wins over "m".
var durationRegex = regexp.MustCompile(`^(\d+)(ms|mo|s|m|h|d|w|y)$`)

// parseBuildDuration parses a duration literal as used in range.advance / range.lookback.
// Supported units: ms, s, m, h, d (24h), w (7d), mo (30d), y (365d).
// The return is approximate for calendar units — phase 4 will re-parse if calendar
// accuracy is needed (e.g., month-by-month stepping via time.AddDate).
func parseBuildDuration(s string) (time.Duration, error) {
	m := durationRegex.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, g.Error("invalid duration '%s': expected <int><unit> with unit in ms,s,m,h,d,w,mo,y", s)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, g.Error(err, "invalid duration '%s'", s)
	}
	unit := m[2]
	switch unit {
	case "ms":
		return time.Duration(n) * time.Millisecond, nil
	case "s":
		return time.Duration(n) * time.Second, nil
	case "m":
		return time.Duration(n) * time.Minute, nil
	case "h":
		return time.Duration(n) * time.Hour, nil
	case "d":
		return time.Duration(n) * 24 * time.Hour, nil
	case "w":
		return time.Duration(n) * 7 * 24 * time.Hour, nil
	case "mo":
		return time.Duration(n) * 30 * 24 * time.Hour, nil
	case "y":
		return time.Duration(n) * 365 * 24 * time.Hour, nil
	}
	return 0, g.Error("invalid duration unit '%s'", unit)
}

// validateModel runs load-time validation on a Model's configuration.
// It is called from addModel() after frontmatter parse and style detection.
func validateModel(m *Model) error {
	if err := applyModeAliases(&m.Config, m.Name); err != nil {
		return err
	}

	// mode: incremental requires update_key
	if m.Config.Mode == "incremental" && m.Config.UpdateKey == "" {
		return g.Error("model '%s': mode 'incremental' requires update_key", m.Name)
	}

	r := m.Config.Range
	if r == nil {
		return nil
	}

	if r.Start != "" && r.Advance == "" {
		return g.Error("model '%s': range.start requires range.advance", m.Name)
	}
	if (r.Advance != "" || r.Lookback != "") && m.Config.Mode != "incremental" {
		return g.Error("model '%s': range.* requires mode: incremental", m.Name)
	}
	if r.Advance != "" && m.Config.UpdateKey == "" {
		return g.Error("model '%s': range.advance requires update_key", m.Name)
	}
	if r.Advance != "" {
		if _, err := parseBuildDuration(r.Advance); err != nil {
			return g.Error(err, "model '%s': invalid range.advance", m.Name)
		}
	}
	if r.Lookback != "" {
		if _, err := parseBuildDuration(r.Lookback); err != nil {
			return g.Error(err, "model '%s': invalid range.lookback", m.Name)
		}
	}

	// range.* features require owning the WHERE clause (sling style)
	if (r.Advance != "" || r.Lookback != "") && m.Style == StyleDbt {
		return g.Error("model '%s': range.* requires incremental_where_cond() (sling style); is_incremental() is not compatible with range.*", m.Name)
	}

	return nil
}

// Seed represents a seed file (CSV, JSON, Parquet) in the project.
type Seed struct {
	Name              string // file stem, unique across the project
	FilePath          string // absolute path
	RelPath           string // relative path from project root
	Schema            string
	Database          string // optional catalog; three-part dialects only
	FullTableName     string // [database.]schema.name (current mode)
	ProdFullTableName string // [database.]schema.name (always prod-mode, for SQL matching)
	Format            string // csv, json, parquet
}

// BuildConfig represents the contents of sling_build.yml.
type BuildConfig struct {
	Target     string         `json:"target,omitempty" yaml:"target"`
	Dev        *DevConfig     `json:"dev,omitempty" yaml:"dev,omitempty"`
	DbtProject any            `json:"dbt_project,omitempty" yaml:"dbt_project,omitempty"`
	Vars       map[string]any `json:"vars,omitempty" yaml:"vars,omitempty"`
	Defaults   BuildDefaults  `json:"defaults,omitempty" yaml:"defaults,omitempty"`

	// Order and Nodes are the compiled output, set by Build.Compile.
	// They live on the root config only; mergeConfigs does not carry them.
	Order    []string `json:"order" yaml:"-"`
	Nodes    []Node   `json:"nodes" yaml:"-"`
	Compiled bool     `json:"compiled" yaml:"-"`

	unresolvedVars []string // ${VAR} names that had no value and no fallback
}

// Node is one selected model or seed of a compiled build project.
type Node struct {
	Name         string   `json:"name" yaml:"name"`
	Type         string   `json:"type,omitempty" yaml:"type,omitempty"` // model or seed
	Table        string   `json:"table,omitempty" yaml:"table,omitempty"`
	File         string   `json:"file,omitempty" yaml:"file,omitempty"`
	Mode         string   `json:"mode,omitempty" yaml:"mode,omitempty"`                 // models only
	Dependencies []string `json:"dependencies,omitempty" yaml:"dependencies,omitempty"` // models only
	SQL          string   `json:"sql,omitempty" yaml:"sql,omitempty"`                   // models only
	Tests        []any    `json:"tests,omitempty" yaml:"tests,omitempty"`               // models only

	TableClause   string `json:"table_clause,omitempty" yaml:"table_clause,omitempty"`     // models only, all table dialects
	TableKind     string `json:"table_kind,omitempty" yaml:"table_kind,omitempty"`         // models only, e.g. UNLOGGED
	QuerySettings string `json:"query_settings,omitempty" yaml:"query_settings,omitempty"` // models only, rendered "k = v, ..."
}

// ModelNames returns the names of the compiled nodes that are models, in order.
func (c *BuildConfig) ModelNames() (names []string) {
	if c == nil {
		return
	}
	for _, node := range c.Nodes {
		if node.Type == NodeTypeModel {
			names = append(names, node.Name)
		}
	}
	return
}

// DevConfig holds dev-mode settings in sling_build.yml.
// When present, dev mode is the default (override with --prod).
type DevConfig struct {
	Target   string `yaml:"target,omitempty"`   // optional, falls back to top-level target
	Schema   string `yaml:"schema"`             // mandatory for dev mode
	Database string `yaml:"database,omitempty"` // optional; falls back to defaults.database
}

// DbtProjectConfig holds dbt project compatibility settings.
type DbtProjectConfig struct {
	ModelsPath string `yaml:"models_path,omitempty"` // default: "models"
	SeedsPath  string `yaml:"seeds_path,omitempty"`  // default: "seeds"
}

// BuildDefaults holds default settings for models.
type BuildDefaults struct {
	Mode          string        `yaml:"mode,omitempty"`
	Schema        string        `yaml:"schema,omitempty"`
	Database      string        `yaml:"database,omitempty"` // three-part dialects only
	Tags          []string      `yaml:"tags,omitempty"`     // additive across nesting
	UniqueKey     any           `yaml:"unique_key,omitempty"`
	UpdateKey     string        `yaml:"update_key,omitempty"`
	MergeStrategy string        `yaml:"merge_strategy,omitempty"`
	Enabled       *bool         `yaml:"enabled,omitempty"`
	Hooks         sling.HookMap `yaml:"hooks,omitempty"` // additive across nesting
	DropCascade   *bool         `yaml:"drop_cascade,omitempty"`
	Engine        string        `yaml:"engine,omitempty"`
	OrderBy       string        `yaml:"order_by,omitempty"`
	PartitionBy   ExprList      `yaml:"partition_by,omitempty"`
	ClusterBy     ExprList      `yaml:"cluster_by,omitempty"`
	PrimaryKey    string        `yaml:"primary_key,omitempty"`
	TTL           string        `yaml:"ttl,omitempty"`
	Transient     *bool         `yaml:"transient,omitempty"`
	Unlogged      *bool         `yaml:"unlogged,omitempty"`
	Dist          string        `yaml:"dist,omitempty"`
	Sort          ExprList      `yaml:"sort,omitempty"`
	Settings      ModelSettings `yaml:"settings,omitempty"`
}

// BuildOptions holds CLI-provided overrides.
type BuildOptions struct {
	Target      string
	Schema      string
	Prod        bool
	Vars        map[string]any
	FullRefresh bool
	Select      []string
	Exclude     []string
	Compile     bool
	Threads     int
	FailFast    bool
	List        bool
	NoSeeds     bool
	Range       *string // CLI --range: "start,end[,step]"
	Recursive   bool    // CLI --recursive/-R: discover sling_build.yml in immediate subdirectories
	Test        bool    // CLI --test: run data tests only (no materialization)
	JSON        bool    // CLI --json: machine-readable compile/list output
	// SkipUnresolvedCheck skips the ${VAR} error for fields in effect.
	// sling validate uses this because it does not choose a run mode.
	SkipUnresolvedCheck bool
}

// DefaultThreads is the default parallelism for model execution.
const DefaultThreads = 4

// ValidModes are the recognized materialization modes, post-normalization.
// Aliases (table, snapshot) are resolved by normalizeMode before this is checked.
var ValidModes = map[string]bool{
	"full-refresh": true,
	"view":         true,
	"truncate":     true,
	"incremental":  true,
	"append":       true,
}

// validModeNames returns the valid modes sorted, for error messages.
func validModeNames() string {
	names := lo.Keys(ValidModes)
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// validateMode rejects an unrecognized canonical mode. It expects a mode that
// has already been through normalizeMode, and ignores the empty string since
// that falls back to the project default.
func validateMode(mode, modelName string) error {
	if mode == "" || ValidModes[mode] {
		return nil
	}
	return g.Error("model '%s': unknown mode '%s'; expected one of: %s", modelName, mode, validModeNames())
}

// normalizeMode maps aliases and deprecated names to canonical modes.
// Returns the canonical mode and an optional warning message.
func normalizeMode(mode string) (string, string) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "":
		return "", ""
	case "snapshot":
		return "append", "'snapshot' mode is deprecated and means append-only insert; use 'append'. 'snapshot' will mean SCD2 in a future release"
	case "table":
		return "full-refresh", ""
	case "ephemeral":
		return "ephemeral", "ephemeral models are not supported in sling build; materialize as a view or table instead"
	default:
		return strings.ToLower(strings.TrimSpace(mode)), ""
	}
}

// mapMaterialized converts a dbt materialized= value to a sling mode.
func mapMaterialized(materialized string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(materialized)) {
	case "table":
		return "full-refresh", nil
	case "view":
		return "view", nil
	case "incremental":
		return "incremental", nil
	case "ephemeral":
		return "", g.Error("materialized='ephemeral' is not supported in sling build; use view or table")
	case "materialized_view", "materializedview":
		return "", g.Error("materialized='%s' is not supported in sling build; use view or table", materialized)
	case "":
		return "", nil
	default:
		return "", g.Error("unknown materialized value '%s'; expected table, view, or incremental", materialized)
	}
}

// applyModeAliases resolves mode/materialized aliases on a ModelConfig.
// Prefer explicit mode over materialized. Warns on deprecated names.
func applyModeAliases(cfg *ModelConfig, modelName string) error {
	if cfg.Materialized != "" {
		mapped, err := mapMaterialized(cfg.Materialized)
		if err != nil {
			return g.Error(err, "model '%s'", modelName)
		}
		// Explicit mode wins over materialized
		if cfg.Mode == "" {
			cfg.Mode = mapped
		}
		cfg.Materialized = "" // consumed
	}
	if cfg.Mode != "" {
		canonical, warn := normalizeMode(cfg.Mode)
		if warn != "" {
			g.Warn("model '%s': %s", modelName, warn)
		}
		if canonical == "ephemeral" {
			return g.Error("model '%s': ephemeral models are not supported; use view or table", modelName)
		}
		if err := validateMode(canonical, modelName); err != nil {
			return err
		}
		cfg.Mode = canonical
	}
	return nil
}

// ConfigFileName is the canonical config file name.
const ConfigFileName = "sling_build.yml"

// ConfigFileNameYAML is the alternate config file name.
const ConfigFileNameYAML = "sling_build.yaml"

// IsConfigFileName reports whether name is sling_build.yml or sling_build.yaml.
func IsConfigFileName(name string) bool {
	n := strings.ToLower(name)
	return n == ConfigFileName || n == ConfigFileNameYAML
}

// FindConfigFile returns the path of sling_build.yml or sling_build.yaml in dir.
// Prefer .yml when both exist. Match is case-insensitive on the file name.
func FindConfigFile(dir string) (string, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		for _, name := range []string{ConfigFileName, ConfigFileNameYAML} {
			p := filepath.Join(dir, name)
			if _, statErr := os.Stat(p); statErr == nil {
				return p, true
			}
		}
		return "", false
	}
	var yamlPath string
	for _, e := range entries {
		if e.IsDir() || !IsConfigFileName(e.Name()) {
			continue
		}
		p := filepath.Join(dir, e.Name())
		if strings.EqualFold(e.Name(), ConfigFileName) {
			return p, true
		}
		if yamlPath == "" {
			yamlPath = p
		}
	}
	if yamlPath != "" {
		return yamlPath, true
	}
	return "", false
}

// seedExtensions are recognized seed file extensions.
var seedExtensions = map[string]string{
	".csv":     "csv",
	".json":    "json",
	".parquet": "parquet",
}

// LoadProject loads a build project from the given directory.
func LoadProject(dir string, opts ...BuildOptions) (*BuildProject, error) {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, g.Error(err, "could not resolve project directory")
	}

	info, err := os.Stat(absDir)
	if err != nil {
		return nil, g.Error(err, "could not access project directory: %s", absDir)
	}
	if !info.IsDir() {
		return nil, g.Error("path is not a directory: %s", absDir)
	}

	var cliOpts BuildOptions
	if len(opts) > 0 {
		cliOpts = opts[0]
	}

	project := &BuildProject{
		Dir:           absDir,
		Models:        make(map[string]*Model),
		Seeds:         make(map[string]*Seed),
		DefaultSchema: "public",
		ChildConfigs:  make(map[string]*BuildConfig),
		Recursive:     cliOpts.Recursive,
	}

	// Load root config if present
	if rootConfigPath, ok := FindConfigFile(absDir); ok {
		cfg, err := loadConfig(rootConfigPath)
		if err != nil {
			return nil, g.Error(err, "could not load %s", rootConfigPath)
		}
		project.Config = cfg
	}

	// Discover nested sling_build.yml files (only when --recursive is set)
	if cliOpts.Recursive {
		if err := discoverNestedConfigs(project); err != nil {
			return nil, g.Error(err, "could not discover nested configs")
		}
	}

	// If no root config but children have configs, these are independent builds
	if project.Config == nil && len(project.ChildConfigs) > 0 {
		return loadIndependentBuilds(project, cliOpts)
	}

	// Apply CLI overrides
	applyCliOverrides(project, cliOpts)

	// Discover files
	if err := discoverFiles(project); err != nil {
		return nil, g.Error(err, "could not discover files")
	}

	// Warn about macro name shadows
	warnMacroShadows(project)

	// Validate unique names
	if err := validateUniqueNames(project); err != nil {
		return nil, err
	}

	if err := project.checkUnresolvedVars(cliOpts); err != nil {
		return nil, err
	}

	return project, nil
}

// LoadBuildConfig parses a sling_build.yml body. It expands ${VAR} references
// and validates defaults.mode.
func LoadBuildConfig(content string) (cfg *BuildConfig, err error) {
	return loadBuildConfig(content, "sling_build.yml")
}

// loadConfig reads and parses a sling_build.yml file.
func loadConfig(path string) (*BuildConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, g.Error(err, "could not read config file")
	}

	return loadBuildConfig(string(data), path)
}

// loadBuildConfig parses a sling_build.yml body. name is used for messages only.
func loadBuildConfig(content, name string) (*BuildConfig, error) {
	expanded, unresolved := expandConfigVars(content)

	cfg := &BuildConfig{}
	if err := yaml.Unmarshal([]byte(expanded), cfg); err != nil {
		return nil, g.Error(err, "could not parse config file")
	}
	cfg.unresolvedVars = unresolved

	if cfg.Defaults.Mode != "" {
		canonical, warn := normalizeMode(cfg.Defaults.Mode)
		if warn != "" {
			g.Warn("%s: defaults.mode: %s", name, warn)
		}
		if canonical == "ephemeral" {
			return nil, g.Error("%s: defaults.mode: ephemeral models are not supported; use view or table", name)
		}
		if !ValidModes[canonical] {
			return nil, g.Error("%s: unknown defaults.mode '%s'; expected one of: %s", name, cfg.Defaults.Mode, validModeNames())
		}
		cfg.Defaults.Mode = canonical
	}

	return cfg, nil
}

// configVarRe matches ${VAR} and ${VAR:-fallback}. Bare $VAR is not expanded.
var configVarRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// ExpandConfigVars expands ${VAR} and ${VAR:-fallback} in sling_build.yml text.
func ExpandConfigVars(text string) (string, []string) {
	return expandConfigVars(text)
}

// ExpandConfigVarsEnv is ExpandConfigVars with extra names checked before the process environment.
func ExpandConfigVarsEnv(text string, extra map[string]string) (string, []string) {
	return expandConfigVarsLookup(text, func(name string) (string, bool) {
		if extra != nil {
			if v, ok := extra[name]; ok && v != "" {
				return v, true
			}
		}
		return lookupProcessEnv(name)
	})
}

// lookupProcessEnv reads the process env. A host-isolated process has none to give.
func lookupProcessEnv(name string) (string, bool) {
	if env.HostIsolated() {
		return "", false
	}
	return os.LookupEnv(name)
}

// expandConfigVars expands ${VAR} and ${VAR:-fallback} in sling_build.yml text.
// Unset or empty variables without a fallback stay literal and are listed in unresolved.
func expandConfigVars(text string) (string, []string) {
	return expandConfigVarsLookup(text, lookupProcessEnv)
}

func expandConfigVarsLookup(text string, lookup func(string) (string, bool)) (out string, unresolved []string) {
	seen := map[string]bool{}
	out = configVarRe.ReplaceAllStringFunc(text, func(m string) string {
		sub := configVarRe.FindStringSubmatch(m)
		name := sub[1]
		rest := m[2+len(name):] // after `${NAME`
		hasFallback := strings.HasPrefix(rest, ":-")

		val, ok := lookup(name)
		if ok && val != "" {
			return val
		}
		if hasFallback {
			return sub[2]
		}
		if !seen[name] {
			seen[name] = true
			unresolved = append(unresolved, name)
		}
		return m
	})
	return out, unresolved
}

// UnresolvedConfigVars returns ${VAR} names that had no value and no fallback.
func (p *BuildProject) UnresolvedConfigVars() []string {
	if p == nil || p.Config == nil {
		return nil
	}
	return p.Config.unresolvedVars
}

// checkUnresolvedVars reports the first unresolved ${VAR} in a field that is
// in effect for this run. See D3 in the build-dev-ux plan.
func (p *BuildProject) checkUnresolvedVars(opts BuildOptions) error {
	if opts.SkipUnresolvedCheck {
		return nil
	}
	if err := p.Config.checkUnresolved(p.Mode, opts); err != nil {
		return err
	}
	for _, cfg := range p.ChildConfigs {
		if err := cfg.checkUnresolved(p.Mode, opts); err != nil {
			return err
		}
	}
	return nil
}

func (c *BuildConfig) checkUnresolved(mode string, opts BuildOptions) error {
	if c == nil || len(c.unresolvedVars) == 0 {
		return nil
	}

	// vars are always in effect
	for k, v := range c.Vars {
		s := cast.ToString(v)
		if name, ok := firstUnresolvedVar(s); ok {
			return unresolvedVarError("vars."+k, name, "")
		}
	}

	// target: only when the resolved value still holds a token
	if name, ok := firstUnresolvedVar(c.Target); ok {
		return unresolvedVarError("target", name, ",\nor pass --target <name>.")
	}

	if mode == "dev" && c.Dev != nil {
		if opts.Schema == "" {
			if name, ok := firstUnresolvedVar(c.Dev.Schema); ok {
				return unresolvedVarError("dev.schema", name, ",\nor pass --schema <name>.")
			}
		}
		if opts.Target == "" {
			if name, ok := firstUnresolvedVar(c.Dev.Target); ok {
				return unresolvedVarError("dev.target", name, ",\nor pass --target <name>.")
			}
		}
	}

	return nil
}

func firstUnresolvedVar(s string) (string, bool) {
	sub := configVarRe.FindStringSubmatch(s)
	if sub == nil {
		return "", false
	}
	return sub[1], true
}

func unresolvedVarError(field, name, extraHint string) error {
	return g.Error("sling_build.yml: %s uses ${%s} but %s is not set.\nSet it in ~/.sling/env.yaml under `env:`, export it in the shell%s", field, name, name, extraHint)
}

// mergeHookMaps produces a HookMap whose slices are the ordered concatenation
// of parent then child slices for each stage. All six stages are merged so
// this helper stays useful if more stages get wired into build execution.
func mergeHookMaps(parent, child sling.HookMap) sling.HookMap {
	appendAny := func(a, b []any) []any {
		if len(a) == 0 {
			return b
		}
		if len(b) == 0 {
			return a
		}
		out := make([]any, 0, len(a)+len(b))
		out = append(out, a...)
		out = append(out, b...)
		return out
	}
	return sling.HookMap{
		Start:     appendAny(parent.Start, child.Start),
		End:       appendAny(parent.End, child.End),
		Pre:       appendAny(parent.Pre, child.Pre),
		Post:      appendAny(parent.Post, child.Post),
		PreMerge:  appendAny(parent.PreMerge, child.PreMerge),
		PostMerge: appendAny(parent.PostMerge, child.PostMerge),
	}
}

// mergeConfigs merges a child config into a parent, returning a new merged config.
// vars are deep-merged, defaults are shallow-merged, all other fields replaced by child.
func mergeConfigs(parent, child *BuildConfig) *BuildConfig {
	if parent == nil {
		return child
	}
	if child == nil {
		return parent
	}

	merged := &BuildConfig{
		Target:         parent.Target,
		Dev:            parent.Dev,
		DbtProject:     parent.DbtProject,
		Defaults:       parent.Defaults,
		unresolvedVars: lo.Uniq(append(append([]string{}, parent.unresolvedVars...), child.unresolvedVars...)),
	}

	// Deep merge vars
	merged.Vars = make(map[string]any)
	for k, v := range parent.Vars {
		merged.Vars[k] = v
	}
	for k, v := range child.Vars {
		merged.Vars[k] = v
	}

	// Child overrides non-empty fields
	if child.Target != "" {
		merged.Target = child.Target
	}
	if child.Dev != nil {
		merged.Dev = child.Dev
	}
	if child.DbtProject != nil {
		merged.DbtProject = child.DbtProject
	}

	// Field-by-field defaults merge.
	// Scalars: child replaces if set. Tags: union+dedupe. Hooks: append (parent first).
	if child.Defaults.Mode != "" {
		merged.Defaults.Mode = child.Defaults.Mode
	}
	if child.Defaults.Schema != "" {
		merged.Defaults.Schema = child.Defaults.Schema
	}
	if child.Defaults.Database != "" {
		merged.Defaults.Database = child.Defaults.Database
	}
	if child.Defaults.UniqueKey != nil {
		merged.Defaults.UniqueKey = child.Defaults.UniqueKey
	}
	if child.Defaults.UpdateKey != "" {
		merged.Defaults.UpdateKey = child.Defaults.UpdateKey
	}
	if child.Defaults.MergeStrategy != "" {
		merged.Defaults.MergeStrategy = child.Defaults.MergeStrategy
	}
	if child.Defaults.Enabled != nil {
		merged.Defaults.Enabled = child.Defaults.Enabled
	}
	if child.Defaults.DropCascade != nil {
		merged.Defaults.DropCascade = child.Defaults.DropCascade
	}
	if child.Defaults.Engine != "" {
		merged.Defaults.Engine = child.Defaults.Engine
	}
	if child.Defaults.OrderBy != "" {
		merged.Defaults.OrderBy = child.Defaults.OrderBy
	}
	if len(child.Defaults.PartitionBy) > 0 {
		merged.Defaults.PartitionBy = child.Defaults.PartitionBy
	}
	if len(child.Defaults.ClusterBy) > 0 {
		merged.Defaults.ClusterBy = child.Defaults.ClusterBy
	}
	if child.Defaults.Transient != nil {
		merged.Defaults.Transient = child.Defaults.Transient
	}
	if child.Defaults.Unlogged != nil {
		merged.Defaults.Unlogged = child.Defaults.Unlogged
	}
	if child.Defaults.Dist != "" {
		merged.Defaults.Dist = child.Defaults.Dist
	}
	if len(child.Defaults.Sort) > 0 {
		merged.Defaults.Sort = child.Defaults.Sort
	}
	if child.Defaults.PrimaryKey != "" {
		merged.Defaults.PrimaryKey = child.Defaults.PrimaryKey
	}
	if child.Defaults.TTL != "" {
		merged.Defaults.TTL = child.Defaults.TTL
	}
	merged.Defaults.Settings = parent.Defaults.Settings.Merge(child.Defaults.Settings)
	if len(parent.Defaults.Tags)+len(child.Defaults.Tags) > 0 {
		merged.Defaults.Tags = lo.Uniq(append(append([]string(nil), parent.Defaults.Tags...), child.Defaults.Tags...))
	}
	merged.Defaults.Hooks = mergeHookMaps(parent.Defaults.Hooks, child.Defaults.Hooks)

	return merged
}

// discoverNestedConfigs finds child sling_build.yml files in subdirectories.
func discoverNestedConfigs(project *BuildProject) error {
	entries, err := os.ReadDir(project.Dir)
	if err != nil {
		return g.Error(err, "could not read directory")
	}

	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}

		childDir := filepath.Join(project.Dir, entry.Name())
		if childConfigPath, ok := FindConfigFile(childDir); ok {
			cfg, err := loadConfig(childConfigPath)
			if err != nil {
				return g.Error(err, "could not load %s", childConfigPath)
			}
			project.ChildConfigs[entry.Name()] = cfg
		}
	}

	return nil
}

// loadIndependentBuilds creates sub-projects when no root yml exists but children do.
func loadIndependentBuilds(project *BuildProject, cliOpts BuildOptions) (*BuildProject, error) {
	for childDir, childCfg := range project.ChildConfigs {
		subDir := filepath.Join(project.Dir, childDir)
		subProject := &BuildProject{
			Dir:           subDir,
			Config:        childCfg,
			Models:        make(map[string]*Model),
			Seeds:         make(map[string]*Seed),
			DefaultSchema: "public",
			ChildConfigs:  make(map[string]*BuildConfig),
		}

		applyCliOverrides(subProject, cliOpts)

		if err := discoverFiles(subProject); err != nil {
			return nil, g.Error(err, "could not discover files in %s", subDir)
		}

		warnMacroShadows(subProject)

		if err := validateUniqueNames(subProject); err != nil {
			return nil, err
		}

		if err := subProject.checkUnresolvedVars(cliOpts); err != nil {
			return nil, err
		}

		project.SubProjects = append(project.SubProjects, subProject)
	}

	return project, nil
}

// applyCliOverrides applies CLI flags over project config.
func applyCliOverrides(project *BuildProject, opts BuildOptions) {
	// Determine mode from config: dev block present → dev, otherwise prod
	project.Mode = "prod"
	if project.Config != nil && project.Config.Dev != nil {
		project.Mode = "dev"
		project.SchemaOverride = project.Config.Dev.Schema
	}

	// CLI overrides
	if opts.Prod {
		project.Mode = "prod"
		project.SchemaOverride = ""
	}
	if opts.Schema != "" {
		project.Mode = "dev"
		project.SchemaOverride = opts.Schema
	}

	// Resolve target: in dev mode, use dev.target if set
	if project.Config != nil && project.Mode == "dev" && project.Config.Dev != nil && project.Config.Dev.Target != "" {
		project.Config.Target = project.Config.Dev.Target
	}

	// --target overrides everything
	if opts.Target != "" && project.Config != nil {
		project.Config.Target = opts.Target
	} else if opts.Target != "" && project.Config == nil {
		project.Config = &BuildConfig{Target: opts.Target}
	}

	// Merge vars
	if project.Config != nil && len(opts.Vars) > 0 {
		if project.Config.Vars == nil {
			project.Config.Vars = make(map[string]any)
		}
		for k, v := range opts.Vars {
			project.Config.Vars[k] = v
		}
	}
}

// getDbtProjectConfig parses the dbt_project field which can be bool or DbtProjectConfig.
func getDbtProjectConfig(cfg *BuildConfig) *DbtProjectConfig {
	if cfg == nil || cfg.DbtProject == nil {
		return nil
	}

	switch v := cfg.DbtProject.(type) {
	case bool:
		if v {
			return &DbtProjectConfig{
				ModelsPath: "models",
				SeedsPath:  "seeds",
			}
		}
		return nil
	case map[string]any:
		dbtCfg := &DbtProjectConfig{
			ModelsPath: "models",
			SeedsPath:  "seeds",
		}
		if mp, ok := v["models_path"]; ok {
			dbtCfg.ModelsPath = cast.ToString(mp)
		}
		if sp, ok := v["seeds_path"]; ok {
			dbtCfg.SeedsPath = cast.ToString(sp)
		}
		return dbtCfg
	}

	return nil
}

// discoverFiles walks the project directory and populates Models and Seeds.
func discoverFiles(project *BuildProject) error {
	dbtCfg := getDbtProjectConfig(project.Config)

	if dbtCfg != nil {
		// dbt_project mode: scan models_path for .sql, seeds_path for seed files
		modelsDir := filepath.Join(project.Dir, dbtCfg.ModelsPath)
		seedsDir := filepath.Join(project.Dir, dbtCfg.SeedsPath)

		if err := walkForModels(project, modelsDir, modelsDir); err != nil {
			return err
		}
		if err := walkForSeeds(project, seedsDir, seedsDir); err != nil {
			return err
		}
	} else {
		// Flat mode: walk project root, classify by extension
		if err := walkFlat(project); err != nil {
			return err
		}
	}

	return nil
}

// skipNestedBuildDir reports whether dir is a nested project that parent
// discovery must ignore. Immediate children stay in the walk when -R is set
// so ChildConfigs still apply. Deeper nested projects and any nested project
// without -R are skipped (e.31 leftover probe/ dirs).
func skipNestedBuildDir(project *BuildProject, dir string) bool {
	if project == nil || dir == "" || dir == project.Dir {
		return false
	}
	if _, ok := FindConfigFile(dir); !ok {
		return false
	}
	if !project.Recursive {
		return true
	}
	rel, err := filepath.Rel(project.Dir, dir)
	if err != nil || rel == "." {
		return false
	}
	if !strings.Contains(rel, string(os.PathSeparator)) {
		return false
	}
	return true
}

// walkFlat discovers models and seeds in flat directory structure.
func walkFlat(project *BuildProject) error {
	return filepath.Walk(project.Dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		// Skip hidden files/dirs
		if strings.HasPrefix(info.Name(), ".") {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		// Skip directories (we'll process their contents)
		if info.IsDir() {
			if skipNestedBuildDir(project, path) {
				return filepath.SkipDir
			}
			return nil
		}

		// Skip config files
		if IsConfigFileName(info.Name()) {
			return nil
		}

		relPath, err := filepath.Rel(project.Dir, path)
		if err != nil {
			return g.Error(err, "could not get relative path")
		}

		ext := strings.ToLower(filepath.Ext(info.Name()))

		// Collect .macros.sql files
		if strings.HasSuffix(strings.ToLower(info.Name()), ".macros.sql") {
			relDir := filepath.ToSlash(filepath.Dir(relPath))
			return collectMacro(project, path, relDir)
		}

		if ext == ".sql" {
			return addModel(project, path, relPath)
		}

		if format, ok := seedExtensions[ext]; ok {
			return addSeed(project, path, relPath, format)
		}

		return nil
	})
}

// walkForModels discovers .sql model files under the given root.
func walkForModels(project *BuildProject, walkRoot, baseDir string) error {
	if _, err := os.Stat(walkRoot); os.IsNotExist(err) {
		return nil
	}

	return filepath.Walk(walkRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if strings.HasPrefix(info.Name(), ".") {
				return filepath.SkipDir
			}
			if skipNestedBuildDir(project, path) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(info.Name(), ".") || IsConfigFileName(info.Name()) {
			return nil
		}

		if strings.HasSuffix(strings.ToLower(info.Name()), ".macros.sql") {
			relPath, err := filepath.Rel(baseDir, path)
			if err != nil {
				return g.Error(err, "could not get relative path for macro")
			}
			relDir := filepath.ToSlash(filepath.Dir(relPath))
			return collectMacro(project, path, relDir)
		}

		ext := strings.ToLower(filepath.Ext(info.Name()))
		if ext == ".sql" {
			relPath, err := filepath.Rel(baseDir, path)
			if err != nil {
				return g.Error(err, "could not get relative path")
			}
			return addModel(project, path, relPath)
		}

		return nil
	})
}

// walkForSeeds discovers seed files under the given root.
func walkForSeeds(project *BuildProject, walkRoot, baseDir string) error {
	if _, err := os.Stat(walkRoot); os.IsNotExist(err) {
		return nil
	}

	return filepath.Walk(walkRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if strings.HasPrefix(info.Name(), ".") {
				return filepath.SkipDir
			}
			if skipNestedBuildDir(project, path) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(info.Name(), ".") || IsConfigFileName(info.Name()) {
			return nil
		}

		ext := strings.ToLower(filepath.Ext(info.Name()))
		if format, ok := seedExtensions[ext]; ok {
			relPath, err := filepath.Rel(baseDir, path)
			if err != nil {
				return g.Error(err, "could not get relative path")
			}
			return addSeed(project, path, relPath, format)
		}

		return nil
	})
}

// parseYAMLFrontmatter extracts YAML frontmatter from the leading comment of a
// SQL model file. The comment may use any of these styles:
//
//	/** name: my graph **/                       (doc-block, plain YAML)
//	/* {"name": "my graph"} */                   (block comment, JSON/flow)
//	-- {name: my graph}                          (single-line, flow)
//	-- { \n --   name: my graph \n -- }          (multi-line line-comment, flow)
//
// For the /** ... **/ style any valid YAML mapping is accepted (canonical form).
// For other styles, the comment must contain a YAML/JSON mapping starting with
// '{' so plain prose comments aren't misread as frontmatter (e.g. a "-- Pre-
// statement: setup" line that incidentally parses as a YAML map).
//
// On success the YAML is parsed into ModelConfig and the SQL after the comment
// is returned. If no frontmatter is detected the original SQL is returned
// unchanged.
func parseYAMLFrontmatter(sql string) (config ModelConfig, remainingSQL string, hasFrontmatter bool, err error) {
	trimmed := strings.TrimLeft(sql, " \t\r\n")
	if trimmed == "" {
		return ModelConfig{}, sql, false, nil
	}

	var yamlContent string
	var afterComment string
	// requireBraceObject is true for comment styles that don't have a strong
	// frontmatter signal (-- and /* */). Those need explicit '{' to be treated
	// as frontmatter, otherwise they're just regular comments.
	var requireBraceObject bool
	var detected bool

	switch {
	case strings.HasPrefix(trimmed, "/**"):
		// /** ... **/ doc-block: canonical, plain YAML allowed.
		closingIdx := strings.Index(trimmed[3:], "**/")
		if closingIdx < 0 {
			return ModelConfig{}, sql, false, nil
		}
		yamlContent = trimmed[3 : 3+closingIdx]
		afterComment = trimmed[3+closingIdx+3:]
		detected = true
		requireBraceObject = false

	case strings.HasPrefix(trimmed, "/*"):
		// /* ... */ block comment: must contain a {} object to be frontmatter.
		closingIdx := strings.Index(trimmed[2:], "*/")
		if closingIdx < 0 {
			return ModelConfig{}, sql, false, nil
		}
		yamlContent = trimmed[2 : 2+closingIdx]
		afterComment = trimmed[2+closingIdx+2:]
		detected = true
		requireBraceObject = true

	case strings.HasPrefix(trimmed, "--"):
		// Consecutive `-- ...` lines: must contain a {} object to be frontmatter.
		lines := strings.Split(trimmed, "\n")
		var contentLines []string
		consumed := 0
		for i, line := range lines {
			ltrim := strings.TrimLeft(line, " \t")
			if !strings.HasPrefix(ltrim, "--") {
				consumed = i
				break
			}
			body := strings.TrimPrefix(ltrim, "--")
			body = strings.TrimPrefix(body, " ")
			contentLines = append(contentLines, body)
			consumed = i + 1
		}
		yamlContent = strings.Join(contentLines, "\n")
		afterComment = strings.Join(lines[consumed:], "\n")
		detected = true
		requireBraceObject = true
	}

	if !detected {
		return ModelConfig{}, sql, false, nil
	}

	contentStripped := strings.TrimSpace(yamlContent)
	if contentStripped == "" {
		// Empty /** **/ → frontmatter present but empty config (preserves
		// existing behavior). Empty /* */ or -- block → not frontmatter.
		if requireBraceObject {
			return ModelConfig{}, sql, false, nil
		}
		return ModelConfig{}, stripLeadingNewline(afterComment), true, nil
	}

	if requireBraceObject && !strings.HasPrefix(contentStripped, "{") {
		// Looks like a regular comment — pass through unchanged.
		return ModelConfig{}, sql, false, nil
	}

	// Validate that the content is actually a YAML mapping (not a scalar or
	// list). For required-brace styles a parse failure means "regular comment",
	// not frontmatter.
	var asMap map[string]any
	if mapErr := yaml.Unmarshal([]byte(yamlContent), &asMap); mapErr != nil {
		if requireBraceObject {
			return ModelConfig{}, sql, false, nil
		}
		return ModelConfig{}, sql, false, g.Error(mapErr, "could not parse YAML frontmatter")
	}
	if asMap == nil {
		// Scalar/null — treat as regular comment for require-brace styles, or
		// empty config for /** **/ style.
		if requireBraceObject {
			return ModelConfig{}, sql, false, nil
		}
		return ModelConfig{}, stripLeadingNewline(afterComment), true, nil
	}

	cfg := ModelConfig{}
	if err := yaml.Unmarshal([]byte(yamlContent), &cfg); err != nil {
		return ModelConfig{}, sql, false, g.Error(err, "could not parse YAML frontmatter")
	}

	if cfg.PreHook != "" || cfg.PostHook != "" {
		return ModelConfig{}, sql, false, g.Error("pre_hook/post_hook are not supported in sling build frontmatter. Use hooks.start/hooks.end instead.\nSee https://docs.slingdata.io/concepts/sling-build for details")
	}

	return cfg, stripLeadingNewline(afterComment), true, nil
}

// stripLeadingNewline removes a single leading \n or \r\n.
func stripLeadingNewline(s string) string {
	if strings.HasPrefix(s, "\r\n") {
		return s[2:]
	}
	if strings.HasPrefix(s, "\n") {
		return s[1:]
	}
	return s
}

// addModel creates a Model from a file and adds it to the project.
func addModel(project *BuildProject, absPath, relPath string) error {
	rawSQL, err := os.ReadFile(absPath)
	if err != nil {
		return g.Error(err, "could not read model file: %s", absPath)
	}

	identity := identityFromPath(relPath, project.Mode, project.SchemaOverride, project.DefaultSchema)
	prodIdentity := identityFromPath(relPath, "prod", "", project.DefaultSchema)
	name := identity.Name

	// Apply merged defaults (root + child sling_build.yml) for this file's location.
	defaults := effectiveDefaults(project, relPath)
	modelConfig := ModelConfig{
		Mode:          defaults.Mode,
		Schema:        defaults.Schema,
		Tags:          append([]string(nil), defaults.Tags...),
		UniqueKey:     defaults.UniqueKey,
		UpdateKey:     defaults.UpdateKey,
		MergeStrategy: defaults.MergeStrategy,
		Enabled:       defaults.Enabled,
		Hooks:         defaults.Hooks,
		DropCascade:   defaults.DropCascade,
		Engine:        defaults.Engine,
		OrderBy:       defaults.OrderBy,
		PartitionBy:   defaults.PartitionBy,
		ClusterBy:     defaults.ClusterBy,
		Transient:     defaults.Transient,
		Unlogged:      defaults.Unlogged,
		Dist:          defaults.Dist,
		Sort:          defaults.Sort,
		PrimaryKey:    defaults.PrimaryKey,
		TTL:           defaults.TTL,
		Settings:      defaults.Settings.Merge(ModelSettings{}),
	}

	// Parse YAML frontmatter (canonical config declaration)
	sqlContent := string(rawSQL)
	hasFrontmatter := false
	fmConfig, remaining, hasFM, fmErr := parseYAMLFrontmatter(sqlContent)
	if fmErr != nil {
		return g.Error(fmErr, "model '%s'", name)
	}
	if hasFM {
		hasFrontmatter = true
		sqlContent = remaining
		// Frontmatter overrides defaults (non-zero fields only).
		// Tags and Hooks layer additively on top of defaults instead of replacing.
		if fmConfig.Mode != "" {
			modelConfig.Mode = fmConfig.Mode
		}
		if fmConfig.UniqueKey != nil {
			modelConfig.UniqueKey = fmConfig.UniqueKey
		}
		if fmConfig.MergeStrategy != "" {
			modelConfig.MergeStrategy = fmConfig.MergeStrategy
		}
		if fmConfig.UpdateKey != "" {
			modelConfig.UpdateKey = fmConfig.UpdateKey
		}
		if len(fmConfig.Tags) > 0 {
			modelConfig.Tags = lo.Uniq(append(modelConfig.Tags, fmConfig.Tags...))
		}
		modelConfig.Hooks = mergeHookMaps(modelConfig.Hooks, fmConfig.Hooks)
		if fmConfig.Schema != "" {
			modelConfig.Schema = fmConfig.Schema
		}
		if fmConfig.Database != "" {
			modelConfig.Database = fmConfig.Database
		}
		if fmConfig.Enabled != nil {
			modelConfig.Enabled = fmConfig.Enabled
		}
		if fmConfig.Engine != "" {
			modelConfig.Engine = fmConfig.Engine
		}
		if fmConfig.OrderBy != "" {
			modelConfig.OrderBy = fmConfig.OrderBy
		}
		if len(fmConfig.PartitionBy) > 0 {
			modelConfig.PartitionBy = fmConfig.PartitionBy
		}
		if len(fmConfig.ClusterBy) > 0 {
			modelConfig.ClusterBy = fmConfig.ClusterBy
		}
		if fmConfig.Transient != nil {
			modelConfig.Transient = fmConfig.Transient
		}
		if fmConfig.Unlogged != nil {
			modelConfig.Unlogged = fmConfig.Unlogged
		}
		if fmConfig.Dist != "" {
			modelConfig.Dist = fmConfig.Dist
		}
		if len(fmConfig.Sort) > 0 {
			modelConfig.Sort = fmConfig.Sort
		}
		if fmConfig.PrimaryKey != "" {
			modelConfig.PrimaryKey = fmConfig.PrimaryKey
		}
		if fmConfig.TTL != "" {
			modelConfig.TTL = fmConfig.TTL
		}
		modelConfig.Settings = modelConfig.Settings.Merge(fmConfig.Settings)
		if fmConfig.Range != nil {
			modelConfig.Range = fmConfig.Range
		}
		if fmConfig.DropCascade != nil {
			modelConfig.DropCascade = fmConfig.DropCascade
		}
		if fmConfig.Rewrite != nil {
			modelConfig.Rewrite = fmConfig.Rewrite
		}
		if len(fmConfig.Tests) > 0 {
			modelConfig.Tests = fmConfig.Tests
		}
		if fmConfig.Materialized != "" {
			modelConfig.Materialized = fmConfig.Materialized
		}
	}

	// Schema and database overrides from defaults or frontmatter.
	// ProdFullTableName keeps the folder-derived schema: it exists as the
	// prod-mode reference for SQL ref() matching. Its database follows the
	// same resolution, since database is never folder-derived.
	if modelConfig.Schema != "" {
		identity.Schema = modelConfig.Schema
	}
	identity.Database = resolveDatabase(project, modelConfig.Database, defaults.Database)
	prodIdentity.Database = prodDatabase(project, modelConfig.Database, defaults.Database)
	if modelConfig.Database == "" {
		modelConfig.Database = identity.Database
	}

	// Detect incremental pattern (dbt-style vs sling-native). Errors at load time
	// if the model mixes both patterns.
	style, styleErr := detectModelStyle(sqlContent)
	if styleErr != nil {
		return g.Error(styleErr, "model '%s'", name)
	}

	model := &Model{
		Name:              name,
		FilePath:          absPath,
		RelPath:           relPath,
		Schema:            identity.Schema,
		Database:          identity.Database,
		FullTableName:     identity.FullName(),
		ProdFullTableName: prodIdentity.FullName(),
		RawSQL:            sqlContent,
		Config:            modelConfig,
		HasFrontmatter:    hasFrontmatter,
		Style:             style,
	}

	if err := validateModel(model); err != nil {
		return err
	}

	if existing, ok := project.Models[name]; ok {
		return g.Error("duplicate model name '%s': found in both '%s' and '%s'", name, existing.RelPath, relPath)
	}

	project.Models[name] = model
	return nil
}

// addSeed creates a Seed from a file and adds it to the project.
func addSeed(project *BuildProject, absPath, relPath, format string) error {
	identity := identityFromPath(relPath, project.Mode, project.SchemaOverride, project.DefaultSchema)
	prodIdentity := identityFromPath(relPath, "prod", "", project.DefaultSchema)

	// Seeds only honor defaults.schema and defaults.database from the merged
	// config — no tags, enabled, hooks, or unique_key semantics apply to seeds.
	defaults := effectiveDefaults(project, relPath)
	if defaults.Schema != "" {
		identity.Schema = defaults.Schema
	}
	identity.Database = resolveDatabase(project, "", defaults.Database)
	prodIdentity.Database = prodDatabase(project, "", defaults.Database)

	seed := &Seed{
		Name:              identity.Name,
		FilePath:          absPath,
		RelPath:           relPath,
		Schema:            identity.Schema,
		Database:          identity.Database,
		FullTableName:     identity.FullName(),
		ProdFullTableName: prodIdentity.FullName(),
		Format:            format,
	}

	if existing, ok := project.Seeds[identity.Name]; ok {
		return g.Error("duplicate seed name '%s': found in both '%s' and '%s'", identity.Name, existing.RelPath, relPath)
	}

	project.Seeds[identity.Name] = seed
	return nil
}

// resolveDatabase returns the database for the current mode. An explicit
// front-matter value always wins. Otherwise dev mode uses dev.database when
// set, and both modes fall back to defaults.database.
func resolveDatabase(project *BuildProject, frontmatter, defaultDatabase string) string {
	if frontmatter != "" {
		return frontmatter
	}
	if project.Mode == "dev" && project.Config != nil && project.Config.Dev != nil && project.Config.Dev.Database != "" {
		return project.Config.Dev.Database
	}
	return defaultDatabase
}

// prodDatabase returns the database used for the prod-mode reference name.
func prodDatabase(project *BuildProject, frontmatter, defaultDatabase string) string {
	if frontmatter != "" {
		return frontmatter
	}
	return defaultDatabase
}

// TableIdentity is the resolved warehouse location of a model or seed.
type TableIdentity struct {
	Name     string // file stem
	Schema   string
	Database string // optional; three-part dialects only
}

// FullName returns [database.]schema.name.
func (t TableIdentity) FullName() string {
	if t.Database != "" {
		return t.Database + "." + t.Schema + "." + t.Name
	}
	return t.Schema + "." + t.Name
}

// identityFromPath derives the table identity from a relative file path.
// The file stem is the table name. In prod mode the first folder is the
// schema. In dev mode the schema is the override. Deeper folders organize
// files only; they do not change the name.
func identityFromPath(relPath, mode, schemaOverride, defaultSchema string) TableIdentity {
	parts := strings.Split(filepath.ToSlash(relPath), "/")

	fileName := parts[len(parts)-1]
	name := strings.TrimSuffix(fileName, filepath.Ext(fileName))
	dirParts := parts[:len(parts)-1]

	schema := defaultSchema
	switch {
	case mode == "dev":
		schema = schemaOverride
	case len(dirParts) > 0:
		schema = dirParts[0]
	}

	return TableIdentity{Name: name, Schema: schema}
}

// validateUniqueNames checks that there are no duplicate names across models and seeds.
func validateUniqueNames(project *BuildProject) error {
	seen := make(map[string]string) // name -> "model" or "seed"

	for name := range project.Models {
		if existing, ok := seen[name]; ok {
			return g.Error("duplicate name '%s': found as both %s and model", name, existing)
		}
		seen[name] = "model"
	}

	for name := range project.Seeds {
		if existing, ok := seen[name]; ok {
			return g.Error("duplicate name '%s': found as both %s and seed", name, existing)
		}
		seen[name] = "seed"
	}

	return nil
}

// effectiveDefaults returns the merged BuildDefaults that apply to the file at relPath.
// It is the single source of truth for "what defaults apply to this file" and is
// reusable by both addModel and addSeed.
func effectiveDefaults(project *BuildProject, relPath string) BuildDefaults {
	relDir := filepath.Dir(relPath)
	if relDir == "." {
		relDir = ""
	}
	cfg := project.GetEffectiveConfig(relDir)
	if cfg == nil {
		return BuildDefaults{}
	}
	return cfg.Defaults
}

// GetConfig returns the project root config, creating it when absent.
func (p *BuildProject) GetConfig() *BuildConfig {
	if p == nil {
		return &BuildConfig{}
	}
	if p.Config == nil {
		p.Config = &BuildConfig{}
	}
	return p.Config
}

// GetEffectiveConfig returns the merged config for the project, applying child overrides.
func (p *BuildProject) GetEffectiveConfig(dir string) *BuildConfig {
	if dir == "" || dir == "." {
		return p.Config
	}

	parts := strings.Split(dir, string(filepath.Separator))
	if len(parts) > 0 {
		if childCfg, ok := p.ChildConfigs[parts[0]]; ok {
			return mergeConfigs(p.Config, childCfg)
		}
	}

	return p.Config
}

// AllNames returns a sorted list of all model and seed names.
func (p *BuildProject) AllNames() []string {
	names := make([]string, 0, len(p.Models)+len(p.Seeds))
	for name := range p.Models {
		names = append(names, name)
	}
	for name := range p.Seeds {
		names = append(names, name)
	}
	return lo.Uniq(names)
}

// LookupFullTableName returns the full table name for a given model or seed name.
func (p *BuildProject) LookupFullTableName(name string) (string, bool) {
	ref, err := p.ResolveName(name)
	if err != nil || ref == nil {
		return "", false
	}
	return ref.FullTableName, true
}

// prodNameEntry maps a prod-mode name to its model/seed name and current-mode FullTableName.
type prodNameEntry struct {
	Name          string // model or seed name
	FullTableName string // current-mode full table name
}

// BuildProdNameIndex builds a lookup map from lowercased prod FullTableName (and unqualified name)
// to the model/seed entry. Qualified names take priority over unqualified for the same key.
func (p *BuildProject) BuildProdNameIndex() map[string]prodNameEntry {
	index := make(map[string]prodNameEntry)

	// First pass: add unqualified names (lower priority)
	for _, m := range p.Models {
		key := strings.ToLower(m.Name)
		index[key] = prodNameEntry{Name: m.Name, FullTableName: m.FullTableName}
	}
	for _, s := range p.Seeds {
		key := strings.ToLower(s.Name)
		index[key] = prodNameEntry{Name: s.Name, FullTableName: s.FullTableName}
	}

	// Second pass: add qualified prod names (higher priority, overwrites unqualified if same key)
	for _, m := range p.Models {
		key := strings.ToLower(m.ProdFullTableName)
		index[key] = prodNameEntry{Name: m.Name, FullTableName: m.FullTableName}
	}
	for _, s := range p.Seeds {
		key := strings.ToLower(s.ProdFullTableName)
		index[key] = prodNameEntry{Name: s.Name, FullTableName: s.FullTableName}
	}

	return index
}

// =============================================================================
// Seed Loading
// =============================================================================

// LoadSeed loads a seed file into the target database using the existing
// sling task infrastructure. This gets CSV/JSON/Parquet parsing, type inference,
// bulk loading, and all 30+ connectors for free. Seeds always use full-refresh.
func LoadSeed(seed *Seed, connName string, fullRefresh bool) (rows, bytes uint64, err error) {
	_ = fullRefresh // seeds always full-refresh; kept for call-site clarity

	// Build source connection using file:// prefix for the directory
	sourceDir := filepath.Dir(seed.FilePath)
	sourceFile := filepath.Base(seed.FilePath)

	cfg := &sling.Config{
		Source: sling.Source{
			Conn:    "file://" + sourceDir,
			Stream:  sourceFile,
			Options: &sling.SourceOptions{},
		},
		Target: sling.Target{
			Conn:   connName,
			Object: seed.FullTableName,
		},
		Mode: sling.FullRefreshMode,
	}

	task := sling.NewTask("", cfg)
	if task.Err != nil {
		return 0, 0, g.Error(task.Err, "could not create task for seed '%s'", seed.Name)
	}

	if err := task.Execute(); err != nil {
		return 0, 0, g.Error(err, "could not load seed '%s' into %s", seed.Name, seed.FullTableName)
	}

	inBytes, _ := task.GetBytes()
	return task.GetCount(), inBytes, nil
}

// MakeSeedConfig creates a sling.Config for loading a seed file
// without executing it. Useful for testing and compile mode.
func MakeSeedConfig(seed *Seed, connName string) *sling.Config {
	sourceDir := filepath.Dir(seed.FilePath)
	sourceFile := filepath.Base(seed.FilePath)

	return &sling.Config{
		Source: sling.Source{
			Conn:    "file://" + sourceDir,
			Stream:  sourceFile,
			Options: &sling.SourceOptions{},
		},
		Target: sling.Target{
			Conn:   connName,
			Object: seed.FullTableName,
		},
		Mode: sling.FullRefreshMode,
	}
}
