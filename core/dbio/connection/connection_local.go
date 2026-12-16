package connection

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/flarco/g"
	cmap "github.com/orcaman/concurrent-map/v2"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/api"
	"github.com/slingdata-io/sling-cli/core/dbio/database"
	"github.com/slingdata-io/sling-cli/core/dbio/filesys"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
	"gopkg.in/yaml.v2"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type ConnEntry struct {
	Name        string     `json:"name"`
	Description string     `json:"description"`
	Source      string     `json:"source"`
	Connection  Connection `json:"connection"`
}

type ConnEntries []ConnEntry

func (ce ConnEntries) Names() (names []string) {
	for _, conn := range ce {
		names = append(names, conn.Name)
	}
	return names
}

func (ce ConnEntries) Get(name string) ConnEntry {
	for _, conn := range ce {
		if strings.EqualFold(conn.Name, name) {
			// the caller that opens the connection gets the ResolveType error
			if err := conn.Connection.ResolveType(context.Background()); err == nil {
				conn.Description = conn.Connection.Type.NameLong()
			}
			return conn
		}
	}
	return ConnEntry{}
}

func (ce ConnEntries) List() (fields []string, rows [][]any) {
	fields = []string{"Conn Name", "Conn Type", "Source"}
	for _, conn := range ce {
		rows = append(rows, []any{conn.Name, conn.Description, conn.Source})
	}
	return fields, rows
}

func (ce ConnEntries) Discover(name string, opt *DiscoverOptions) (nodes filesys.FileNodes, schemata database.Schemata, endpoints api.Endpoints, err error) {
	conn := ce.Get(name)
	if conn.Name == "" {
		return nodes, schemata, endpoints, g.Error("Invalid Connection name: %s. Make sure it is created. See https://docs.slingdata.io/sling-cli/environment", name)
	}

	defer conn.Connection.Close()
	_, nodes, schemata, endpoints, err = conn.Connection.Discover(opt)
	return
}

// Test keeps its signature: it builds the options from the SLING_TEST_* env
// vars and calls TestWithOptions, so the CLI does not change.
func (ce ConnEntries) Test(name string) (ok bool, err error) {
	return ce.TestWithOptions(context.Background(), name, testOptionsFromEnv())
}

// TestWithOptions tests the named connection with opts. When opts.SpecFile is
// set, it overlays that spec file on the connection's spec for this test only.
func (ce ConnEntries) TestWithOptions(ctx context.Context, name string, opts TestOptions) (ok bool, err error) {
	if opts.SpecFile != "" {
		entries, err := ce.withSpecFile(name, opts.SpecFile)
		if err != nil {
			return false, err
		}
		ce = entries
	}

	conn := ce.Get(name)
	if conn.Name == "" {
		return ok, g.Error("Invalid Connection name: %s. Make sure it is created. See https://docs.slingdata.io/sling-cli/environment", name)
	}
	defer conn.Connection.Close()
	ok, err = conn.Connection.TestWithOptions(ctx, opts)
	return
}

// withSpecFile returns a copy of entries where the named connection's spec
// points at specFile (a relative path resolves against the working directory).
// The original entries stay untouched.
func (ce ConnEntries) withSpecFile(name, specFile string) (ConnEntries, error) {
	absSpec := specFile
	if !filepath.IsAbs(absSpec) {
		wd, err := os.Getwd()
		if err != nil {
			return nil, g.Error(err, "could not resolve spec file path: %s", specFile)
		}
		absSpec = filepath.Join(wd, absSpec)
	}
	if _, err := os.Stat(absSpec); err != nil {
		return nil, g.Error(err, "spec file not found: %s", absSpec)
	}

	out := make(ConnEntries, len(ce))
	copy(out, ce)
	for i := range out {
		if !strings.EqualFold(out[i].Name, name) {
			continue
		}

		data := make(map[string]any, len(out[i].Connection.Data)+1)
		for k, v := range out[i].Connection.Data {
			data[k] = v
		}
		data["spec"] = "file://" + absSpec

		conn, err := NewConnection(out[i].Connection.Name, out[i].Connection.Type, data)
		if err != nil {
			return nil, g.Error(err, "could not overlay spec file on connection %s", name)
		}
		out[i].Connection = conn
		return out, nil
	}
	return nil, g.Error("Invalid Connection name: %s. Make sure it is created.", name)
}

var (
	localConns    ConnEntries
	localConnsTs  time.Time
	envFileWarned sync.Map // env file paths already warned as invalid or repaired
	dbtWarned     sync.Map // dbt output names already warned as failed
)

// localConnsLoadErrs holds the load failures of the last cached GetLocalConns
// refresh, keyed by upper-case connection name.
var localConnsLoadErrs = struct {
	sync.Mutex
	m map[string]error
}{}

// LocalConnLoadError returns why the named connection did not load in the last
// cached refresh of GetLocalConns, or nil.
func LocalConnLoadError(name string) error {
	localConnsLoadErrs.Lock()
	defer localConnsLoadErrs.Unlock()
	return localConnsLoadErrs.m[strings.ToUpper(name)]
}

func GetLocalConns(options ...any) ConnEntries {
	force := false

	for _, option := range options {
		if opt, ok := option.(bool); ok {
			force = opt
		}
	}

	if force {
		// force refresh
	} else if time.Since(localConnsTs).Seconds() < 10 {
		return localConns // caching to not re-read from disk. once every 10s
	}

	connsMap := map[string]ConnEntry{}
	failed := map[string]error{}

	// local disk connection
	conn, _ := NewConnection("LOCAL", dbio.TypeFileLocal, g.M("type", "file"))
	c := ConnEntry{
		Name:        "LOCAL",
		Description: dbio.TypeFileLocal.NameLong(),
		Source:      "built-in",
		Connection:  conn,
	}
	connsMap[c.Name] = c

	// get dbt connections
	dbtConns, dbtFailed, err := ReadDbtConnections()
	if !g.LogError(err) {
		for _, conn := range dbtConns {
			c := ConnEntry{
				Name:        strings.ToUpper(conn.Info().Name),
				Description: conn.GetType().NameLong(),
				Source:      "dbt profiles yaml",
				Connection:  conn,
			}
			c.Name = strings.ReplaceAll(c.Name, "/", "_")
			c.Connection.Name = strings.ReplaceAll(c.Connection.Name, "/", "_")
			connsMap[c.Name] = c
		}
		for name, err := range dbtFailed {
			name = strings.ReplaceAll(strings.ToUpper(name), "/", "_")
			failed[name] = err
			var unknown *dbtUnknownAdapterError
			if errors.As(err, &unknown) {
				g.Debug("skipped dbt output %s: %s", name, g.ErrMsgSimple(err))
			} else if _, warned := dbtWarned.LoadOrStore(name, true); !warned {
				g.Warn("could not load dbt output %s: %s", name, strings.TrimSpace(g.ErrMsgSimple(err)))
			}
		}
	}

	if envFilePath := env.GetEnvFilePath(env.HomeDir); g.PathExists(envFilePath) {
		ef := env.LoadEnvFile(envFilePath)
		if _, warned := envFileWarned.Load(envFilePath); !warned {
			if err := ef.CheckFile(); err != nil {
				envFileWarned.Store(envFilePath, true)
				g.Warn("ignoring connections in env file: %s", g.ErrMsgSimple(err))
			} else if ef.Repaired {
				envFileWarned.Store(envFilePath, true)
				g.Warn("%s has tab or non-breaking-space indentation. sling reads it as spaces. The next `sling conns set` saves the fix.", envFilePath)
			}
		}
		m := g.M()
		g.JSONConvert(ef, &m)
		profileConns, profileFailed := readConnections(m)
		maps.Copy(failed, profileFailed)
		for _, conn := range profileConns {
			c := ConnEntry{
				Name:        strings.ToUpper(conn.Info().Name),
				Description: conn.GetType().NameLong(),
				Source:      "sling env yaml",
				Connection:  conn,
			}
			connsMap[c.Name] = c
		}
	}

	// env.yaml as an Environment variable
	if content := os.Getenv("ENV_YAML"); content != "" {
		ef, err := env.LoadSlingEnvFileBody(content)
		if err != nil {
			g.LogError(g.Error(err, "could not parse ENV_YAML content"))
		} else {
			m := g.M()
			g.JSONConvert(ef, &m)
			profileConns, profileFailed := readConnections(m)
			maps.Copy(failed, profileFailed)
			for _, conn := range profileConns {
				c := ConnEntry{
					Name:        strings.ToUpper(conn.Info().Name),
					Description: conn.GetType().NameLong(),
					Source:      "env-var env yaml",
					Connection:  conn,
				}
				connsMap[c.Name] = c
			}
		}
	}

	// Environment variables
	envMap := env.LoadDotEnvSling()
	for key, val := range g.KVArrToMap(os.Environ()...) {
		var conn Connection

		_, fromDotEnv := envMap[key]

		// try to decode base64
		payload := g.M()
		err := json.Unmarshal([]byte(val), &payload)
		if eVal, ok := payload["base64"]; ok && err == nil && eVal != nil {
			dVal, err := base64.StdEncoding.DecodeString(val)
			if err == nil {
				val = string(dVal)
			}
		} else if strings.HasPrefix(val, "base64:") && strings.HasSuffix(val, ":46esab") {
			val = strings.TrimPrefix(strings.TrimSuffix(val, ":46esab"), "base64:")
			dVal, err := base64.StdEncoding.DecodeString(val)
			if err == nil {
				val = string(dVal)
			}
		}

		// embedded JSON/YAML payload
		payload = g.M()
		err = yaml.Unmarshal([]byte(val), &payload)
		if cType, ok := payload["type"]; ok && err == nil {
			conn, err = NewConnectionFromMap(g.M("name", key, "type", cType, "data", payload))
			if err != nil {
				e := g.F("could not parse env payload %s: %s", key, g.ErrMsgSimple(err))
				g.Warn(e)
				failed[strings.ToUpper(key)] = err
				continue
			}
		} else if url, ok := payload["url"]; ok && err == nil {
			cType := SchemeType(cast.ToString(url))
			conn, err = NewConnectionFromMap(g.M("name", key, "type", cType, "data", payload))
			if err != nil {
				e := g.F("could not parse env payload %s: %s", key, g.ErrMsgSimple(err))
				g.Warn(e)
				failed[strings.ToUpper(key)] = err
				continue
			}
		} else {
			// Parse URL
			if !strings.Contains(val, "://") || strings.Contains(val, "{") || strings.Contains(val, "[") || strings.Contains(val, "\n") {
				continue
			}

			key = strings.ToUpper(key)
			conn, err = NewConnectionFromURL(key, val)
			if err != nil {
				e := g.F("could not parse %s: %s", key, g.ErrMsgSimple(err))
				g.Warn(e)
				failed[strings.ToUpper(key)] = err
				continue
			}
		}

		if conn.Type.NameLong() == "" || conn.Info().Type == dbio.TypeUnknown || conn.Info().Type == dbio.TypeFileHTTP || string(conn.Info().Type) == "https" {
			continue
		}

		c := ConnEntry{
			Name:        conn.Info().Name,
			Description: conn.GetType().NameLong(),
			Source:      lo.Ternary(fromDotEnv, "sling dot-env", "env variable"),
			Connection:  conn,
		}
		if exC, ok := connsMap[c.Name]; ok {
			g.Debug(
				"conn credentials of %s from %s overwritten by env var %s",
				exC.Name, exC.Source, c.Name,
			)
		}
		connsMap[c.Name] = c
	}

	// a later source may have loaded the connection
	for name := range failed {
		if _, ok := connsMap[name]; ok {
			delete(failed, name)
		}
	}

	connArr := ConnEntries(lo.Values(connsMap))

	// inject any additional API OAuth secrets
	connArr = injectOAuthSecrets(connArr)

	sort.Slice(connArr, func(i, j int) bool {
		return cast.ToString(connArr[i].Name) < cast.ToString(connArr[j].Name)
	})

	localConnsTs = time.Now()
	localConns = connArr
	localConnsLoadErrs.Lock()
	localConnsLoadErrs.m = failed
	localConnsLoadErrs.Unlock()
	iop.LocalConnections = cmap.New[map[string]any]()
	for name, entry := range connsMap {
		iop.LocalConnections.Set(strings.ToLower(name), entry.Connection.Data)
	}

	return connArr
}

func injectOAuthSecrets(connArr ConnEntries) ConnEntries {

	oauthMap := env.GetOAuthMap()
	for i, entry := range connArr {
		secrets := cast.ToStringMap(connArr[i].Connection.Data["secrets"])
		specConnector := entry.Connection.DataS(true)["spec"]
		if connData, ok := env.OAuthApps(oauthMap).For(specConnector); ok {
			for k, v := range connData {
				if _, ok := secrets[k]; !ok {
					secrets[k] = v // write if not exist
				}
			}
			connArr[i].Connection.Data["secrets"] = secrets // update secrets
		}
	}
	oauthMap = nil

	return connArr
}

// NewConnectionFromEntry builds a connection from the raw props of one env.yaml
// entry, the same way ReadConnectionsEnv does: refs expand with the env file
// rules, and the type stays in the data.
func NewConnectionFromEntry(name string, props map[string]any) (Connection, error) {
	data := env.ExpandEntry(props)

	Type := cast.ToString(data["type"])
	if connType, ok := dbio.ValidateType(Type); ok {
		Type = connType.String() // normalize, e.g. "POSTGRES" -> "postgres"
	}

	return NewConnectionFromMap(
		g.M("name", name, "data", data, "type", Type),
	)
}

func LocalFileConnEntry() ConnEntry {
	c, _ := NewConnection("LOCAL", "file", nil)
	return ConnEntry{
		Name:       "LOCAL",
		Source:     "built-in",
		Connection: c,
	}
}

type EnvFileConns struct {
	Name    string
	EnvFile *env.EnvFile
}

// SetOptions controls SetValidated.
type SetOptions struct {
	// RejectLiteralSecrets refuses secret fields (and nested secrets values)
	// that are not ${VAR} refs. The GUI path promotes literals first
	// (PromoteLiteralSecrets) and then sets this as a backstop.
	RejectLiteralSecrets bool
	// AllowOverwrite permits replacing an existing connection entry.
	AllowOverwrite bool
	// RequireExisting makes a missing connection entry an error.
	RequireExisting bool
	// EnvUpdates, when non-empty, are written under `env:` in the same save
	// as the connection entry (one write).
	EnvUpdates map[string]any
	// AllowEnvOverwrite permits replacing existing env: values.
	AllowEnvOverwrite bool
	// Replace treats props as the full entry: keys that props does not pass
	// are removed from the stored entry. Without it the entry is merged, and
	// omitted keys are kept (the CLI contract). Secret refs of stored fields
	// are still preserved either way (PreserveRefs).
	Replace bool
}

// Get returns the raw (unexpanded) props of one connection from the env file,
// plus whether it exists in this specific file. Unlike ConnectionEntries, it
// does not go through LoadSlingEnvFile / ReadConnections, so ${VAR} refs stay
// refs and a resolved secret can never be surfaced.
func (ec *EnvFileConns) Get(name string) (props map[string]any, found bool) {
	if ec.EnvFile == nil || strings.TrimSpace(name) == "" {
		return nil, false
	}
	raw, err := ec.EnvFile.RawConnections()
	if err != nil {
		return nil, false
	}
	for k, v := range raw {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return nil, false
}

// SetValidated is Set + validation/drop-guards, used by the GUI path and by
// Set. It merges over the raw on-disk entry (not the expanded struct),
// validates the name and type, and writes through env.EnvFileEditor: ${VAR}
// refs are never expanded onto disk, and lines that do not change stay as
// they are.
func (ec *EnvFileConns) SetValidated(name string, props map[string]any, opts SetOptions) (err error) {
	if ec.EnvFile == nil {
		return g.Error("env file is not set")
	}
	if strings.TrimSpace(name) == "" {
		return g.Error("name is blank")
	}
	name = strings.ToUpper(strings.TrimSpace(name))
	if err = env.ValidateKey(name); err != nil {
		return err
	}
	if props == nil {
		return g.Error("no properties provided for connection %s", name)
	}

	existing, exists := ec.Get(name)
	if exists {
		if !opts.AllowOverwrite {
			return g.Error("connection %s already exists", name)
		}
		if !opts.Replace {
			props = MergeConnProps(existing, props)
		}
	} else if opts.RequireExisting {
		return g.Error("did not find connection `%s`", name)
	}

	if err = NormalizeConnProps(props); err != nil {
		return err
	}

	// keep on-disk refs when a literal equals the ref's expansion
	if exists {
		PreserveRefs(existing, props)
	}

	if err = ValidateConnProps(name, props); err != nil {
		return err
	}

	if opts.RejectLiteralSecrets {
		if err = RejectLiteralSecrets(name, props); err != nil {
			return err
		}
	}

	if len(opts.EnvUpdates) > 0 {
		if err = ec.checkEnvOverwrite(opts.EnvUpdates, opts.AllowEnvOverwrite); err != nil {
			return err
		}
	}

	// write through the node-level editor, so ${VAR} refs are never expanded
	// onto disk. In Replace mode the entry is rebuilt from props (keys props
	// does not pass are dropped); otherwise the entry is merged.
	e, err := env.LoadEnvEditor(ec.EnvFile.Path)
	if err != nil {
		return err
	}
	if err = e.Set(name, props, env.EditOptions{
		Replace:           opts.Replace,
		AllowOverwrite:    true,
		EnvUpdates:        opts.EnvUpdates,
		AllowEnvOverwrite: opts.AllowEnvOverwrite,
	}); err != nil {
		return err
	}
	if err = e.Save(""); err != nil {
		return g.Error(err, "could not write env file")
	}
	return nil
}

// RenameValidated renames one connection entry of the env file: the entry
// keeps its position, its node and its comments, and the promoted `env:` keys
// keep their names, so the ${VAR} refs of the entry stay valid.
func (ec *EnvFileConns) RenameValidated(oldName, newName string) error {
	if ec.EnvFile == nil {
		return g.Error("env file is not set")
	}
	oldName = strings.ToUpper(strings.TrimSpace(oldName))
	newName = strings.ToUpper(strings.TrimSpace(newName))
	if oldName == "" || newName == "" {
		return g.Error("name is blank")
	}
	if err := env.ValidateKey(newName); err != nil {
		return err
	}
	if !strings.EqualFold(oldName, newName) {
		if _, exists := ec.Get(newName); exists {
			return g.Error("connection %s already exists", newName)
		}
		if _, found := ec.Get(oldName); !found {
			return g.Error("did not find connection `%s`", oldName)
		}
	}
	e, err := env.LoadEnvEditor(ec.EnvFile.Path)
	if err != nil {
		return err
	}
	if err = e.Rename(oldName, newName); err != nil {
		return err
	}
	if err = e.Save(""); err != nil {
		return g.Error(err, "could not write env file")
	}
	return nil
}

// checkEnvOverwrite refuses to replace an existing env: value unless allowed.
func (ec *EnvFileConns) checkEnvOverwrite(updates map[string]any, allowOverwrite bool) error {
	if allowOverwrite {
		return nil
	}
	existing, err := ec.EnvFile.RawEnv()
	if err != nil {
		return err
	}
	keys := make([]string, 0, len(updates))
	for k := range updates {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		cur, ok := existing[k]
		if !ok {
			continue
		}
		if cast.ToString(cur) != cast.ToString(updates[k]) {
			return g.Error("env var %s already exists in env.yaml; pass allow_overwrite to update it", k)
		}
	}
	return nil
}

// Set merges kvMap into one connection entry (the `sling conns set` and MCP
// path). It writes through SetValidated, so only the changed lines of the file
// change, and then refreshes the entry in ec.EnvFile.Connections.
func (ec *EnvFileConns) Set(name string, kvMap map[string]any) (err error) {
	if kvMap == nil {
		kvMap = map[string]any{}
	}
	name = strings.ToUpper(strings.TrimSpace(name))
	if err = ec.SetValidated(name, kvMap, SetOptions{AllowOverwrite: true}); err != nil {
		return err
	}
	if raw, found := ec.Get(name); found {
		if ec.EnvFile.Connections == nil {
			ec.EnvFile.Connections = map[string]map[string]any{}
		}
		ec.EnvFile.Connections[name] = env.ExpandEntry(raw)
	}
	return nil
}

// Unset removes one connection entry and its head comment from the env file.
// All other lines of the file stay as they are.
func (ec *EnvFileConns) Unset(name string) (err error) {
	if name == "" {
		return g.Error("name is blank")
	}
	if ec.EnvFile == nil {
		return g.Error("env file is not set")
	}
	e, err := env.LoadEnvEditor(ec.EnvFile.Path)
	if err != nil {
		return err
	}
	if err = e.Delete(name); err != nil {
		return err
	}
	if err = e.Save(""); err != nil {
		return g.Error(err, "could not write env file")
	}
	for k := range ec.EnvFile.Connections {
		if strings.EqualFold(k, name) {
			delete(ec.EnvFile.Connections, k)
		}
	}
	return nil
}

func (ec *EnvFileConns) ConnectionEntries() (entries ConnEntries, err error) {
	m := g.M()
	if err = g.JSONConvert(ec.EnvFile, &m); err != nil {
		return entries, g.Error(err)
	}

	connsMap := map[string]ConnEntry{}
	profileConns, err := ReadConnections(m)
	for _, conn := range profileConns {
		conn.secretProviders = ec.EnvFile.SecretProviders
		c := ConnEntry{
			Name:        strings.ToUpper(conn.Info().Name),
			Description: conn.GetType().NameLong(),
			Source:      ec.Name,
			Connection:  conn,
		}
		if c.Source == "" {
			c.Source = "provided env.yaml"
		}
		connsMap[c.Name] = c
	}

	entries = lo.Values(connsMap)
	entries = injectOAuthSecrets(entries)
	sort.Slice(entries, func(i, j int) bool {
		return cast.ToString(entries[i].Name) < cast.ToString(entries[j].Name)
	})

	return
}

// GetConnEntry get connection from envfile (may be provided via body)
func (ec *EnvFileConns) GetConnEntry(name string) (conn ConnEntry, ok bool) {
	if ec.EnvFile == nil {
		return
	}

	entries, err := ec.ConnectionEntries()
	if err != nil {
		return
	}

	conn = entries.Get(name)
	return conn, conn.Name != ""
}

func (ec *EnvFileConns) Keys() []string {
	var keys []string
	entries, _ := ec.ConnectionEntries()
	for _, entry := range entries {
		keys = append(keys, strings.ToLower(entry.Name))
	}
	return keys
}
