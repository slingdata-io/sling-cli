package iop

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	stdnet "net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/dustin/go-humanize"
	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/flarco/g/process"
	"github.com/labstack/echo/v4"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

var (
	DuckDbVersion      = "2.0.1"
	DuckDbVersionV1    = "1.5.5" // for an existing file in the 1.x storage format
	DuckDbVersionMD    = "1.5.5"
	DuckDbUseTempFile  = false
	duckDbReadOnlyHint = "/* -readonly */"
	duckDbSOFMarker    = "___start_of_duckdb_result___"
	duckDbEOFMarker    = "___end_of_duckdb_result___"
	DuckDbURISeparator = "|-|+|"
	duckDbProcDiedMsg  = "duckdb process exited before query completed"
)

// IsDuckDbProcDeath reports whether err comes from a duckdb sidecar that died mid-query.
func IsDuckDbProcDeath(err error) bool {
	return err != nil && strings.Contains(err.Error(), duckDbProcDiedMsg)
}

// duckDbStderrTail keeps the last stderr lines of the sidecar, to explain a silent death.
type duckDbStderrTail struct {
	mu    sync.Mutex
	lines []string
}

const duckDbStderrTailSize = 20

func (t *duckDbStderrTail) add(line string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = append(t.lines, line)
	if len(t.lines) > duckDbStderrTailSize {
		t.lines = t.lines[len(t.lines)-duckDbStderrTailSize:]
	}
}

func (t *duckDbStderrTail) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = nil
}

func (t *duckDbStderrTail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(strings.Join(t.lines, "\n"))
}

// DuckDb is a Duck DB compute layer
type DuckDb struct {
	Context     *g.Context
	Proc        *process.Proc
	extensions  []string
	secrets     []DuckDbSecret
	sessionSQL  []string // runs in each new sidecar session, after the secrets
	quackReady  bool     // the quack secret and ATTACH are in the session SQL
	initialized bool
	sessionGen  uint64 // changes with each change of the session statements
	queryMu     sync.RWMutex
	query       *duckDbQuery // only one active query at a time
	version     int
	stderrTail  duckDbStderrTail
	session     int // counts the sidecar processes: a new process has no open transaction
	txSession   int // the session of the open transaction, 0 when none

	arrowOnce    sync.Once
	arrowLoadErr error // the CLI session could not load the arrow extension
}

func (duck *DuckDb) getQuery() *duckDbQuery {
	duck.queryMu.RLock()
	defer duck.queryMu.RUnlock()
	return duck.query
}

func (duck *DuckDb) setQuery(dq *duckDbQuery) {
	duck.queryMu.Lock()
	defer duck.queryMu.Unlock()
	duck.query = dq
}

// TouchQueryActivity resets the stall clock for the in-flight query.
// Call it only on real evidence of progress.
func (duck *DuckDb) TouchQueryActivity() {
	if dq := duck.getQuery(); dq != nil {
		dq.touch()
	}
}

// duckDbQuery holds the state of one query. err/started/done are written by the
// scanner and watcher goroutines, so use the accessors below.
type duckDbQuery struct {
	SQL       string
	Context   *g.Context
	reader    *io.PipeReader
	writer    *io.PipeWriter
	mu        sync.RWMutex
	err       error
	started   bool
	done      bool
	activity  time.Time     // last time the scanner saw output; for stall detection
	closed    chan struct{} // closed when the query finishes, to stop the watcher
	closeOnce sync.Once
}

// lastActivity is the last time the scanner saw output for this query.
func (dq *duckDbQuery) lastActivity() time.Time {
	dq.mu.RLock()
	defer dq.mu.RUnlock()
	return dq.activity
}

// touch records that the process is still responsive.
func (dq *duckDbQuery) touch() {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	dq.activity = time.Now()
}

func (dq *duckDbQuery) getErr() error {
	dq.mu.RLock()
	defer dq.mu.RUnlock()
	return dq.err
}

// setErr keeps the first error; later ones would mask it
func (dq *duckDbQuery) setErr(err error) {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	if dq.err == nil {
		dq.err = err
	}
}

func (dq *duckDbQuery) isDone() bool {
	dq.mu.RLock()
	defer dq.mu.RUnlock()
	return dq.done
}

func (dq *duckDbQuery) setDone() {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	dq.done = true
}

func (dq *duckDbQuery) isStarted() bool {
	dq.mu.RLock()
	defer dq.mu.RUnlock()
	return dq.started
}

func (dq *duckDbQuery) setStarted() {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	dq.started = true
}

// finish stops the watcher goroutine started in newQuery. Safe to call multiple times.
func (dq *duckDbQuery) finish() {
	if dq == nil || dq.closed == nil {
		return
	}
	dq.closeOnce.Do(func() { close(dq.closed) })
}

// NewDuckDb creates a new DuckDb instance with the given context and properties
func NewDuckDb(ctx context.Context, props ...string) *DuckDb {
	duck := &DuckDb{Context: g.NewContext(ctx)}

	m := g.KVArrToMap(props...)
	for k, v := range m {
		if g.In(k, "connected") {
			continue
		}
		duck.SetProp(k, v)
	}

	return duck
}

// SetProp sets a property for the DuckDb instance
func (duck *DuckDb) SetProp(key string, value string) {
	duck.Context.Map.Set(key, value)
}

// GetProp retrieves a property value for the DuckDb instance
func (duck *DuckDb) GetProp(key string) string {
	val, _ := duck.Context.Map.Get(key)
	return cast.ToString(val)
}

// Props returns all properties of the DuckDb instance as a map
func (duck *DuckDb) Props() map[string]string {
	props := map[string]string{}
	m := duck.Context.Map.Items()
	for k, v := range m {
		props[k] = cast.ToString(v)
	}
	return props
}

// copyMethodOnce shows the copy_method deprecation warning one time.
var copyMethodOnce sync.Once

// CopyFormat returns the format that moves data between sling and the DuckDB
// CLI: arrow (the default) or csv. explicit is false when the default applies.
func (duck *DuckDb) CopyFormat() (format dbio.FileType, explicit bool, err error) {
	for _, key := range []string{"copy_format", "duckdb_copy_format"} {
		switch val := strings.ToLower(duck.GetProp(key)); val {
		case "":
		case "arrow":
			return dbio.FileTypeArrow, true, nil
		case "csv":
			return dbio.FileTypeCsv, true, nil
		default:
			return "", false, g.Error("invalid %s value %q: use csv or arrow", key, val)
		}
	}

	for _, key := range []string{"copy_method", "duckdb_copy_method"} {
		val := strings.ToLower(duck.GetProp(key))
		switch val {
		case "":
			continue
		case DuckDbCopyArrowFile, DuckDbCopyArrowHttp:
			return dbio.FileTypeArrow, true, nil
		}
		copyMethodOnce.Do(func() {
			g.Warn("the %s value %s is deprecated, use copy_format (csv or arrow)", key, val)
		})
		return dbio.FileTypeCsv, true, nil // csv_http, csv_files, named_pipes
	}

	return dbio.FileTypeArrow, false, nil
}

// The copy_method values of an Arrow import into the CLI.
const (
	DuckDbCopyArrowFile = "arrow_file" // temp Arrow files, one INSERT each (default)
	DuckDbCopyArrowHttp = "arrow_http" // a local HTTP server
)

// ArrowCopyMethod returns how an Arrow import reaches the CLI: DuckDbCopyArrowFile
// (the default) or DuckDbCopyArrowHttp.
func (duck *DuckDb) ArrowCopyMethod() string {
	for _, key := range []string{"copy_method", "duckdb_copy_method"} {
		if strings.ToLower(duck.GetProp(key)) == DuckDbCopyArrowHttp {
			return DuckDbCopyArrowHttp
		}
	}
	return DuckDbCopyArrowFile
}

// SessionFormat returns the format that moves data in and out of the CLI
// session. The default arrow format changes to csv when the session cannot
// load the arrow extension (e.g. with no internet access to download it).
func (duck *DuckDb) SessionFormat() (format dbio.FileType, err error) {
	format, explicit, err := duck.CopyFormat()
	if err != nil || format != dbio.FileTypeArrow {
		return format, err
	}

	duck.arrowOnce.Do(func() {
		_, duck.arrowLoadErr = duck.Exec(DuckDbExtensionSQL(duckArrowExtension) + env.NoDebugKey)
		if duck.arrowLoadErr != nil {
			if !explicit {
				g.Warn("duckdb could not load the arrow extension, using csv to move data (set copy_format: csv to skip this check): %s", duck.arrowLoadErr)
			}
			return
		}
		duck.AddExtension(duckArrowExtension) // to load it again in a new session
	})

	if duck.arrowLoadErr != nil {
		if explicit {
			return format, g.Error(duck.arrowLoadErr, "copy_format is arrow, but duckdb could not load the arrow extension")
		}
		return dbio.FileTypeCsv, nil
	}
	return format, nil
}

// AddExtension adds an extension to the DuckDb instance if it's not already present
func (duck *DuckDb) AddExtension(extension string) {
	if !lo.Contains(duck.extensions, extension) {
		duck.extensions = append(duck.extensions, extension)
		duck.initialized = false // to re-initialize
		duck.sessionGen++
	}
}

// CheckExtension checks if an extension is installed in DuckDB
func (duck *DuckDb) CheckExtension(extension string) (bool, error) {
	if !cast.ToBool(duck.GetProp("connected")) {
		if err := duck.Open(); err != nil {
			return false, g.Error(err, "Could not open DuckDB connection")
		}
	}

	duck.Query("select 1 as a" + env.NoDebugKey) // installs pending extensions

	sql := fmt.Sprintf("SELECT extension_name, loaded, installed FROM duckdb_extensions() WHERE extension_name = '%s'", extension)
	data, err := duck.Query(sql + env.NoDebugKey)
	if err != nil {
		return false, g.Error(err, "could not check extension status")
	}

	// Check if extension exists in the results and is installed
	for _, row := range data.Rows {
		if len(row) >= 3 {
			installed := cast.ToBool(row[2]) // installed column
			return installed, nil
		}
	}

	return false, nil // extension not found or not installed
}

type DuckDbSecret struct {
	Type  DuckDbSecretType  `json:"type"`
	Name  string            `json:"name"`
	Props map[string]string `json:"props"`
}

type DuckDbSecretType string

const (
	DuckDbSecretTypeUnknown DuckDbSecretType = ""
	DuckDbSecretTypeS3      DuckDbSecretType = "s3"
	DuckDbSecretTypeR2      DuckDbSecretType = "r2"
	DuckDbSecretTypeGCS     DuckDbSecretType = "gcs"
	DuckDbSecretTypeAzure   DuckDbSecretType = "azure"
	DuckDbSecretTypeIceberg DuckDbSecretType = "iceberg"
	DuckDbSecretTypeQuack   DuckDbSecretType = "quack"
)

// duckSecretRawKeys are secret props whose values are SQL expressions, not strings.
var duckSecretRawKeys = []string{"provider", "extra_http_headers"}

func NewDuckDbSecret(name string, secretType DuckDbSecretType, props map[string]string) DuckDbSecret {

	secret := DuckDbSecret{
		Type:  secretType,
		Name:  name,
		Props: map[string]string{},
	}

	// lowercase keys
	for k, v := range props {
		secret.Props[strings.ToLower(k)] = cast.ToString(v)
	}

	return secret
}

func (dds *DuckDbSecret) AddProp(key, value string) {
	dds.Props[key] = value
}

func (dds *DuckDbSecret) Render() string {

	keys := lo.Keys(dds.Props)
	sort.Strings(keys)

	props := []string{}
	for _, k := range keys {
		v := dds.Props[k]
		if g.In(k, duckSecretRawKeys...) {
			props = append(props, g.F("%s %s", strings.ToUpper(k), v))
		} else {
			props = append(props, g.F("%s '%s'", strings.ToUpper(k), strings.ReplaceAll(v, "'", "''")))
		}
	}

	return g.F("CREATE SECRET IF NOT EXISTS %s (TYPE %s, %s)",
		dds.Name, dds.Type, strings.Join(props, ", "))
}

// PrepareFsSecretAndURI prepares the secret configuration from the fs_props and modifies the URI if necessary
// for different storage types (S3, Google Cloud Storage, Azure Blob Storage).
// It returns the modified URI string.
//
// The function handles the following storage types:
// - Local files: Removes the "file://" prefix
// - S3: Configures AWS credentials and handles Cloudflare R2 storage
// - Google Cloud Storage: Sets up GCS credentials
// - Azure Blob Storage: Configures Azure connection string or account name
//
// It uses the DuckDb instance's properties to populate the secret configuration.
func (duck *DuckDb) PrepareFsSecretAndURI(uri string) string {
	scheme := dbio.Type(strings.Split(uri, "://")[0])

	if scheme == "https" && strings.Contains(uri, ".core.windows.net/") {
		scheme = dbio.TypeFileAzure
	}

	fsProps := map[string]string{}
	g.Unmarshal(duck.GetProp("fs_props"), &fsProps)

	// uppercase all the keys
	for _, k := range lo.Keys(fsProps) {
		fsProps[strings.ToUpper(k)] = fsProps[k]
		if k != strings.ToUpper(k) {
			delete(fsProps, k)
		}
	}

	var secretKeyMap map[string]string
	var secretType DuckDbSecretType
	scopeScheme := scheme.String()

	switch scheme {
	case dbio.TypeFileLocal:
		return strings.ReplaceAll(uri, "file://", "")

	case dbio.TypeFileS3, dbio.TypeFileR2:
		secretKeyMap = map[string]string{
			"ACCESS_KEY_ID":     "KEY_ID",
			"SECRET_ACCESS_KEY": "SECRET",
			"BUCKET":            "SCOPE",
			"REGION":            "REGION",
			"SESSION_TOKEN":     "SESSION_TOKEN",
			"ENDPOINT":          "ENDPOINT",
			"PROFILE":           "PROFILE",
			"USE_SSL":           "USE_SSL",
			"URL_STYLE":         "URL_STYLE",
		}

		if strings.Contains(fsProps["ENDPOINT"], "r2.cloudflarestorage.com") {
			accountID := strings.Split(fsProps["ENDPOINT"], ".")[0]
			fsProps["ACCOUNT_ID"] = accountID
			secretKeyMap["ACCOUNT_ID"] = "ACCOUNT_ID"
			scopeScheme = "r2"
			uri = strings.ReplaceAll(uri, "s3://", "r2://")
			secretType = DuckDbSecretTypeR2
		} else {
			secretType = DuckDbSecretTypeS3
		}

		// set endpoint
		if endpoint := fsProps["ENDPOINT"]; endpoint != "" {
			if _, ok := fsProps["USE_SSL"]; !ok && strings.HasPrefix(endpoint, "http://") {
				fsProps["USE_SSL"] = "false" // default is true
			}
			// clean up endpoint scheme
			fsProps["ENDPOINT"] = strings.TrimPrefix(endpoint, "https://")
			fsProps["ENDPOINT"] = strings.TrimPrefix(endpoint, "http://")
		}

		// default region to us-east-1 if not set (matches S3 client behavior)
		if fsProps["REGION"] == "" {
			fsProps["REGION"] = "us-east-1"
		}

		// Only add default credential chain if no explicit credentials are provided.
		// When explicit creds exist, they'll be used via the named secret below.
		hasExplicitCreds := fsProps["ACCESS_KEY_ID"] != "" && fsProps["SECRET_ACCESS_KEY"] != ""
		if !hasExplicitCreds {
			chain := "env;config"
			if strings.EqualFold(fsProps["USE_ENVIRONMENT"], "false") {
				chain = "config"
			}
			s3DefaultSecret := NewDuckDbSecret(
				"s3_default", DuckDbSecretTypeS3,
				map[string]string{"provider": "credential_chain", "chain": chain},
			)
			duck.AddSecret(s3DefaultSecret)
		}

	case dbio.TypeFileGoogle:
		secretKeyMap = map[string]string{
			"ACCESS_KEY_ID":     "KEY_ID",
			"SECRET_ACCESS_KEY": "SECRET",
		}
		secretType = DuckDbSecretTypeGCS
		scopeScheme = "gcs"
		uri = strings.ReplaceAll(uri, "gs://", "gcs://")

	case dbio.TypeFileAzure:
		secretKeyMap = map[string]string{
			"CONN_STR":                "CONNECTION_STRING",
			"ACCOUNT":                 "ACCOUNT_NAME",
			"CLIENT_SECRET":           "CLIENT_SECRET",
			"HTTP_PROXY":              "HTTP_PROXY",
			"PROXY_USER_NAME":         "PROXY_USER_NAME",
			"PROXY_PASSWORD":          "PROXY_PASSWORD",
			"CLIENT_CERTIFICATE_PATH": "CLIENT_CERTIFICATE_PATH",
			"TENANT_ID":               "TENANT_ID",
			"CLIENT_ID":               "CLIENT_ID",
			"PROVIDER":                "PROVIDER",
		}
		secretType = DuckDbSecretTypeAzure

		if strings.Contains(uri, ".blob.core.windows.net/") {
			uri = strings.ReplaceAll(uri, "https://", "az://")
		}
		if strings.Contains(uri, ".dfs.core.windows.net") || strings.Contains(uri, ".dfs.fabric.microsoft.com") {
			uri = strings.ReplaceAll(uri, "https://", "abfss://")
		}

		// need to provide CONNECTION_STRING
		if fsProps["SAS_SVC_URL"] != "" && fsProps["CONN_STR"] == "" && g.IsDebug() {
			g.Warn("to use duckdb to read from Azure, need to provide 'conn_str' instead of 'sas_svc_url'. See https://docs.slingdata.io/connections/file-connections/azure")
		}

		// add default provider chain (https://duckdb.org/docs/extensions/azure.html#credential_chain-provider)
		azureDefaultSecret := NewDuckDbSecret(
			"azure_default", DuckDbSecretTypeAzure,
			map[string]string{
				"provider":     "credential_chain",
				"chain":        "default;env;managed_identity;cli",
				"account_name": fsProps["ACCOUNT"],
			},
		)
		duck.AddSecret(azureDefaultSecret)
	}

	// populate secret props and make secret sql
	if secretKeyMap != nil {
		props := map[string]string{}
		for slingKey, duckdbKey := range secretKeyMap {
			if val := fsProps[slingKey]; val != "" {
				if duckdbKey == "SCOPE" {
					val = scopeScheme + "://" + val
				}
				props[duckdbKey] = val
			}
		}
		// DuckDB azure secrets (config provider) reject ACCOUNT_KEY / SAS_TOKEN
		// and provider-specific keys without the matching PROVIDER.
		if secretType == DuckDbSecretTypeAzure {
			if _, has := props["CONNECTION_STRING"]; !has {
				accountName := fsProps["ACCOUNT"]
				if accountKey := fsProps["ACCOUNT_KEY"]; accountKey != "" {
					props["CONNECTION_STRING"] = g.F(
						"DefaultEndpointsProtocol=https;AccountName=%s;AccountKey=%s;EndpointSuffix=core.windows.net",
						accountName, accountKey,
					)
					delete(props, "ACCOUNT_NAME")
				} else if sasToken := fsProps["SAS_TOKEN"]; sasToken != "" {
					sasToken = strings.TrimPrefix(sasToken, "?")
					if accountName != "" {
						props["CONNECTION_STRING"] = g.F(
							"BlobEndpoint=https://%s.blob.core.windows.net/;SharedAccessSignature=%s",
							accountName, sasToken,
						)
						delete(props, "ACCOUNT_NAME")
					}
				}
			}
			if _, hasProv := props["PROVIDER"]; !hasProv {
				_, hasTenant := props["TENANT_ID"]
				_, hasSecret := props["CLIENT_SECRET"]
				_, hasCert := props["CLIENT_CERTIFICATE_PATH"]
				_, hasClient := props["CLIENT_ID"]
				if hasTenant || hasSecret || hasCert {
					props["PROVIDER"] = "service_principal"
				} else if hasClient {
					props["PROVIDER"] = "managed_identity"
				}
			}
		}
		// S3/R2: PROFILE is only valid on credential_chain (config rejects it).
		if secretType == DuckDbSecretTypeS3 || secretType == DuckDbSecretTypeR2 {
			if _, hasProv := props["PROVIDER"]; !hasProv {
				if _, hasProfile := props["PROFILE"]; hasProfile {
					props["PROVIDER"] = "credential_chain"
				}
			}
		}
		if len(props) > 0 {
			secret := NewDuckDbSecret(g.F("%s_secret", secretType), secretType, props)
			duck.AddSecret(secret)
		}
	}

	return uri
}

// AddSecret registers a new secret in session (also adds needed extension)
func (duck *DuckDb) AddSecret(secret DuckDbSecret) {
	duck.secrets = append(duck.secrets, secret)
	duck.initialized = false // to re-initialize
	duck.sessionGen++

	// add extension
	switch secret.Type {
	case DuckDbSecretTypeS3:
		duck.AddExtension("aws")
		duck.AddExtension("httpfs")
	case DuckDbSecretTypeR2:
		duck.AddExtension("aws")
		duck.AddExtension("httpfs")
	case DuckDbSecretTypeAzure:
		duck.AddExtension("azure")
	case DuckDbSecretTypeGCS:
		duck.AddExtension("httpfs")
	case DuckDbSecretTypeQuack:
		duck.AddExtension("quack")
	}
}

// RedactSecrets replaces the secret values of the session in text.
func (duck *DuckDb) RedactSecrets(text string) string {
	for _, secret := range duck.secrets {
		for _, v := range secret.Props {
			if len(v) >= 4 && !g.In(strings.ToLower(v), "true", "false") {
				text = strings.ReplaceAll(text, v, "***")
			}
		}
	}
	return text
}

// DuckMapLiteral returns a DuckDB MAP literal, with sorted keys.
func DuckMapLiteral(m map[string]string) string {
	keys := lo.Keys(m)
	sort.Strings(keys)
	esc := func(v string) string { return strings.ReplaceAll(v, "'", "''") }

	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = g.F("'%s': '%s'", esc(k), esc(m[k]))
	}
	return "MAP{" + strings.Join(parts, ", ") + "}"
}

const (
	duckQuackDefaultPort = "9494"
	duckQuackSecretName  = "sling_quack_secret"
)

// QuackURI returns the `quack:<host>:<port>` URI of a remote Quack server
// instance, with the default port when it has none. Else it returns "".
func (duck *DuckDb) QuackURI() string {
	instance := strings.TrimSpace(duck.GetProp("instance"))
	if !strings.HasPrefix(instance, "quack:") {
		return ""
	}

	hostPort := strings.TrimPrefix(instance, "quack:")
	if _, _, err := stdnet.SplitHostPort(hostPort); err != nil {
		hostPort = hostPort + ":" + duckQuackDefaultPort
	}
	return "quack:" + hostPort
}

// quackSecret returns the secret with the token, scoped to the Quack endpoint.
func (duck *DuckDb) quackSecret() DuckDbSecret {
	props := map[string]string{"scope": duck.QuackURI()}
	if token := duck.GetProp("token"); token != "" {
		props["token"] = token
	}

	if raw := duck.GetProp("extra_http_headers"); raw != "" {
		headers := map[string]string{}
		if err := g.Unmarshal(raw, &headers); err != nil {
			g.Warn("could not parse extra_http_headers for quack connection: %s", err.Error())
		} else if len(headers) > 0 {
			props["extra_http_headers"] = DuckMapLiteral(headers)
		}
	}

	return NewDuckDbSecret(duckQuackSecretName, DuckDbSecretTypeQuack, props)
}

// quackAttachSQL returns the ATTACH and USE statements of a Quack connection.
// USE (not CONNECT) keeps COPY TO and read_arrow on the local client.
func (duck *DuckDb) quackAttachSQL() string {
	quote := func(v string) string { return `"` + strings.ReplaceAll(v, `"`, `""`) + `"` }
	literal := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

	alias := lo.Ternary(duck.GetProp("database") != "", duck.GetProp("database"), "quack")
	schema := lo.Ternary(duck.GetProp("schema") != "", duck.GetProp("schema"), "main")

	options := []string{"TYPE quack", "SECRET " + duckQuackSecretName}
	if cast.ToBool(duck.GetProp("read_only")) {
		options = append(options, "READ_ONLY")
	}
	if cast.ToBool(duck.GetProp("disable_ssl")) {
		options = append(options, "DISABLE_SSL true")
	}
	if fp := duck.GetProp("ssl_fingerprint"); fp != "" {
		options = append(options, "SSL_FINGERPRINT "+literal(fp))
	}
	if clientID := duck.GetProp("client_id"); clientID != "" {
		options = append(options, "CLIENT_ID "+literal(clientID))
	}
	if timeout := cast.ToInt(duck.GetProp("heartbeat_timeout")); timeout > 0 {
		options = append(options, g.F("HEARTBEAT_TIMEOUT %d", timeout))
	}

	return g.F("ATTACH IF NOT EXISTS %s AS %s (%s);\nUSE %s.%s",
		literal(duck.QuackURI()), quote(alias), strings.Join(options, ", "), quote(alias), quote(schema))
}

// AddSessionSQL stores SQL (for example ATTACH or USE) that runs at the start of each
// sidecar session, so that it runs again after a reopen. An error shows at the next query.
func (duck *DuckDb) AddSessionSQL(sql string) {
	duck.sessionSQL = append(duck.sessionSQL, strings.TrimRight(strings.TrimSpace(sql), ";"))
	duck.initialized = false
	duck.sessionGen++
}

// duckArrowExtension gives the ARROWS copy format and the arrow stream reader.
const duckArrowExtension = "arrow from community"

// duckExtensionNameRegex allows a plain name (no SQL), optionally from the community repository.
var duckExtensionNameRegex = regexp.MustCompile(`(?i)^([a-z0-9_]+)(\s+from\s+community)?$`)

// ParseDuckDbExtensions parses the `extensions` connection property: a JSON/YAML
// list or a comma-separated string. A community extension is "<name> from community".
func ParseDuckDbExtensions(value string) (extensions []string, err error) {
	value = strings.TrimSpace(value)
	items := strings.Split(value, ",")
	if strings.HasPrefix(value, "[") {
		if err = g.Unmarshal(value, &items); err != nil {
			return nil, g.Error(err, "could not parse the 'extensions' property as a list: %s", value)
		}
	}

	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		match := duckExtensionNameRegex.FindStringSubmatch(item)
		if match == nil {
			return nil, g.Error("invalid duckdb extension name in the 'extensions' property: %q (use a name such as \"spatial\" or \"h3 from community\")", item)
		}
		extension := strings.ToLower(match[1])
		if match[2] != "" {
			extension += " from community"
		}
		if !lo.Contains(extensions, extension) {
			extensions = append(extensions, extension)
		}
	}
	return extensions, nil
}

// DuckDbExtensionSQL installs and loads an extension.
func DuckDbExtensionSQL(extension string) string {
	name := strings.TrimSpace(strings.TrimSuffix(extension, "from community"))
	if cast.ToBool(os.Getenv("DUCKDB_USE_INSTALLED_EXTENSIONS")) {
		return fmt.Sprintf("LOAD %s;", name)
	}
	return fmt.Sprintf("INSTALL %s; LOAD %s;", extension, name)
}

// getSessionSettingsSQL returns SET statements applied on every DuckDB CLI session.
func (duck *DuckDb) getSessionSettingsSQL() (sql string) {
	for _, stmt := range duck.sessionSettings(true) {
		sql += stmt + ";"
	}
	return
}

// sessionSettings returns the SET statements of a session. The cli flag adds
// the statements that only the CLI sidecar needs.
func (duck *DuckDb) sessionSettings(cli bool) (stmts []string) {
	// raise http_timeout on every session (not just when httpfs is registered)
	httpTimeout := 9999
	if val := cast.ToInt(duck.GetProp("http_timeout")); val > 0 {
		httpTimeout = val
	}

	stmts = append(stmts, fmt.Sprintf("SET http_timeout = %d", httpTimeout))

	if limit := duck.GetProp("memory_limit"); limit != "" {
		stmts = append(stmts, fmt.Sprintf("SET memory_limit = '%s'", limit))
	}

	// UTC by default: a TIMESTAMPTZ to TIMESTAMP cast must not use the local zone
	timeZone := "UTC"
	if val := duck.GetProp("timezone"); val != "" {
		timeZone = val
	}
	stmts = append(stmts, fmt.Sprintf("SET TimeZone = '%s'", strings.ReplaceAll(timeZone, "'", "''")))

	// the 2.0 CLI prints log lines to stdout, which breaks the result parse
	if cli && duck.version >= 20000 {
		stmts = append(stmts, "SET logging_storage = 'memory'")
	}
	return
}

// SessionStatements returns the statements that start a session of this
// instance, for an engine other than the CLI sidecar (ADBC): the extensions,
// the secrets, the settings, then the session SQL. An entry can hold more
// than one statement. gen changes when the list changes, and is never 0.
func (duck *DuckDb) SessionStatements() (stmts []string, gen uint64) {
	return duck.sessionStatements(false), duck.sessionGen + 1
}

// sessionStatements is the session in the order that SubmitSQL runs it.
func (duck *DuckDb) sessionStatements(cli bool) (stmts []string) {
	for _, extension := range duck.extensions {
		stmts = append(stmts, strings.TrimRight(strings.TrimSpace(DuckDbExtensionSQL(extension)), ";"))
	}
	for _, s := range duck.secrets {
		secret := s.Render()
		env.LogSQL(nil, secret+env.NoDebugKey)
		stmts = append(stmts, secret)
	}
	stmts = append(stmts, duck.sessionSettings(cli)...)
	return append(stmts, duck.sessionSQL...)
}

// Open initializes the DuckDb connection
func (duck *DuckDb) Open(timeOut ...int) (err error) {
	if cast.ToBool(duck.GetProp("connected")) {
		return nil
	}

	// another process may still hold the file lock; retry briefly
	for attempt := 0; ; attempt++ {
		err = duck.openOnce(timeOut...)
		if err == nil || attempt >= 4 || !strings.Contains(err.Error(), "Conflicting lock") {
			return err
		}
		g.Debug("duckdb file lock busy, retrying (attempt %d)", attempt+1)
		duck.kill()
		time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
	}
}

// cliArgs returns the CLI flags of the sidecar. A CLI older than 2.0 gets no 2.0 flag.
func (duck *DuckDb) cliArgs() []string {
	args := []string{"-csv", "-nullvalue", `\N\`}

	// a quack connection is read-only through the ATTACH option
	if cast.ToBool(duck.GetProp("read_only")) && duck.QuackURI() == "" {
		args = append(args, "-readonly")
	}

	if duck.version >= 20000 {
		args = append(args, "-no-agent") // agent mode changes the output format
	}

	if sv := duck.GetProp("storage_version"); sv != "" {
		if duck.version >= 20000 {
			args = append(args, "-storage-version", sv)
		} else {
			g.Warn("duckdb storage_version (%s) needs DuckDB 2.0 or later, ignoring it", sv)
		}
	}

	return args
}

func (duck *DuckDb) openOnce(timeOut ...int) (err error) {
	bin, err := duck.EnsureBinDuckDB(duck.GetProp("duckdb_version"))
	if err != nil {
		return g.Error(err, "could not get duckdb binary")
	}

	duck.Proc, err = process.NewProc(bin)
	if err != nil {
		return g.Error(err, "could not create process for duckdb")
	}

	duck.Proc.HideCmdInErr = true
	duck.Proc.SysProcAttr = duckDbSysProcAttr()
	duck.stderrTail.reset()
	duck.initialized = false // a new session loads extensions and secrets again
	duck.session++
	duck.txSession = 0
	duck.sessionGen++
	args := duck.cliArgs()
	duck.Proc.Env = g.KVArrToMap(os.Environ()...)

	if workingDir := duck.GetProp("working_dir"); workingDir != "" {
		duck.Proc.WorkDir = workingDir
	}

	// a quack session is in memory, with the remote attached
	if quackURI := duck.QuackURI(); quackURI != "" {
		if duck.version < 20000 {
			return g.Error("quack connections need DuckDB 2.0 or later (duckdb_version is %d.%d.%d)",
				duck.version/10000, duck.version/100%100, duck.version%100)
		}
		if !duck.quackReady {
			duck.AddSecret(duck.quackSecret())
			duck.AddSessionSQL(duck.quackAttachSQL())
			duck.quackReady = true
		}
	} else if instance := duck.GetProp("instance"); instance != "" {
		args = append(args, instance)
	}

	if motherduckToken := duck.GetProp("motherduck_token"); motherduckToken != "" {
		duck.Proc.Env["motherduck_token"] = motherduckToken
		dsn := "md:" + duck.GetProp("database")

		// add attach mode
		if motherduckAttachMode := duck.GetProp("motherduck_attach_mode"); motherduckAttachMode != "" {
			dsn = g.F("%s?attach_mode=%s", dsn, motherduckAttachMode)
		}

		args = append(args, dsn)
	}

	// set max buffer size
	maxBufferSize := cast.ToInt(duck.GetProp("max_buffer_size"))
	if maxBufferSize == 0 {
		maxBufferSize = cast.ToInt(os.Getenv("SLING_MAX_BUFFER_SIZE"))
	}
	duck.Proc.MaxBufferSize = maxBufferSize

	// default extensions
	duck.AddExtension("json")

	duck.Proc.SetArgs(args...)

	// open process
	err = duck.Proc.Start()
	if err != nil {
		return g.Error(err, "Failed to start duckDB process")
	}
	env.AddChildProc(duck.Proc.Cmd.Process)

	// start the scanner
	duck.initScanner()

	duck.SetProp("connected", "true")

	_, err = duck.Exec("select 1" + env.NoDebugKey)
	if err != nil {
		if strings.Contains(err.Error(), " version") {
			g.Warn("To having sling use a different DuckDB version, set DUCKDB_VERSION=<version>")
		}
		return g.Error(err, "could not init connection")
	}

	return nil
}

// Close closes the connection
func (duck *DuckDb) Close() error {
	if duck.Proc == nil {
		return nil
	}
	if duck.Proc.Cmd != nil {
		defer env.RemoveChildProc(duck.Proc.Cmd.Process)
	}

	if duck.Proc.Exited() {
		return nil
	}

	duck.SetProp("connected", "false")

	// submit quit command?
	if duck.Proc.Cmd != nil {
		// need to submit to stdin: ".quit"
		duck.Proc.StdinWriter.Write([]byte(".quit\n"))

		// close stdin
		if err := duck.closeStdinAndWait(); err != nil {
			return err
		}
	}

	// kill timer
	timer := time.NewTimer(5 * time.Second)
	done := make(chan struct{})
	go func() {
		if duck.Proc.Cmd != nil {
			duck.Proc.Cmd.Process.Wait()
		}
		done <- struct{}{}
	}()

	select {
	case <-done:
	case <-timer.C:
		if duck.Proc.Cmd != nil {
			g.Debug("killing pid %s", duck.Proc.Cmd.Process.Pid)
			duck.kill()
		}
	}
	duck.Proc.Cmd = nil

	return nil
}

// kill kills the DuckDB process to abort an in-flight query; the next query re-opens a fresh process
func (duck *DuckDb) kill() {
	duck.SetProp("connected", "false")
	if duck.Proc != nil && duck.Proc.Cmd != nil && duck.Proc.Cmd.Process != nil {
		duck.Proc.Cmd.Process.Kill()
		env.RemoveChildProc(duck.Proc.Cmd.Process)
	}
}

// Exec executes a SQL query and returns the result
func (duck *DuckDb) Exec(sql string, args ...any) (result sql.Result, err error) {

	result, err = duck.ExecContext(duck.Context.Ctx, sql, args...)
	if err != nil {
		err = g.Error(err, "Could not execute SQL")
	}
	return
}

// ExecMultiContext executes SQL statements one by one and stops at the first error.
// Each element must be one statement.
func (duck *DuckDb) ExecMultiContext(ctx context.Context, sqls ...string) (result sql.Result, err error) {
	total := duckDbResult{}
	for i, sql := range sqls {
		if strings.TrimSpace(sql) == "" {
			continue
		}
		res, err := duck.ExecContext(ctx, sql)
		if err != nil {
			if len(sqls) > 1 {
				err = g.Error(err, "Error executing statement %d of %d, the next statements did not run", i+1, len(sqls))
			}
			return total, err
		}
		if res != nil {
			changes, _ := res.RowsAffected()
			total.changes += changes
		}
	}
	return total, nil
}

// BeginTx opens a transaction in the session and returns its id. It returns
// 0 when the session already has an open transaction: the caller then works
// in that transaction and does not end it.
func (duck *DuckDb) BeginTx(ctx context.Context) (txID int, err error) {
	if duck.txSession != 0 {
		return 0, nil
	}
	if _, err = duck.ExecContext(ctx, "begin transaction"); err != nil {
		return 0, g.Error(err, "could not begin duckdb transaction")
	}
	duck.txSession = duck.session
	return duck.txSession, nil
}

// InTx reports whether the session has an open transaction.
func (duck *DuckDb) InTx() bool {
	return duck.txSession != 0
}

// CommitTx commits the transaction txID. DuckDB rolls back an aborted
// transaction on COMMIT without an error, so a probe checks the state first.
func (duck *DuckDb) CommitTx(ctx context.Context, txID int) (err error) {
	if txID == 0 {
		return nil
	} else if txID != duck.txSession || !cast.ToBool(duck.GetProp("connected")) {
		if txID == duck.txSession {
			duck.txSession = 0
		}
		return g.Error("could not commit duckdb transaction: the duckdb process ended before the commit")
	}
	duck.txSession = 0

	if _, err = duck.ExecContext(ctx, "select 1"+env.NoDebugKey); err == nil {
		_, err = duck.ExecContext(ctx, "commit")
	}
	if err != nil {
		g.LogError(duck.rollback(ctx))
		return g.Error(err, "could not commit duckdb transaction")
	}
	return nil
}

// RollbackTx rolls back the transaction txID. It does nothing after the
// commit, or when the process ended (that also ended the transaction).
func (duck *DuckDb) RollbackTx(ctx context.Context, txID int) error {
	if txID == 0 || txID != duck.txSession {
		return nil
	}
	duck.txSession = 0
	if !cast.ToBool(duck.GetProp("connected")) {
		return nil
	}
	return duck.rollback(ctx)
}

func (duck *DuckDb) rollback(ctx context.Context) error {
	_, err := duck.ExecContext(ctx, "rollback")
	if err == nil || strings.Contains(err.Error(), "no transaction is active") {
		return nil
	} else if !strings.Contains(err.Error(), "Current transaction is aborted") {
		return g.Error(err, "could not roll back duckdb transaction")
	}

	// in an aborted transaction the start marker of the query fails, but the
	// ROLLBACK after it runs. Check that the session works again.
	if _, err = duck.ExecContext(ctx, "select 1"+env.NoDebugKey); err != nil {
		return g.Error(err, "could not roll back duckdb transaction")
	}
	return nil
}

type duckDbResult struct {
	changes int64
}

func (r duckDbResult) LastInsertId() (int64, error) {
	return 0, nil
}

func (r duckDbResult) RowsAffected() (int64, error) {
	return r.changes, nil
}

// SubmitSQL submits a sql query to duckdb via stdin
func (duck *DuckDb) SubmitSQL(sql string, showChanges bool) (err error) {

	// combine props with fs_props for proper masking in logging
	propsCombined := map[string]string{}
	g.Unmarshal(duck.GetProp("fs_props"), &propsCombined)
	for k, v := range duck.Props() {
		propsCombined[k] = v
	}

	extensionSecretSQL := ""
	if !duck.initialized {
		for _, stmt := range duck.sessionStatements(true) {
			extensionSecretSQL = extensionSecretSQL + stmt + ";"
		}
		duck.initialized = true // commented out for now
		if extensionSecretSQL != "" {
			env.LogSQL(propsCombined, extensionSecretSQL+env.NoDebugKey)
		}
	}

	queryID := g.RandSuffix("", 3) // for debugging

	// the newline before the ";" ends a trailing line comment
	statement := strings.TrimRight(strings.TrimSpace(sql), ";") + "\n;"

	// submit sql to stdin
	sqlLines := []string{
		extensionSecretSQL,
		// preserve_insertion_order=false reduces the memory load.
		// See https://www.reddit.com/r/DuckDB/comments/1jnw1ed/got_outofmemory_while_etl_30gb_parquet_files_on_s3/
		"set preserve_insertion_order = false;",
		".changes on", // before the marker, so that waitForResult gets the total before the statement
		g.R("select '{v}' AS marker_{id};", "v", duckDbSOFMarker, "id", queryID),
		statement,
		".changes off",
		g.R("select '{v}' AS {v};\n", "v", duckDbEOFMarker),
	}

	if !showChanges {
		sqlLines = []string{
			extensionSecretSQL,
			g.R("select '{v}' AS marker_{id};", "v", duckDbSOFMarker, "id", queryID),
			statement,
			g.R("select '{v}' AS {v};\n", "v", duckDbEOFMarker),
		}
	}
	logSQL := sql
	if dq := duck.getQuery(); dq != nil {
		logSQL = dq.SQL // sql can be a COPY that wraps the query
	}
	env.LogSQL(propsCombined, logSQL)

	sqls := strings.Join(sqlLines, "\n")
	// g.Warn(sqls)

	// if this happens, there may be an issue with the sql, maybe an empty statement
	if duck.Proc == nil {
		return g.Error("Failed to write to stdin, Proc is nil")
	} else if duck.Proc.StdinWriter == nil {
		return g.Error("Failed to write to stdin, StdinWriter is nil")
	}

	_, err = duck.Proc.StdinWriter.Write([]byte(sqls))
	if err != nil {
		return g.Error(err, "Failed to write to stdin")
	}

	return nil
}

// closeStdinAndWait closes the stdin if the process is not interactive
func (duck *DuckDb) closeStdinAndWait() (err error) {

	err = duck.Proc.CloseStdin()
	if err != nil {
		return g.Error(err, "Failed to close stdin")
	}

	err = duck.Proc.Wait()
	if err != nil {
		return g.Error(err, "Process errored")
	}

	return nil
}

// ExecContext executes a SQL query with context and returns the result
func (duck *DuckDb) ExecContext(ctx context.Context, sql string, args ...any) (result sql.Result, err error) {
	if !cast.ToBool(duck.GetProp("connected")) {
		if err = duck.Open(); err != nil {
			return nil, g.Error(err, "Could not open DuckDB connection")
		}
	}

	// one query at a time
	duck.Context.Lock()
	defer duck.Context.Unlock()

	dq := duck.newQuery(ctx, sql)
	defer dq.finish()

	result = duckDbResult{}

	if len(args) > 0 {
		for i, arg := range args {
			ph := g.F("$%d", i+1)

			switch val := arg.(type) {
			case int, int64, int8, int32, int16:
				sql = strings.Replace(sql, ph, fmt.Sprintf("%d", val), 1)
			case float32, float64:
				sql = strings.Replace(sql, ph, fmt.Sprintf("%f", val), 1)
			case time.Time:
				sql = strings.Replace(sql, ph, fmt.Sprintf("'%s'", val.Format("2006-01-02 15:04:05")), 1)
			case nil:
				sql = strings.Replace(sql, ph, "NULL", 1)
			default:
				v := strings.ReplaceAll(cast.ToString(val), "\n", "\\n")
				v = strings.ReplaceAll(v, "'", "\\'")
				sql = strings.Replace(sql, ph, fmt.Sprintf("'%s'", v), 1)
			}
		}
	}

	// start and submit sql
	err = duck.SubmitSQL(sql, true)
	if err != nil {
		return result, g.Error(err, "Failed to submit SQL")
	}

	// Extract total changes from stdout
	result, err = duck.waitForResult(dq)
	if err != nil {
		if !dq.isDone() {
			duck.abortQuery(dq, err) // the process still runs the query
		}
		return result, g.Error(err, "Failed to execute SQL")
	}

	return result, nil
}

func (duck *DuckDb) newQuery(ctx context.Context, sql string) (query *duckDbQuery) {
	stdOutReader, stdOutWriter := io.Pipe() // new pipe
	dq := &duckDbQuery{
		SQL:      sql,
		Context:  g.NewContext(ctx),
		reader:   stdOutReader,
		writer:   stdOutWriter,
		activity: time.Now(),
		closed:   make(chan struct{}),
	}
	duck.setQuery(dq)

	// Abort a query whose process stops producing output while still alive.
	// 0 disables. This is a last-resort backstop, not a query timeout: a single
	// large direct_insert emits nothing between issue and completion, and runs
	// past 15 min are normal, so keep it well clear of legitimate work.
	stallTimeout := 60 * time.Minute
	if val := os.Getenv("SLING_DUCKDB_STALL_TIMEOUT"); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			stallTimeout = d
		}
	}

	// watcher: unblock a stuck reader (and release duck.Context's lock) when the
	// query context is cancelled, or the process dies / its stdout scanner stops
	// before the EOF marker arrives. Otherwise ConsumeCsvReader blocks forever.
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-dq.closed:
				return
			case <-dq.Context.Ctx.Done():
				// A cancel often comes just after the last row, before the end
				// marker sets done. Give the query a moment to end by itself.
				grace := time.After(2 * time.Second)
			waitEnd:
				for !dq.isDone() {
					select {
					case <-dq.closed:
						return
					case <-grace:
						break waitEnd
					case <-time.After(20 * time.Millisecond):
					}
				}
				if dq.isDone() {
					return
				}
				err := g.Error(dq.Context.Ctx.Err(), "duckdb query context cancelled")
				if duck.Proc != nil && duck.Proc.Exited() {
					err = duck.procDeathErr() // it died first; the cancel is a consequence
				}
				// Unblock the reader and let the holder of the query abort it under
				// the session lock. A kill from here can arrive after the holder
				// ended and kill the next query, so kill only a stuck holder.
				dq.setErr(err)
				dq.writer.CloseWithError(err)
				dq.reader.CloseWithError(err)
				select {
				case <-dq.closed:
				case <-time.After(5 * time.Second):
					duck.abortQuery(dq, err)
				}
				return
			case <-ticker.C:
				// Check the stall first: it needs no Proc lock, so it still fires
				// if the scanner is wedged holding the process mutex.
				if !dq.isDone() && stallTimeout > 0 && time.Since(dq.lastActivity()) > stallTimeout {
					err := g.Error("duckdb query stalled: no output for %s", stallTimeout)
					duck.abortQuery(dq, err) // unresponsive
					return
				}

				if duck.Proc != nil && !dq.isDone() && (duck.Proc.Exited() || duck.Proc.GetScanErr() != nil) {
					err := duck.procDeathErr()
					duck.abortQuery(dq, err) // dead or unreadable
					return
				}
			}
		}
	}()

	return dq
}

// abortQuery fails a query and kills the process, so it cannot block the
// next query. The next query reopens the process.
func (duck *DuckDb) abortQuery(dq *duckDbQuery, err error) {
	dq.setErr(err)
	dq.writer.CloseWithError(err)
	dq.reader.CloseWithError(err)
	if duck.getQuery() == dq {
		duck.kill() // a newer query owns the process otherwise
	}
}

// procDeathErr describes a process that died or lost its stdout scanner
// mid-query. Capture is off for duckdb, so CmdErrorText is normally empty and
// the exit status (e.g. "signal: killed") is the only clue on a silent death.
func (duck *DuckDb) procDeathErr() error {
	time.Sleep(100 * time.Millisecond) // let the stderr scanner drain the last lines

	// a killed process can stop the scanner before its exit is recorded
	scanErr := duck.Proc.GetScanErr()
	for deadline := time.Now().Add(2 * time.Second); scanErr != nil && !duck.Proc.Exited() && time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
	}
	if scanErr != nil && !duck.Proc.Exited() {
		return g.Error(scanErr, "duckdb stdout scanner stopped before query completed")
	}

	detail := duck.Proc.CmdErrorText()
	if detail == "" {
		if procErr := duck.Proc.GetErr(); procErr != nil {
			detail = procErr.Error() // e.g. "signal: killed", "exit status 1"
		} else if code := duck.Proc.GetExitCode(); code != nil {
			detail = g.F("exit code %d", *code)
		} else {
			detail = "unknown cause"
		}
	}
	if strings.Contains(detail, "signal: killed") {
		detail += " (process was killed, possibly by the OS out-of-memory killer)"
	}
	if tail := duck.stderrTail.String(); tail != "" && !strings.Contains(detail, tail) {
		detail += "\nlast duckdb stderr output:\n" + tail
	}
	return g.Error("%s: %s", duckDbProcDiedMsg, detail)
}

// waitForResult waits for the execution of a SQL query and returns the result
func (duck *DuckDb) waitForResult(dq *duckDbQuery) (result sql.Result, err error) {
	defer dq.finish()

	stdOutReaderB := bufio.NewReader(dq.reader)

	// This loop continuously reads the output from the DuckDB process
	// and stops when it encounters the EOF marker.
	// The CLI prints a running total of the session as "total_changes:". The first
	// line is the total before the statement, so the last minus the first is the result.
	var line string
	before := int64(-1)
	for {
		time.Sleep(10 * time.Millisecond)

		if err := dq.getErr(); err != nil {
			return result, err
		}

		if dq.isDone() {
			return result, nil
		}

		if !dq.isStarted() {
			continue
		}

		// try peeking
		_, err := stdOutReaderB.Peek(0)
		if err != nil {
			if err == io.EOF {
				// No more data available, but EOF marker not found yet
				goto next
			}
			if qErr := dq.getErr(); qErr != nil {
				return result, qErr // stall/process-death cause, not "closed pipe"
			}
			return result, g.Error(err, "could not read output from stdout")
		}

		for {
			// read all available lines
			line, err = stdOutReaderB.ReadString('\n')
			if len(line) == 0 && err != nil {
				if err == io.EOF {
					// No more data available, but EOF marker not found yet
					goto next
				}
				if qErr := dq.getErr(); qErr != nil {
					return result, qErr // stall/process-death cause, not "closed pipe"
				}
				return result, g.Error(err, "could not read output from stdout")
			}

			// g.Warn("line | %s", line)
			if strings.Contains(line, "total_changes:") {
				parts := strings.Fields(line)
				if len(parts) >= 4 {
					total, err := strconv.ParseInt(parts[3], 10, 64)
					if err == nil {
						if before < 0 {
							before = total
						}
						result = duckDbResult{changes: total - before}
					}
				}
			} else if strings.Contains(line, duckDbEOFMarker) {
				return result, nil
			}
		}
	next:
	}
}

// Query runs a sql query, returns `Dataset`
func (duck *DuckDb) Query(sql string, options ...map[string]any) (data Dataset, err error) {
	return duck.QueryContext(context.Background(), sql, options...)
}

// QueryContext runs a sql query with context, returns `Dataset`
func (duck *DuckDb) QueryContext(ctx context.Context, sql string, options ...map[string]any) (data Dataset, err error) {

	ds, err := duck.StreamContext(ctx, sql, options...)
	if err != nil {
		return data, g.Error(err, "could not get datastream")
	}

	data, err = ds.Collect(0)
	if err != nil {
		return data, g.Error(err, "could not collect data")
	}

	ds.Close() // ensure defers are run

	return
}

// Stream runs a sql query, returns `Datastream`
func (duck *DuckDb) Stream(sql string, options ...map[string]any) (ds *Datastream, err error) {
	return duck.StreamContext(duck.Context.Ctx, sql, options...)
}

// StreamContext runs a sql query with context, returns `Datastream`
func (duck *DuckDb) StreamContext(ctx context.Context, sql string, options ...map[string]any) (ds *Datastream, err error) {
	if !cast.ToBool(duck.GetProp("connected")) {
		if err = duck.Open(); err != nil {
			return nil, g.Error(err, "Could not open DuckDB connection")
		}
	}

	queryCtx := g.NewContext(ctx)

	opts := g.M()
	if len(options) > 0 && options[0] != nil {
		opts = options[0]
	}

	columns, describeErr := duck.Describe(sql)

	// If Describe failed for a SELECT/WITH query, the query is broken
	// (e.g. missing table, bad syntax). Fail fast rather than emit empty
	// results — see race where SubmitSQL sometimes returns nil error and
	// the caller would think the query succeeded with 0 rows.
	if describeErr != nil && duckIsSelect(sql) {
		return nil, g.Error(describeErr, "could not describe query")
	}

	// add any specified transforms
	transforms := []map[string]string{}
	fsProps := map[string]string{}
	g.Unmarshal(duck.GetProp("fs_props"), &fsProps)
	if transformsPayload, ok := fsProps["transforms"]; ok {
		if err := g.Unmarshal(transformsPayload, &transforms); err != nil {
			g.Warn("could not unmarshal transform payload: %s", err.Error())
		}
	}

	// A SELECT goes through COPY into the output of the session, as arrow or
	// csv. Other statements (describe, pragma) print csv to stdout.
	isSelectQuery := duckIsSelect(sql)

	useArrow := false
	if isSelectQuery {
		format, err := duck.SessionFormat()
		if err != nil {
			return nil, err
		}
		useArrow = format == dbio.FileTypeArrow
	}

	statement := sql
	if useArrow {
		// the names that the csv reader gives
		names := CleanHeaderRow(columns.Names())
		statement = duckArrowSQL(sql, columns, names)
		for i := range columns {
			columns[i].Name = names[i]
		}
	}

	ds = NewDatastreamContext(queryCtx.Ctx, columns)

	q, err := duck.startQuery(queryCtx.Ctx, sql, statement, isSelectQuery, useArrow)
	if err != nil {
		return nil, err
	}
	reader := q.reader

	if cds, ok := opts["datastream"]; ok {
		// if provided, use it
		ds = cds.(*Datastream)
		ds.Columns = columns
	}

	ds.Inferred = true
	ds.NoDebug = strings.Contains(sql, env.NoDebugKey)
	ds.SetConfig(duck.Props())
	ds.SetConfig(map[string]string{"transforms": g.Marshal(transforms)})
	if !useArrow {
		ds.SetConfig(map[string]string{"delimiter": ",", "header": "true", "null_if": `\N\`})
	}

	ds.Defer(q.end)

	if useArrow {
		err = ds.ConsumeArrowReaderStream(reader)
	} else {
		err = ds.ConsumeCsvReader(reader)
	}
	if err != nil {
		if qErr := q.dq.getErr(); qErr != nil {
			err = g.Error(qErr, err.Error())
		}
		// cancel, so that WaitReady does not block when the stream never got ready
		ds.Context.CaptureErr(err)
		ds.Context.Cancel()
		ds.Close()
		return ds, g.Error(err, "could not read output stream")
	}

	// handle filename, always last column (after the columns are set)
	if cast.ToBool(opts["filename"]) {
		ds.Columns[len(ds.Columns)-1].Name = ds.Metadata.StreamURL.Key
		ds.Metadata.StreamURL.Key = "" // so it is not added again
	}

	if err := q.dq.getErr(); err != nil {
		return ds, err
	} else if describeErr != nil {
		// should never occur, since if Describe fails, SubmitSQL should fail
		// to get better error. but just in case it does, log error
		g.LogError(describeErr)
	}

	return
}

// duckIsSelect reports whether sql is a SELECT or WITH query, which the
// session writes with COPY.
func duckIsSelect(sql string) bool {
	sqlStripped, _ := StripSQLComments(sql)
	sqlLower := strings.TrimSpace(strings.ToLower(sqlStripped))
	return strings.HasPrefix(sqlLower, "select") || strings.HasPrefix(sqlLower, "with")
}

// duckSessionQuery is a query that holds the session lock until end.
type duckSessionQuery struct {
	duck   *DuckDb
	dq     *duckDbQuery
	out    *duckOutput
	reader io.Reader // the output of the query
	once   sync.Once
}

// startQuery takes the session lock and submits statement. A select writes
// its result with COPY into the output of the session, as arrow or csv. The
// caller must call end when the query returns no error.
func (duck *DuckDb) startQuery(ctx context.Context, sql, statement string, isSelect, useArrow bool) (q *duckSessionQuery, err error) {
	// one query at a time on the session
	duck.Context.Lock()

	q = &duckSessionQuery{duck: duck, dq: duck.newQuery(ctx, sql)}
	fail := func() {
		q.dq.finish()
		duck.Context.Unlock()
		q.out.Close()
	}

	if isSelect {
		if q.out, err = newDuckOutput(); err != nil {
			fail()
			return nil, err
		}
		if useArrow {
			// The parallel COPY of the arrow extension crashes the sidecar or
			// garbles the stream. DuckDB picks it for a query with no order
			// (distinct, join, window), even with preserve_insertion_order.
			statement = duckCopySQL(statement, q.out.path, "FORMAT ARROWS, PRESERVE_ORDER true")
		} else {
			statement = duckCopySQL(statement, q.out.path, `FORMAT CSV, HEADER, NULLSTR '\N\'`)
		}
	}

	if err = duck.SubmitSQL(statement, false); err != nil {
		fail()
		return nil, g.Error(err, "Failed to submit SQL")
	}

	q.reader = q.dq.reader
	if q.out != nil {
		// the end marker or the error closes the stdout pipe
		reader, err := q.out.open(func() { io.Copy(io.Discard, q.dq.reader) })
		if qErr := q.dq.getErr(); qErr != nil {
			err = qErr // the cause of a missing output file
		}
		if err != nil {
			fail()
			return nil, g.Error(err, "could not read duckdb output")
		}
		q.reader = &duckOutputReader{Reader: reader, dq: q.dq, arrow: useArrow}
	}

	return q, nil
}

// end stops the query when it did not end, and unlocks the session. It is
// safe to call more than once.
func (q *duckSessionQuery) end() {
	q.once.Do(func() {
		if q.out != nil && !q.dq.isDone() {
			// the arrow reader stops at the end-of-stream marker, before the
			// query ends
			drained := make(chan struct{})
			go func() {
				io.Copy(io.Discard, q.reader)
				close(drained)
			}()
			select {
			case <-drained:
			case <-time.After(2 * time.Second):
			}
		}
		if !q.dq.isDone() {
			// the consumer stopped before the end; the process would block on
			// output that nobody reads
			q.duck.abortQuery(q.dq, g.Error("duckdb query closed before its end"))
		}
		q.dq.finish()
		q.duck.Context.Mux.TryLock()
		q.duck.Context.Unlock() // release lock
		q.out.Close()
	})
}

// QueryArrowContext runs a select and gives its result as Arrow records, with
// no Go rows. columns are the described columns, with the names of the row
// read. The session stays locked until Release. A Release before the end
// stops the query, and kills the process when the query does not end within
// 2 seconds (as an early close of StreamContext does).
func (duck *DuckDb) QueryArrowContext(ctx context.Context, sql string) (reader array.RecordReader, columns Columns, err error) {
	return duck.queryArrow(ctx, sql, false)
}

// ArrowSchemaContext gives the schema and the columns of QueryArrowContext
// from a run of sql that returns no rows. A caller checks the schema here,
// before the query runs: a kill loses a :memory: database and the temp
// tables of the session.
func (duck *DuckDb) ArrowSchemaContext(ctx context.Context, sql string) (schema *arrow.Schema, columns Columns, err error) {
	reader, columns, err := duck.queryArrow(ctx, sql, true)
	if err != nil {
		return nil, nil, err
	}
	defer reader.Release()

	for reader.Next() {
	}
	if err = reader.Err(); err != nil {
		return nil, nil, g.Error(err, "could not read duckdb output")
	}
	return reader.Schema(), columns, nil
}

func (duck *DuckDb) queryArrow(ctx context.Context, sql string, noRows bool) (reader array.RecordReader, columns Columns, err error) {
	if !cast.ToBool(duck.GetProp("connected")) {
		if err = duck.Open(); err != nil {
			return nil, nil, g.Error(err, "Could not open DuckDB connection")
		}
	}

	if !duckIsSelect(sql) {
		return nil, nil, g.Error("duckdb can give arrow records only for a select query")
	}

	columns, err = duck.Describe(sql)
	if err != nil {
		return nil, nil, g.Error(err, "could not describe query")
	}

	format, err := duck.SessionFormat()
	if err != nil {
		return nil, nil, err
	} else if format != dbio.FileTypeArrow {
		return nil, nil, g.Error("duckdb session cannot write arrow (copy_format is csv or the arrow extension did not load)")
	}

	// the names that the row read gives
	names := CleanHeaderRow(columns.Names())
	statement := duckArrowSQL(sql, columns, names)
	for i := range columns {
		columns[i].Name = names[i]
	}
	if noRows {
		// after duckArrowSQL, so that the names do not change
		statement = g.F("SELECT * FROM (\n%s\n) LIMIT 0", strings.TrimRight(strings.TrimSpace(statement), ";"))
	}

	q, err := duck.startQuery(ctx, sql, statement, true, true)
	if err != nil {
		return nil, nil, err
	}

	out := q.reader.(*duckOutputReader)
	ipcReader, err := ipc.NewReader(out)
	if err != nil {
		err = out.Cause(err)
		q.end()
		return nil, nil, g.Error(err, "could not read duckdb output")
	}

	return &duckArrowReader{Reader: ipcReader, ctx: ctx, q: q, out: out}, columns, nil
}

// duckArrowReader reads the arrow output of a query. Release ends the query
// and unlocks the session, once. Retain is not counted.
type duckArrowReader struct {
	*ipc.Reader
	ctx  context.Context
	q    *duckSessionQuery
	out  *duckOutputReader
	done bool  // Next gave false
	err  error // the cause of the end
	once sync.Once
}

func (r *duckArrowReader) Retain() {}

func (r *duckArrowReader) Next() bool {
	if r.done {
		return false
	}
	if err := r.ctx.Err(); err != nil {
		r.done = true
		r.err = g.Error(err, "duckdb query context cancelled")
		return false
	}
	if r.Reader.Next() {
		return true
	}
	r.done = true
	r.err = r.out.Cause(r.Reader.Err())
	return false
}

// Err gives the query error, or an error when the stream stopped before its
// end-of-stream marker.
func (r *duckArrowReader) Err() error {
	if !r.done {
		return r.Reader.Err()
	}
	return r.err
}

func (r *duckArrowReader) Release() {
	r.once.Do(func() {
		r.Reader.Release()
		r.q.end()
	})
}

// duckOutput is the file that a COPY of the session writes to. The platform
// files define newDuckOutput and open.
type duckOutput struct {
	dir    string
	path   string
	reader *os.File
	hold   *os.File // a spare write end of the named pipe
}

func (out *duckOutput) Close() {
	if out == nil {
		return
	}
	for _, file := range []*os.File{out.reader, out.hold} {
		if file != nil {
			file.Close()
		}
	}
	os.RemoveAll(out.dir)
}

// duckOutputReader reads the output of a query. At the end it gives the query
// error, so a query that fails mid-stream is an error and not a short result.
type duckOutputReader struct {
	io.Reader
	dq    *duckDbQuery
	last  time.Time
	arrow bool
	tail  [8]byte // the last bytes read, to find the arrow end-of-stream marker
}

var arrowEOS = [8]byte{0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0}

func (r *duckOutputReader) Read(p []byte) (n int, err error) {
	n, err = r.Reader.Read(p)
	if r.arrow && n > 0 {
		if n >= len(r.tail) {
			copy(r.tail[:], p[n-len(r.tail):n])
		} else {
			copy(r.tail[:], r.tail[n:])
			copy(r.tail[len(r.tail)-n:], p[:n])
		}
	}
	if n > 0 && time.Since(r.last) > time.Second { // throttle lock churn
		r.dq.touch()
		r.last = time.Now()
	}
	if err == io.EOF {
		if qErr := r.dq.getErr(); qErr != nil {
			return n, qErr
		}
	}
	return n, err
}

// Cause explains why the arrow stream stopped. A nil err is a clean end: it is
// an error only when the end-of-stream marker is missing. Otherwise it waits
// briefly for the query to settle and adds its error (exit status, stderr).
func (r *duckOutputReader) Cause(err error) error {
	if err == nil {
		if r.tail == arrowEOS {
			return nil
		}
		err = g.Error("the arrow stream from duckdb ended before its end-of-stream marker")
	}

	// the watcher records a process death within about a second
	for deadline := time.Now().Add(3 * time.Second); r.dq.getErr() == nil && !r.dq.isDone() && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	if qErr := r.dq.getErr(); qErr != nil && !strings.Contains(err.Error(), qErr.Error()) {
		return g.Error(qErr, err.Error())
	}
	return err
}

// duckCopySQL wraps a query in a COPY statement. The newline before the
// parenthesis ends a trailing line comment.
func duckCopySQL(sql, target, options string) string {
	sql = strings.TrimRight(strings.TrimSpace(sql), ";")
	target = strings.ReplaceAll(target, "'", "''")
	return g.F("COPY (\n%s\n) TO '%s' (%s)", sql, target, options)
}

// duckArrowCast is the cast of a column that DuckDB cannot write to Arrow
// without loss. An empty value means no cast.
func duckArrowCast(dbType string) string {
	t := strings.ToUpper(dbType)
	lossy := false
	for _, token := range []string{"ENUM(", "BIGNUM", "VARINT", "INTERVAL", "TIME WITH TIME ZONE", "BIT", "UHUGEINT", "UBIGINT"} {
		lossy = lossy || strings.Contains(t, token)
	}
	lossy = lossy || t == "NULL" || t == `"NULL"` // CTAS of SELECT NULL in DuckDB 2.0
	nested := strings.Contains(t, "[") || strings.HasPrefix(t, "STRUCT(") ||
		strings.HasPrefix(t, "MAP(") || strings.HasPrefix(t, "UNION(") || t == "VARIANT"
	lossy = lossy || t == "VARIANT"

	switch {
	case !lossy:
		return ""
	case nested:
		return "to_json(%s)::VARCHAR"
	case t == "UBIGINT":
		return "CAST(%s AS DECIMAL(20,0))"
	}
	return "CAST(%s AS VARCHAR)"
}

// duckArrowSQL selects the columns of a query by position, with the casts of
// duckArrowCast and the given names. The query stays as it is when no column
// changes.
func duckArrowSQL(sql string, columns Columns, names []string) string {
	changed := false
	exprs := make([]string, len(columns))
	for i, col := range columns {
		expr := g.F("#%d", i+1)
		if cast := duckArrowCast(col.DbType); cast != "" {
			expr = g.F(cast, expr)
			changed = true
		}
		changed = changed || names[i] != col.Name
		exprs[i] = expr + " AS " + `"` + strings.ReplaceAll(names[i], `"`, `""`) + `"`
	}

	if !changed {
		return sql
	}
	sql = strings.TrimRight(strings.TrimSpace(sql), ";")
	return g.F("SELECT %s FROM (\n%s\n)", strings.Join(exprs, ", "), sql)
}

// initScanner is set only once
func (duck *DuckDb) initScanner() {

	// mu guards the state below, shared with the debounce timer callbacks. Each
	// callback takes its own query, so a late timer can't touch a newer one.
	var mu sync.Mutex
	errString := strings.Builder{}
	var errTimer, eofTimer *time.Timer
	var stdOutWriter *io.PipeWriter

	// call with mu held
	// err, when set, reaches the reader instead of a clean EOF. A late timer
	// of an earlier query must not close the writer of the next query.
	resetWriter := func(dq *duckDbQuery, err error) {
		dq.setDone()                  // before the close, so a reader at EOF sees a done query
		dq.writer.CloseWithError(err) // nil err is a plain Close
		if stdOutWriter == dq.writer {
			stdOutWriter = nil // set as nil until next query start
		}
	}

	duck.Proc.SetScanner(func(stderr bool, line string) {
		if stderr {
			duck.stderrTail.add(line)
		}

		// snapshot once, newQuery can swap it concurrently
		dq := duck.getQuery()
		if dq == nil || dq.isDone() {
			return
		}

		dq.touch() // process is responsive; reset the stall clock

		mu.Lock()
		defer mu.Unlock()

		select {
		case <-dq.Context.Ctx.Done():
			resetWriter(dq, dq.Context.Ctx.Err())
			return
		default:
		}

		if stderr {
			// the issue is we don't know when the error message ends.
			// so we have a timer to use as a debouce, to concat the error lines
			if errTimer != nil {
				errTimer.Stop() // cancel timer for new one
			}

			// it can occur that the error outputs right after the EOF marker
			if eofTimer != nil {
				eofTimer.Stop()
				eofTimer = nil
			}

			errString.WriteString(line)
			errTimer = time.AfterFunc(25*time.Millisecond, func() {
				mu.Lock()
				defer mu.Unlock()
				suffix := g.F("For query => %s", dq.SQL)
				qErr := g.Error(errString.String() + "\n" + suffix)
				dq.setErr(qErr)
				errString.Reset()
				resetWriter(dq, qErr) // a stream that is being read ends with the error
			})
		} else {
			if strings.Contains(line, duckDbEOFMarker) {
				if !dq.isStarted() {
					// the marker of an earlier query that failed before its output ended
					return
				}
				g.Trace("duckdb scanner: EOF marker seen")
				if errString.Len() > 0 {
					return // the error timer ends the query with the error
				}
				if eofTimer != nil {
					eofTimer.Stop()
				}
				eofTimer = time.AfterFunc(25*time.Millisecond, func() {
					mu.Lock()
					defer mu.Unlock()
					resetWriter(dq, nil) // since result set ended
				})
			} else if strings.Contains(line, duckDbSOFMarker) {
				g.Trace("duckdb scanner: SOF marker seen")
				stdOutWriter = dq.writer
				dq.setStarted()
			} else if stdOutWriter != nil {
				_, err := stdOutWriter.Write([]byte(line + "\n"))
				if err != nil {
					dq.setErr(g.Error(err, "Failed to write to stdout pipe"))
					resetWriter(dq, nil) // since we errored
				}
			}
		}
	})

}

type DuckDbCopyOptions struct {
	Format             dbio.FileType
	Compression        CompressorType
	PartitionFields    []PartitionLevel // part_year, part_month, part_day, etc.
	PartitionKey       string
	WritePartitionCols bool
	FileSizeBytes      int64
	GeometryCRS        string  // optional, stamps exported geometry columns with this CRS
	Columns            Columns // optional, used to decode hex-encoded binary and geometry
	HexBinary          bool    // binary columns come as hex text (csv), not as blob (arrow)
}

// buildSelectProjection returns the SELECT list for export. For binary columns
// that come as hex text (HexBinary), it emits `unhex(col)::BLOB AS col` so
// parquet output preserves true binary type.
// Geometry columns (hex WKB varchar) are parsed into native geometry so
// parquet output carries GeoParquet metadata. If neither is present,
// returns `*`.
func (opts DuckDbCopyOptions) buildSelectProjection() string {
	if len(opts.Columns) == 0 {
		return "*"
	}
	hasConversion := false
	for _, c := range opts.Columns {
		if (c.IsBinary() && opts.HexBinary) || c.Type.IsGeometry() {
			hasConversion = true
			break
		}
	}
	if !hasConversion {
		return "*"
	}
	parts := make([]string, len(opts.Columns))
	for i, c := range opts.Columns {
		qName := dbio.TypeDbDuckDb.Quote(c.Name)
		switch {
		case c.Type.IsGeometry():
			// try() makes malformed hex a null instead of failing the copy
			expr := g.F("try(st_geomfromwkb(unhex(%s)))", qName)
			if opts.GeometryCRS != "" {
				expr = g.F("st_setcrs(%s, '%s')", expr, strings.ReplaceAll(opts.GeometryCRS, "'", "''"))
			}
			parts[i] = g.F("%s AS %s", expr, qName)
		case c.IsBinary() && opts.HexBinary:
			parts[i] = g.F("unhex(%s)::BLOB AS %s", qName, qName)
		default:
			parts[i] = qName
		}
	}
	return strings.Join(parts, ", ")
}

func (duck *DuckDb) GenerateCopyStatement(fromTable, toLocalPath string, options DuckDbCopyOptions) (sql string, err error) {
	type partExpression struct {
		alias      string
		expression string
	}

	var partExpressions []partExpression

	// validate PartitionLevels
	for _, pl := range options.PartitionFields {
		if !pl.IsValid() {
			return sql, g.Error("invalid partition level: %s", pl)
		} else if options.PartitionKey == "" {
			return "", g.Error("missing partition key")
		}

		keyExpr := duck.partitionKeyTimestampExpr(options.PartitionKey, options.Columns)
		pe := partExpression{
			alias:      g.F("%s_%s", dbio.TypeDbDuckDb.Unquote(options.PartitionKey), pl),
			expression: g.F("date_part('%s', %s)", pl, keyExpr),
		}

		switch pl {
		case PartitionLevelYear:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%Y")
		case PartitionLevelYearMonth:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%Y-%m")
		case PartitionLevelMonth:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%m")
		case PartitionLevelWeek:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%V")
		case PartitionLevelDay:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%d")
		case PartitionLevelHour:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%H")
		case PartitionLevelMinute:
			pe.expression = g.F("strftime(%s, '%s')", keyExpr, "%M")
		default:
			return sql, g.Error("invalid partition field: %s", pl)
		}

		partExpressions = append(partExpressions, pe)
	}

	// validate compression
	fileExtensionExpr := ""
	if options.Format == dbio.FileTypeParquet {
		if g.In(options.Compression, "", "none", "auto") {
			options.Compression = SnappyCompressorType
		}
	}
	if options.Format == dbio.FileTypeCsv {
		if g.In(options.Compression, GzipCompressorType) {
			fileExtensionExpr = g.F("file_extension 'csv.gz',")
		}
	}

	fileSizeBytesExpr := ""
	// duckdb refuses FILE_SIZE_BYTES and PER_THREAD_OUTPUT with PARTITION_BY
	if options.FileSizeBytes > 0 && len(options.PartitionFields) == 0 {
		fileSizeBytesExpr = g.F("per_thread_output true, file_size_bytes %d,", options.FileSizeBytes)
	}

	// build SELECT projection - decodes hex back to BLOB for binary columns when exporting to parquet
	selectExpr := "*"
	if options.Format == dbio.FileTypeParquet {
		selectExpr = options.buildSelectProjection()
		if options.GeometryCRS != "" {
			for _, c := range options.Columns {
				if c.Type.IsGeometry() {
					// st_setcrs resolves a crs string to projjson only when
					// spatial is loaded explicitly, not through autoload
					duck.AddExtension("spatial")
					break
				}
			}
		}
	}

	if len(partExpressions) > 0 {
		partSqlColumns := make([]string, len(partExpressions))
		partSqlExpressions := make([]string, len(partExpressions))
		for i, partExpression := range partExpressions {
			aliasQ := dbio.TypeDbDuckDb.Quote(partExpression.alias)
			partSqlColumns[i] = aliasQ
			partSqlExpressions[i] = g.F("%s as %s", partExpression.expression, aliasQ)
		}

		sql = g.R(
			dbio.TypeDbDuckDb.GetTemplateValue("core.export_to_local_partitions"),
			"table", fromTable,
			"local_path", toLocalPath,
			"format", string(options.Format),
			"file_size_bytes_expr", fileSizeBytesExpr,
			"file_extension_expr", fileExtensionExpr,
			"partition_expressions", strings.Join(partSqlExpressions, ", "),
			"partition_columns", strings.Join(partSqlColumns, ", "),
			"compression", string(options.Compression),
			"write_partition_columns", cast.ToString(options.WritePartitionCols),
			"select_expr", selectExpr,
		)
	} else {
		sql = g.R(
			dbio.TypeDbDuckDb.GetTemplateValue("core.export_to_local"),
			"table", fromTable,
			"local_path", toLocalPath,
			"format", string(options.Format),
			"file_size_bytes_expr", fileSizeBytesExpr,
			"file_extension_expr", fileExtensionExpr,
			"compression", string(options.Compression),
			"select_expr", selectExpr,
		)
	}

	return
}

// partitionKeyTimestampExpr wraps epoch-integer partition keys so DuckDB
// strftime/date_part receive a TIMESTAMP. _sling_loaded_at is Unix seconds
// by default (SLING_LOADED_AT_COLUMN=timestamp stores a real timestamptz).
func (duck *DuckDb) partitionKeyTimestampExpr(key string, cols Columns) string {

	partitionKeyIsEpoch := func(name string, cols Columns) bool {
		if strings.EqualFold(name, "_sling_loaded_at") {
			return true
		}
		for i := range cols {
			if strings.EqualFold(cols[i].Name, name) {
				return cols[i].IsInteger()
			}
		}
		return false
	}

	name := strings.Trim(key, `"`)
	if partitionKeyIsEpoch(name, cols) {
		return g.F("to_timestamp(%s)", key)
	}
	return key
}

// Quote quotes a column name
func (duck *DuckDb) Quote(col string) (qName string) {
	qName = `"` + col + `"`
	return
}

// ResolveVersion gives the DuckDB version to use: the argument, else
// DUCKDB_VERSION, else the MotherDuck pin (a token or an "md:" instance), else
// DuckDbVersion. A caller pins an existing file first (PinFileVersion). The result has
// no "v" and three parts, as the release tags.
func (duck *DuckDb) ResolveVersion(version string) string {
	if version == "" {
		if val := os.Getenv("DUCKDB_VERSION"); val != "" {
			version = val
		} else if duck.GetProp("motherduck_token") != "" || strings.HasPrefix(duck.GetProp("instance"), "md:") {
			version = DuckDbVersionMD
		} else {
			version = DuckDbVersion
		}
	}

	version = strings.TrimPrefix(strings.TrimSpace(version), "v")
	if len(strings.Split(version, ".")) == 2 {
		version += ".0"
	}
	return version
}

// DuckDbFileHeader is the storage version of a DuckDB database file.
type DuckDbFileHeader struct {
	VersionNumber  uint64 // 64 for DuckDB 1.x files, 999 for 2.x files
	Serialization  uint64 // serialization_compatibility of the active database header
	LibraryVersion string // the DuckDB that made the file, for example v1.5.5
}

// ReadDuckDbFileHeader reads the storage version of a DuckDB database file
// without opening it.
func ReadDuckDbFileHeader(path string) (h DuckDbFileHeader, err error) {
	const headerSize = 4096
	f, err := os.Open(path)
	if err != nil {
		return h, g.Error(err, "could not read duckdb file header")
	}
	defer f.Close()

	buf := make([]byte, 3*headerSize)
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return h, g.Error(err, "could not read duckdb file header")
	}
	if n < 12 || string(buf[8:12]) != "DUCK" {
		return h, g.Error("not a duckdb file (no DUCK magic): %s", path)
	}
	if n < len(buf) {
		return h, g.Error("duckdb file is shorter than its headers: %s", path)
	}

	h.VersionNumber = binary.LittleEndian.Uint64(buf[12:20])
	h.LibraryVersion, _, _ = strings.Cut(string(buf[52:84]), "\x00")

	// two database headers; the one with the higher iteration is active
	var iteration uint64
	for _, offset := range []int{headerSize, 2 * headerSize} {
		if it := binary.LittleEndian.Uint64(buf[offset+8 : offset+16]); it >= iteration {
			iteration = it
			h.Serialization = binary.LittleEndian.Uint64(buf[offset+56 : offset+64])
		}
	}
	return h, nil
}

// NeedsV2 is true when DuckDB 1.x cannot open the file. A DuckLake catalog
// written by 2.x keeps version 68 in the main header, so the serialization
// counts too.
func (h DuckDbFileHeader) NeedsV2() bool {
	return h.VersionNumber > 68 || h.Serialization > 7
}

// DuckDbVersionForFile gives the DuckDB CLI version for an existing database
// file: DuckDbVersionV1 for a 1.x file, DuckDbVersion for a 2.x file. It gives
// "" for a new file, or when the header cannot be read (the default applies).
func DuckDbVersionForFile(path string) (version string, reason string) {
	if path == "" || !g.PathExists(path) {
		return "", ""
	}
	h, err := ReadDuckDbFileHeader(path)
	if err != nil {
		g.Debug("duckdb: could not detect the storage version, using the default: %s", err.Error())
		return "", ""
	}
	version = lo.Ternary(h.NeedsV2(), DuckDbVersion, DuckDbVersionV1)
	reason = g.F("duckdb: %s has storage %d/%d (written by %s), using DuckDB %s",
		path, h.VersionNumber, h.Serialization, h.LibraryVersion, version)
	return version, reason
}

// PinFileVersion sets duckdb_version from the storage version of an existing
// database file, so that the CLI and libduckdb of a run can open it and do not
// upgrade it. A version that the user sets (duckdb_version, DUCKDB_VERSION,
// DUCKDB_PATH), storage_version and MotherDuck skip the detection.
func (duck *DuckDb) PinFileVersion(path string) {
	if duck.GetProp("duckdb_version") != "" || os.Getenv("DUCKDB_VERSION") != "" ||
		os.Getenv("DUCKDB_PATH") != "" || duck.GetProp("storage_version") != "" ||
		duck.GetProp("motherduck_token") != "" {
		return
	}
	if wd := duck.GetProp("working_dir"); wd != "" && path != "" && !filepath.IsAbs(path) {
		path = filepath.Join(wd, path) // the CLI runs in working_dir
	}
	if version, reason := DuckDbVersionForFile(path); version != "" {
		g.Debug(reason)
		duck.SetProp("duckdb_version", version)
	}
}

// duckDbPlatform gives the platform name of the DuckDB release assets.
func duckDbPlatform(goos, goarch string) (string, error) {
	switch goos + "/" + goarch {
	case "windows/amd64":
		return "windows-amd64", nil
	case "windows/arm64":
		return "windows-arm64", nil
	case "windows/386":
		return "windows-i386", nil
	case "darwin/386", "darwin/arm", "darwin/arm64", "darwin/amd64":
		return "osx-universal", nil
	case "linux/386":
		return "linux-i386", nil
	case "linux/amd64":
		return "linux-amd64", nil
	case "linux/aarch64", "linux/arm64", "linux/arm":
		return "linux-arm64", nil
	}
	return "", g.Error("OS %s/%s not handled", goos, goarch)
}

// duckDbLibAssets gives the release assets that hold libduckdb, in the order
// to try, and the name of the library file in them. DuckDB 2.0 has only
// duckdb-shared-libs-<platform>.tar.gz, 1.x has only libduckdb-<platform>.zip.
func duckDbLibAssets(version, goos, goarch string) (assets []string, libName string, err error) {
	platform, err := duckDbPlatform(goos, goarch)
	if err != nil {
		return nil, "", err
	}
	switch goos {
	case "windows":
		libName = "duckdb.dll"
	case "darwin":
		libName = "libduckdb.dylib"
	default:
		libName = "libduckdb.so"
	}

	assets = []string{"libduckdb-" + platform + ".zip", "duckdb-shared-libs-" + platform + ".tar.gz"}
	if v, _ := g.VersionNumber(version); v >= 20000 {
		assets[0], assets[1] = assets[1], assets[0]
	}
	return assets, libName, nil
}

// downloadRelease downloads the first release asset of the DuckDB version
// that exists (a 404 on the first one tries the next) and extracts it into
// folder. what names the download in the messages.
func (duck *DuckDb) downloadRelease(what, version string, assets []string, folder string) (paths []map[string]any, err error) {
	baseURL := g.F("https://github.com/duckdb/duckdb/releases/download/v%s/", version)

	g.Info("downloading %s %s for %s/%s", what, version, runtime.GOOS, runtime.GOARCH)
	// a unique folder, so parallel processes do not share the archive
	tmpDir, err := os.MkdirTemp("", "sling-duckdb-")
	if err != nil {
		return nil, g.Error(err, "could not create temp folder for %s download", what)
	}
	defer os.RemoveAll(tmpDir)

	for i, asset := range assets {
		archivePath := path.Join(tmpDir, asset)

		if err = net.DownloadFile(baseURL+asset, archivePath); err != nil {
			if i < len(assets)-1 && strings.Contains(err.Error(), "404") {
				continue
			}
			return nil, g.Error(err, "Unable to download %s", what)
		}

		if strings.HasSuffix(asset, ".zip") {
			paths, err = Unzip(archivePath, folder)
		} else {
			paths, err = UntarGz(archivePath, folder)
		}
		if err != nil {
			return nil, g.Error(err, "could not extract %s archive %s", what, asset)
		}
		return paths, nil
	}
	return nil, g.Error("Unable to download %s: no release asset found", what)
}

// EnsureLibDuckDB gives the path of libduckdb of the DuckDB version (the same
// rule as the CLI), for the ADBC driver. It downloads the library into the
// folder of the CLI of that version when it is missing. DUCKDB_LIB_PATH sets
// the file to use.
func (duck *DuckDb) EnsureLibDuckDB(version string) (libPath string, err error) {
	version = duck.ResolveVersion(version)

	if envPath := os.Getenv("DUCKDB_LIB_PATH"); envPath != "" {
		stat, err := os.Stat(envPath)
		if err != nil {
			return "", g.Error("libduckdb not found: %s", envPath)
		} else if stat.IsDir() {
			return "", g.Error("DUCKDB_LIB_PATH provided is a directory, should be a file: %s", envPath)
		}
		return envPath, nil
	}

	assets, libName, err := duckDbLibAssets(version, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		return "", err
	}

	folderPath := path.Join(env.HomeBinDir(), "duckdb", version)
	libPath = path.Join(folderPath, libName)
	if g.PathExists(libPath) {
		return libPath, nil
	}

	if err = os.MkdirAll(folderPath, 0755); err != nil {
		return "", g.Error(err, "could not create folder %s", folderPath)
	}

	// extract into a unique folder next to the library, then move only the
	// library: the archives also hold headers and a static library
	stageDir, err := os.MkdirTemp(folderPath, ".libduckdb-")
	if err != nil {
		return "", g.Error(err, "could not create temp folder for libduckdb")
	}
	defer os.RemoveAll(stageDir)

	paths, err := duck.downloadRelease("libduckdb", version, assets, stageDir)
	if err != nil {
		return "", err
	}

	var extracted string
	for _, node := range paths {
		uri := strings.TrimPrefix(cast.ToString(node["uri"]), "file://")
		if !cast.ToBool(node["is_dir"]) && filepath.Base(uri) == libName {
			extracted = uri
			break
		}
	}
	if extracted == "" {
		return "", g.Error("cannot find %s after extraction, paths are: %s", libName, g.Marshal(paths))
	}

	if err = os.Rename(extracted, libPath); err != nil && !g.PathExists(libPath) {
		return "", g.Error(err, "could not move %s to %s", libName, folderPath)
	}

	return libPath, nil
}

// EnsureBinDuckDB ensures duckdb binary exists
// if missing, downloads and uses
func (duck *DuckDb) EnsureBinDuckDB(version string) (binPath string, err error) {
	version = duck.ResolveVersion(version)

	if duck.version, err = g.VersionNumber(version); err != nil {
		g.Warn("unable to parse duckdb version (%s): %s", version, err.Error())
	}

	// use specified path to duckdb binary
	if envPath := os.Getenv("DUCKDB_PATH"); envPath != "" {
		if !g.PathExists(envPath) {
			return "", g.Error("duckdb binary not found: %s", envPath)
		}
		if stat, _ := os.Stat(envPath); stat.IsDir() {
			return "", g.Error("DUCKDB_PATH provided is a directory, should be a file: %s", envPath)
		}
		// the flags depend on the version of the binary, not of the setting
		if out, err := exec.Command(envPath, "-version").Output(); err == nil {
			if v, err := duckBinVersion(string(out)); err == nil {
				duck.version = v
			}
		}
		return envPath, nil
	}

	if useTempFile := os.Getenv("DUCKDB_USE_TMP_FILE"); useTempFile != "" {
		DuckDbUseTempFile = cast.ToBool(useTempFile)
	} else if g.In(version, "0.8.0", "0.8.1") {
		// there is a bug with stdin stream in 0.8.1.
		// Out of Memory Error
		DuckDbUseTempFile = true
	}

	folderPath := path.Join(env.HomeBinDir(), "duckdb", version)
	extension := lo.Ternary(runtime.GOOS == "windows", ".exe", "")
	binPath = path.Join(folderPath, "duckdb"+extension)
	found := g.PathExists(binPath)

	checkVersion := func() (bool, error) {

	retry:
		out, err := exec.Command(binPath, "-version").Output()
		if err != nil {
			if strings.Contains(err.Error(), "text file busy") {
				g.Warn("could not get version for duckdb (%s), retrying...", err.Error())
				time.Sleep(1 * time.Second)
				goto retry
			}
			return false, g.Error(err, "could not get version for duckdb")
		}

		if strings.HasPrefix(string(out), "v"+version) {
			return true, nil
		}

		return false, nil
	}

	// TODO: check version if found
	if found {
		ok, err := checkVersion()
		if err != nil {
			return "", g.Error(err, "error checking version for duckdb")
		}
		found = ok // so it can re-download if mismatch
	}

	if !found {
		// we need to download it ourselves
		platform, err := duckDbPlatform(runtime.GOOS, runtime.GOARCH)
		if err != nil {
			return "", err
		}

		// DuckDB 2.0 renamed the CLI asset to duckdb-cli-<platform>.tar.gz.
		// Try the other name on a 404 (version not parsed, or a pre-release).
		assets := []string{"duckdb_cli-" + platform + ".zip", "duckdb-cli-" + platform + ".tar.gz"}
		if duck.version >= 20000 {
			assets[0], assets[1] = assets[1], assets[0]
		}

		paths, err := duck.downloadRelease("duckdb", version, assets, folderPath)
		if err != nil {
			return "", err
		}

		if !g.PathExists(binPath) {
			return "", g.Error("cannot find %s, paths are: %s", binPath, g.Marshal(paths))
		}
	}

	_, err = checkVersion()
	if err != nil {
		return "", g.Error(err, "error checking version for duckdb")
	}

	return binPath, nil
}

// duckBinVersion parses the output of `duckdb -version` (for example "v2.0.0 (Cyanoptera) d54cbbe3df").
func duckBinVersion(out string) (int, error) {
	fields := strings.Fields(out)
	if len(fields) == 0 {
		return 0, g.Error("empty duckdb version output")
	}
	return g.VersionNumber(strings.TrimPrefix(fields[0], "v"))
}

// Describe returns the columns of a query
func (duck *DuckDb) Describe(query string) (columns Columns, err error) {
	// prevent infinite loop
	queryStriped, _ := StripSQLComments(query)
	queryL := strings.TrimSpace(strings.ToLower(queryStriped))
	if !(strings.HasPrefix(queryL, "with") || strings.HasPrefix(queryL, "select")) {
		return columns, nil
	}

	data, err := duck.Query("describe " + query + env.NoDebugKey)
	if err != nil {
		return nil, g.Error(err, "could not describe query")
	}

	// A failing describe (e.g. a missing table) emits its real error
	if dq := duck.getQuery(); len(data.Rows) == 0 && dq != nil {
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			if qErr := dq.getErr(); qErr != nil {
				return nil, g.Error(qErr, "could not describe query")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	columns = DuckDbDescribeColumns(data)

	if len(columns) == 0 {
		return nil, g.Error("no columns found for: %s", query)
	} else {
		g.Trace("duckdb describe got %d column(s)", len(columns))
	}

	return
}

// DuckDbDescribeColumns converts the result of a DuckDB DESCRIBE into columns.
func DuckDbDescribeColumns(data Dataset) (columns Columns) {
	for k, rec := range data.Records() {
		var col Column

		col.Name = cast.ToString(rec["column_name"])
		col.DbType = cast.ToString(rec["column_type"])
		col.Type = NativeTypeToGeneral(col.Name, col.DbType, dbio.TypeDbDuckDb)
		col.Position = k + 1
		col.Sourced = true

		// fill in precision/scale if decimal
		switch dbType := strings.ToLower(col.DbType); {
		case dbType == "hugeint":
			col.DbPrecision = 38
		case dbType == "ubigint":
			col.DbPrecision = 20
		case strings.HasPrefix(dbType, "decimal("):
			dbType = strings.ReplaceAll(dbType, " ", "")
			precScale := strings.ReplaceAll(dbType, "decimal", "")
			precScale = strings.Trim(precScale, "()")
			precScaleParts := strings.Split(precScale, ",")
			col.DbPrecision = cast.ToInt(precScaleParts[0])
			if len(precScaleParts) > 1 {
				col.DbScale = cast.ToInt(precScaleParts[1])
			}
		}

		columns = append(columns, col)
	}
	return columns
}

func (duck *DuckDb) GetScannerFunc(format dbio.FileType) (scanFunc string) {

	switch format {
	case dbio.FileTypeDelta:
		scanFunc = "delta_scanner"
	case dbio.FileTypeIceberg:
		scanFunc = "iceberg_scanner"
	case dbio.FileTypeParquet:
		scanFunc = "parquet_scanner"
	case dbio.FileTypeCsv:
		scanFunc = "csv_scanner"
	}

	return
}

type HttpStreamPart struct {
	Index    int
	FromExpr string
	Columns  Columns

	// Cancel unblocks the producer goroutine in DataflowToHttpStream. Consumers
	// MUST defer it when they range over streamPartChn: leaving the loop early
	// (on an insert error) otherwise strands the producer on an unbuffered send
	// with no reader, hanging the process.
	Cancel context.CancelFunc

	// Done tells the producer that the query of this part returned. Consumers
	// MUST call it after each query: until then, duckdb can read the source
	// of the query again, so the producer keeps the batch and the server.
	// For an Arrow file part, Done also deletes the file.
	Done func()
}

// HttpSpool says which bytes of an http import batch sling keeps, to serve
// a second read of the same query source.
type HttpSpool string

const (
	HttpSpoolFile   HttpSpool = "file"   // all bytes: memory, then a temp file
	HttpSpoolMemory HttpSpool = "memory" // the first HttpReplayMemMax bytes only
)

// HttpReplayMemMax is the number of batch bytes that the replay keeps in memory.
var HttpReplayMemMax int64 = 16 << 20

// httpSpool returns the spool of an http import in format. MotherDuck can read
// the source of one query again (SLING-109), and the csv path keeps all bytes
// as before. Local DuckDB reads an arrow batch one time.
func (duck *DuckDb) httpSpool(format dbio.FileType) HttpSpool {
	switch val := HttpSpool(strings.ToLower(duck.GetProp("http_spool"))); val {
	case HttpSpoolFile, HttpSpoolMemory:
		return val
	case "":
	default:
		g.Warn("invalid http_spool value %q: use file or memory", val)
	}
	if duck.isMotherDuck() || format == dbio.FileTypeCsv {
		return HttpSpoolFile
	}
	return HttpSpoolMemory
}

func (duck *DuckDb) isMotherDuck() bool {
	return duck.GetProp("motherduck_token") != "" ||
		strings.EqualFold(duck.GetProp("type"), string(dbio.TypeDbMotherDuck)) ||
		strings.HasPrefix(duck.GetProp("instance"), "md:")
}

var errHttpReplayLost = g.Error("the http batch replay did not keep all bytes")

// httpReplay keeps the bytes of a batch that duckdb already read.
type httpReplay struct {
	mu     sync.Mutex
	mode   HttpSpool
	memMax int64
	mem    bytes.Buffer
	file   *os.File
	size   int64 // the bytes read from the batch pipe
	kept   int64 // the bytes kept before the replay was lost
	lost   bool
	err    error // why the file spool failed
	closed bool  // removed: keep nothing more
}

// Write keeps p. A replay error does not fail the stream: a later read gets it.
func (r *httpReplay) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.size += int64(len(p))
	switch {
	case r.lost || r.closed:
	case r.file != nil:
		if _, err := r.file.Write(p); err != nil {
			r.drop(g.Error(err, "could not spool duckdb http batch"))
		}
	case int64(r.mem.Len()+len(p)) <= r.memMax:
		r.mem.Write(p)
	case r.mode == HttpSpoolMemory:
		r.drop(nil)
	default:
		file, err := os.CreateTemp(env.GetTempFolder(), "duckdb-http-*.batch")
		if err != nil {
			r.drop(g.Error(err, "could not spool duckdb http batch"))
			break
		}
		r.file = file
		if _, err = r.file.Write(r.mem.Bytes()); err == nil {
			_, err = r.file.Write(p)
		}
		r.mem = bytes.Buffer{}
		if err != nil {
			r.drop(g.Error(err, "could not spool duckdb http batch"))
		}
	}
	return len(p), nil
}

// drop stops keeping bytes and frees the kept ones.
func (r *httpReplay) drop(err error) {
	r.kept = int64(r.mem.Len())
	if r.file != nil {
		r.kept, _ = r.file.Seek(0, io.SeekCurrent)
	}
	r.lost, r.err = true, err
	r.free()
}

// open returns the kept bytes.
func (r *httpReplay) open() (io.ReadSeeker, func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lost || r.closed {
		return nil, nil, errHttpReplayLost
	}
	if r.file == nil {
		return bytes.NewReader(r.mem.Bytes()), func() {}, nil
	}
	f, err := os.Open(r.file.Name())
	if err != nil {
		return nil, nil, g.Error(err, "could not open the duckdb http spool")
	}
	return io.NewSectionReader(f, 0, r.size), func() { f.Close() }, nil
}

// remove frees the kept bytes and stops the replay. It returns the bytes sent.
func (r *httpReplay) remove() (size int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.free()
	return r.size
}

func (r *httpReplay) free() {
	r.mem = bytes.Buffer{}
	if r.file != nil {
		r.file.Close()
		os.Remove(r.file.Name())
		r.file = nil
	}
}

func (r *httpReplay) sent() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.size
}

// lostError explains a second read that the replay cannot serve.
func (r *httpReplay) lostError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return g.Error(r.err, "duckdb read the http import batch again after %s were sent", humanize.IBytes(uint64(r.size)))
	}
	return g.Error("duckdb read the http import batch again after %s were sent, and sling kept only %s (http_spool=%s). Set `http_spool: file` on the connection.",
		humanize.IBytes(uint64(r.size)), humanize.IBytes(uint64(r.kept)), r.mode)
}

// httpBatch is one batch that the local server gives to duckdb. duckdb can
// read the source of one query more than once (MotherDuck does): each read
// serves the bytes that the replay kept, then the rest of the batch pipe.
type httpBatch struct {
	reader  io.Reader
	replay  *httpReplay
	readMu  sync.Mutex
	drained chan struct{} // closed when a read gets to the end of the pipe, or the pipe fails
	eof     bool          // the pipe ended without error; set before drained closes
}

func newHttpBatch(reader io.Reader, mode HttpSpool) *httpBatch {
	b := &httpBatch{
		replay:  &httpReplay{mode: mode, memMax: HttpReplayMemMax},
		drained: make(chan struct{}),
	}
	var once sync.Once
	b.reader = &drainNotifier{Reader: reader, done: func(err error) {
		once.Do(func() {
			b.eof = err == io.EOF
			close(b.drained)
		})
	}}
	return b
}

// serve sends the batch to one GET. If duckdb drops the response, the rest of
// the batch stays in the pipe for the next GET.
func (b *httpBatch) serve(c echo.Context, contentType string, duck *DuckDb, capture func(error)) error {
	b.readMu.Lock()
	defer b.readMu.Unlock()

	var reader io.Reader = io.TeeReader(b.reader, b.replay)
	if size := b.replay.sent(); size > 0 {
		kept, closeKept, err := b.replay.open()
		if err == errHttpReplayLost {
			err = b.replay.lostError()
			capture(err)
		}
		if err != nil {
			return c.String(http.StatusInternalServerError, err.Error())
		}
		defer closeKept()
		g.Debug("duckdb reads the http batch again (%s sent)", humanize.IBytes(uint64(size)))

		select {
		case <-b.drained:
			if b.eof {
				// all bytes are kept: serve them with range support, as a file
				c.Response().Header().Set(echo.HeaderContentType, contentType)
				http.ServeContent(c.Response(), c.Request(), "", time.Time{}, kept)
				return nil
			}
		default:
		}
		reader = io.MultiReader(kept, reader)
	}
	return c.Stream(http.StatusOK, contentType, &activityReader{Reader: reader, duck: duck})
}

// drainNotifier calls done when the reader returns EOF or an error.
type drainNotifier struct {
	io.Reader
	done func(err error)
}

func (dr *drainNotifier) Read(p []byte) (n int, err error) {
	n, err = dr.Reader.Read(p)
	if err != nil {
		dr.done(err)
	}
	return n, err
}

// activityReader resets the stall clock as duckdb consumes the HTTP stream.
type activityReader struct {
	io.Reader
	duck *DuckDb
	last time.Time
}

func (ar *activityReader) Read(p []byte) (n int, err error) {
	n, err = ar.Reader.Read(p)
	if n > 0 && time.Since(ar.last) > time.Second { // throttle lock churn
		ar.duck.TouchQueryActivity()
		ar.last = time.Now()
	}
	return n, err
}

// closeBatchReader stops reading a batch's pipe. The arrow/csv writer flushes
// the tail of a batch into this pipe; if the consumer abandoned it (duckdb
// dropped the response), that flush blocks forever. Closing makes it fail fast.
func closeBatchReader(br *BatchReader) {
	if br == nil {
		return
	}
	if pr, ok := br.Reader.(*io.PipeReader); ok {
		pr.CloseWithError(g.Error("batch reader closed by consumer"))
	}
}

// arrowParts gives the Arrow parts of an import, one part for each bound of sc.
// Rows go through the arrow writer. An Arrow-only dataflow (the arrow lane)
// writes its records as they are, stream after stream. cancel stops the
// producer, and errFn gives the stream error.
func (duck *DuckDb) arrowParts(df *Dataflow, sc StreamConfig) (parts chan *BatchReader, cancel func(), errFn func() error, err error) {
	if !df.ArrowOnly() {
		sc.MaxDecPrecision = env.DdlMaxDecLength // duckdb reads no decimal256
		ds := MergeDataflow(df)
		return ds.NewArrowReaderChnl(sc), ds.Context.Cancel, ds.Err, nil
	}

	var (
		mu        sync.Mutex
		current   *RecordStream
		streamErr error
		stopOnce  sync.Once
	)
	stop := make(chan struct{})
	parts = make(chan *BatchReader)

	setErr := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if streamErr == nil {
			streamErr = err
		}
	}
	errFn = func() error {
		mu.Lock()
		defer mu.Unlock()
		if streamErr != nil {
			return streamErr
		} else if current != nil {
			return current.Err()
		}
		return nil
	}
	cancel = func() {
		stopOnce.Do(func() { close(stop) })
		mu.Lock()
		defer mu.Unlock()
		if current != nil {
			current.Fail(context.Canceled)
		}
	}

	go func() {
		defer close(parts)
		for ds := range df.StreamCh {
			if err := ds.WaitReady(); err != nil {
				setErr(g.Error(err, "error waiting for datastream"))
				return
			}
			if ds.RecordStream() == nil {
				setErr(g.Error("the arrow lane stream %s has no records", ds.ID))
				return
			}
			rs, err := ds.RecordStream().Normalize(ColumnsToArrowSchema(ds.Columns))
			if err != nil {
				err = g.Error(err, "could not normalize the arrow lane records for duckdb")
				ds.RecordStream().Fail(err)
				setErr(err)
				return
			}

			mu.Lock()
			current = rs
			mu.Unlock()

			for br := range rs.NewArrowReaderChnl(sc) {
				select {
				case parts <- br:
				case <-stop:
					closeBatchReader(br)
				}
			}
			if err := rs.Err(); err != nil {
				setErr(err)
				return
			}
		}
	}()

	return parts, cancel, errFn, nil
}

func (duck *DuckDb) DataflowToHttpStream(df *Dataflow, sc StreamConfig) (streamPartChn chan HttpStreamPart, err error) {
	// create fromExprChn channel
	streamPartChn = make(chan HttpStreamPart)
	if sc.Format != dbio.FileTypeArrow && df.ArrowOnly() {
		return streamPartChn, g.Error("the arrow lane cannot use the csv transport")
	}

	// Bind before duckdb gets the URL, so its HEAD request cannot reach a
	// port that is not listening yet, or that another socket took first.
	listener, err := stdnet.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		err = g.Error(err, "could not listen on local port for duckdb http import")
		return streamPartChn, err
	}
	// batchCh gives the next batch to the first GET of its query. current is
	// the batch of the running query, which a later GET reads again.
	batchCh := make(chan *httpBatch)
	var batchMu sync.Mutex
	var current *httpBatch

	// determine content type and format based on sc.Format
	contentType := "text/csv"
	format := dbio.FileTypeCsv // default to CSV
	if sc.Format == dbio.FileTypeArrow {
		contentType = "application/vnd.apache.arrow.stream"
		format = dbio.FileTypeArrow
	}
	spool := duck.httpSpool(format)

	// create http server to serve data
	importContext := g.NewContext(duck.Context.Ctx)

	// The dataflow and the duckdb connection live on separate context trees, so
	// a failure on the source side would otherwise never reach this producer
	// (and vice versa), deadlocking the batch handshake. Bridge them.
	go func() {
		select {
		case <-df.Context.Ctx.Done():
			importContext.Cancel()
		case <-importContext.Ctx.Done():
		}
	}()
	httpURL := g.F("http://%s/data", listener.Addr().String())
	server := echo.New()
	{
		server.Listener = listener
		server.HidePort = true
		server.HideBanner = true

		// Configure server timeouts to handle long pauses
		server.Server.ReadTimeout = 0  // no timeout for reading request
		server.Server.WriteTimeout = 0 // no timeout for writing response
		server.Server.IdleTimeout = 0  // no idle timeout

		// server.Use(middleware.Logger())
		server.Add(http.MethodGet, "/data", func(c echo.Context) (err error) {
			// Hold the lock while waiting, so that parallel GETs of one query
			// cannot take the batch of the next query.
			batchMu.Lock()
			first := current == nil
			if first {
				select {
				case current = <-batchCh:
				case <-importContext.Ctx.Done():
					batchMu.Unlock()
					return c.NoContent(http.StatusOK)
				}
			}
			batch := current
			batchMu.Unlock()

			return batch.serve(c, contentType, duck, func(err error) { df.Context.CaptureErr(err) })
		})

		server.Add(http.MethodHead, "/data", func(c echo.Context) error {
			c.Response().Header().Set("Content-Type", contentType)
			return c.NoContent(http.StatusOK)
		})

		g.Debug("started %s for duckdb direct %s stream (batch_limit=%d)", httpURL, format, sc.BatchLimit)
		go func() {
			if err := server.Start(""); err != http.ErrServerClosed {
				g.LogError(g.Error(err, "duckdb import http server error"))
			}
		}()
	}

	df.SetBatchLimit(sc.BatchLimit)

	var readers chan *BatchReader
	var cancelParts func()
	var streamErr func() error
	if format == dbio.FileTypeArrow {
		readers, cancelParts, streamErr, err = duck.arrowParts(df, sc)
		if err != nil {
			importContext.Cancel()
			server.Close()
			return streamPartChn, err
		}
	} else {
		ds := MergeDataflow(df)

		// Propagate hex-encoding intent from the source dataflow so CastToStringCSV
		if sc.TargetType == "" && ds.Sp != nil && ds.Sp.Config.TargetType != "" {
			sc.TargetType = ds.Sp.Config.TargetType
		}
		if ds.Sp != nil && ds.Sp.Config.BinaryAsHex {
			sc.BinaryAsHex = true
		}
		readers, cancelParts, streamErr = ds.NewCsvReaderChnl(sc), ds.Context.Cancel, ds.Err
	}

	// the arrow writer buffers rows before it sends bytes, so new rows also
	// show progress
	streamDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		last := df.Count()
		for {
			select {
			case <-streamDone:
				return
			case <-ticker.C:
				if count := df.Count(); count != last {
					last = count
					duck.TouchQueryActivity()
				}
			}
		}
	}()

	go func() {
		defer close(streamPartChn)
		defer close(streamDone)
		defer func() {
			// Shut down HTTP server immediately after all batches are processed
			// to prevent interference with subsequent DuckDB queries. Use a fresh
			// context: importContext may already be cancelled, which would skip
			// the graceful shutdown entirely.
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server.Shutdown(shutCtx)
		}()
		// On an early exit the arrow/csv writer may be blocked flushing into a
		// pipe this loop will no longer read. Cancelling the producer breaks
		// that write so its goroutine can finish.
		defer func() {
			if importContext.Ctx.Err() != nil {
				cancelParts()
			}
		}()
		// serve gives one batch to duckdb, and keeps it until the query of
		// the batch returns.
		serve := func(batchR *BatchReader, fromExpr string, partIndex int) bool {
			defer closeBatchReader(batchR)

			pipeR, pipeW := io.Pipe()
			batch := newHttpBatch(pipeR, spool)
			defer func() {
				size := batch.replay.remove()
				g.Debug("duckdb http batch %d: sent %s, replay=%s", partIndex, humanize.IBytes(uint64(size)), spool)
			}()

			queryDone := make(chan struct{})
			select {
			case streamPartChn <- HttpStreamPart{
				Index:    partIndex,
				FromExpr: fromExpr,
				Columns:  batchR.Columns,
				Cancel:   importContext.Cancel,
				Done:     sync.OnceFunc(func() { close(queryDone) }),
			}:
			case <-importContext.Ctx.Done():
				pipeR.CloseWithError(importContext.Ctx.Err())
				pipeW.CloseWithError(importContext.Ctx.Err())
				return false
			}

			// Stream data through pipe
			go func() {
				defer pipeW.Close()
				_, err := io.Copy(pipeW, batchR.Reader)
				if err != nil {
					g.LogError(g.Error(err, "failed to stream %s batch", format))
				}
				// df must have the row error before duckdb sees the short read
				if dsErr := streamErr(); dsErr != nil && df.Err() == nil {
					df.Context.CaptureErr(dsErr)
				}
			}()

			select {
			case batchCh <- batch:
			case <-importContext.Ctx.Done():
				pipeR.CloseWithError(importContext.Ctx.Err())
				return false
			}

			// a query can return before it reads to the end of the batch
			select {
			case <-batch.drained:
			case <-queryDone:
			case <-importContext.Ctx.Done():
				pipeR.CloseWithError(importContext.Ctx.Err())
				return false
			}

			// If no read took the full batch, data stays buffered in the
			// batch pipe, and the writer's next flush blocks on it forever.
			closeBatchReader(batchR)

			select {
			case <-queryDone:
			case <-importContext.Ctx.Done():
				return false
			}

			batchMu.Lock()
			current = nil
			batchMu.Unlock()
			return true
		}

		var partIndex int
		for batchR := range readers {
			fromExpr := duck.ReadArrowExpr(httpURL)
			if format != dbio.FileTypeArrow {
				fromExpr = duck.ReadCsvExpr(httpURL, batchR.Columns)
			}
			if batchR.Batch != nil { // the arrow lane writes records, not batches
				g.Trace("processing duckdb %s batch", format, g.M("id", batchR.Batch.ID(), "part_index", partIndex+1, "max_rows", sc.FileMaxRows))
			}
			if !serve(batchR, fromExpr, partIndex) {
				return
			}
			partIndex++
		}
	}()

	return streamPartChn, nil
}

// DataflowToArrowFiles writes the dataflow to Arrow IPC files in the temp
// folder, one file for each part of sc (FileMaxRows, FileMaxBytes). Each part
// gives a read_arrow of its file. Sling writes file N+1 while duckdb loads
// file N, so at most two files are on disk. Done deletes the file of a part.
func (duck *DuckDb) DataflowToArrowFiles(df *Dataflow, sc StreamConfig) (partChn chan HttpStreamPart, err error) {
	partChn = make(chan HttpStreamPart)

	tempFolder := env.GetTempFolder()
	if err = os.MkdirAll(tempFolder, 0755); err != nil {
		close(partChn)
		return partChn, g.Error(err, "could not create temp folder for duckdb arrow import: %s", tempFolder)
	}

	importContext := g.NewContext(duck.Context.Ctx)
	go func() {
		select {
		case <-df.Context.Ctx.Done():
			importContext.Cancel()
		case <-importContext.Ctx.Done():
		}
	}()

	df.SetBatchLimit(sc.BatchLimit)
	readers, cancelParts, streamErr, err := duck.arrowParts(df, sc)
	if err != nil {
		importContext.Cancel()
		close(partChn)
		return partChn, err
	}

	// writePart copies one batch into a new temp file
	writePart := func(batchR *BatchReader) (path string, size int64, err error) {
		file, err := os.CreateTemp(tempFolder, "duckdb-import-*.arrow")
		if err != nil {
			return "", 0, g.Error(err, "could not create temp file for duckdb arrow import")
		}
		path = file.Name()
		size, err = io.Copy(file, &ctxReader{ctx: importContext.Ctx, Reader: batchR.Reader})
		if cErr := file.Close(); err == nil {
			err = cErr
		}
		if err == nil {
			// the writer ends the pipe without error on a row error, and a
			// failed source can end the stream early: load no part of it
			if err = streamErr(); err == nil {
				err = df.Err()
			}
		}
		if err != nil {
			env.RemoveLocalTempFile(path)
			return "", 0, g.Error(err, "could not write duckdb arrow import file")
		}
		return path, size, nil
	}

	go func() {
		defer close(partChn)

		var paths []string // removed at the end, also when the query did not return
		defer func() {
			if importContext.Ctx.Err() != nil {
				cancelParts() // stops the arrow writer
			}
			for _, path := range paths {
				env.RemoveLocalTempFile(path)
			}
		}()

		var queryDone chan struct{} // of the part that duckdb loads
		waitQuery := func() bool {
			if queryDone == nil {
				return true
			}
			select {
			case <-queryDone:
				return true
			case <-importContext.Ctx.Done():
				return false
			}
		}

		defer func() {
			// on an early exit, the arrow writer must not block on a pipe that
			// nobody reads
			go func() {
				for batchR := range readers {
					closeBatchReader(batchR)
				}
			}()
		}()

		partIndex := 0
		for batchR := range readers {
			path, size, err := writePart(batchR)
			if err != nil {
				closeBatchReader(batchR)
				if importContext.Ctx.Err() == nil && df.Err() == nil {
					df.Context.CaptureErr(err)
				}
				importContext.Cancel()
				return
			}
			if batchR.Counter == 0 {
				env.RemoveLocalTempFile(path) // a part split at the limit can be empty
				continue
			}
			paths = append(paths, path)
			g.Debug("duckdb arrow file %d: %s (%d rows, %s)", partIndex, path, batchR.Counter, humanize.IBytes(uint64(size)))

			if !waitQuery() {
				return
			}

			done := make(chan struct{})
			select {
			case partChn <- HttpStreamPart{
				Index:    partIndex,
				FromExpr: duck.ReadArrowExpr(path),
				Columns:  batchR.Columns,
				Cancel:   importContext.Cancel,
				Done: sync.OnceFunc(func() {
					close(done)
					env.RemoveLocalTempFile(path)
				}),
			}:
			case <-importContext.Ctx.Done():
				return
			}
			queryDone = done
			partIndex++
		}
		waitQuery()
	}()

	return partChn, nil
}

// ctxReader stops a read when ctx is done.
type ctxReader struct {
	io.Reader
	ctx context.Context
}

func (r *ctxReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// DuckDbArrowImportMaxBytes is the default bound of Arrow bytes for one import
// INSERT when file_max_bytes is not set. read_arrow over HTTP keeps the whole
// body in memory, and an arrow_file import keeps two parts on disk.
var DuckDbArrowImportMaxBytes int64 = 128 << 20

func (duck *DuckDb) DefaultCsvConfig() (config StreamConfig) {
	config = DefaultStreamConfig()
	config.FileMaxRows = 250000
	config.Header = true
	config.Delimiter = ","
	config.Escape = `"`
	config.Quote = `"`
	config.NullAs = `\N`
	config.DatetimeFormat = dbio.TypeDbDuckDb.GetTemplateValue("variable.timestampz_layout")
	return config
}

const (
	DuckDbDefaultMaxLineSize = 2000000
	DuckDbLargeMaxLineSize   = 256 * 1024 * 1024
)

// MaxLineSize returns the read_csv max_line_size for the given columns.
// Any column that can hold an unbounded value raises the limit, since one row
// would otherwise exceed DuckDB's 2 MB default. It is a limit, not an
// allocation. The `max_line_size` prop overrides it.
func (duck *DuckDb) MaxLineSize(columns Columns) int {
	if override := duck.GetProp("max_line_size"); override != "" {
		if size := cast.ToInt(override); size > 0 {
			return size
		}
		g.Warn("invalid max_line_size value '%s', ignoring", override)
	}

	for _, c := range columns {
		if c.IsString() {
			return DuckDbLargeMaxLineSize
		}
	}

	return DuckDbDefaultMaxLineSize
}

// ReadCsvExpr returns the read_csv from-expression for the CSV bridge.
// DuckDB sizes its read buffer as 16 × max_line_size and allocates it
// eagerly, so the 256MB raise would demand a 4 GiB block and OOM hosts
// with a smaller memory_limit. An explicit buffer_size caps the
// allocation at max_line_size, the minimum that fits one line.
func (duck *DuckDb) ReadCsvExpr(uri string, columns Columns) string {
	maxLineSize := duck.MaxLineSize(columns)
	return g.F(`read_csv('%s', delim=',', header=True, columns=%s, max_line_size=%d, buffer_size=%d, parallel=false, quote='"', escape='"', nullstr='\N', auto_detect=false)`, uri, duck.GenerateCsvColumns(columns), maxLineSize, maxLineSize)
}

// ReadArrowExpr returns the read_arrow call for an Arrow IPC file or URL. A
// key=value folder in a temp path is not a hive partition.
func (duck *DuckDb) ReadArrowExpr(uri string) string {
	return g.F(`read_arrow('%s', hive_partitioning=false)`, strings.ReplaceAll(uri, "'", "''"))
}

func (duck *DuckDb) GenerateCsvColumns(columns Columns) (colStr string) {
	// {'FlightDate': 'DATE', 'UniqueCarrier': 'VARCHAR', 'OriginCityName': 'VARCHAR', 'DestCityName': 'VARCHAR'}

	colsArr := make([]string, len(columns))
	for i, col := range columns {
		nativeType, err := col.GetNativeType(dbio.TypeDbDuckDb, ColumnTyping{})
		if err != nil {
			g.Warn(err.Error())
		}

		// CSVs cannot handle binary data, so let's set to varchar.
		// https://duckdb.org/docs/sql/functions/blob.html
		if nativeType == "binary" {
			nativeType = "varchar"
		}

		// geometry rides the csv as hex WKB varchar; st_geomfromwkb parses it
		// in the select that reads this csv
		if nativeType == "geometry" {
			nativeType = "varchar"
		}

		colsArr[i] = g.F("'%s':'%s'", col.Name, nativeType)
	}

	return "{" + strings.Join(colsArr, ", ") + "}"
}

func (duck *DuckDb) MakeScanQuery(format dbio.FileType, uri string, fsc FileStreamConfig) (sql string) {

	where := ""
	incrementalWhereCond := "1=1"

	uris := strings.Split(uri, DuckDbURISeparator)
	workDir := duck.GetProp("working_dir")
	for i, val := range uris {
		if workDir != "" {
			val = strings.TrimPrefix(strings.TrimPrefix(val, workDir), "/")
		}
		uris[i] = g.F("'%s'", val) // add quotes
	}

	// reserved word to use for timestamp comparison (when listing)
	if fsc.IncrementalKey != "" && fsc.IncrementalKey != env.ReservedFields.LoadedAt &&
		fsc.IncrementalValue != "" {
		incrementalWhereCond = g.F("%s > %s", dbio.TypeDbDuckDb.Quote(fsc.IncrementalKey), fsc.IncrementalValue)
		where = g.F("where %s", incrementalWhereCond)
	}

	// we need only the types
	if fsc.SchemaOnly {
		where = "where 1=0"
	}

	if format == dbio.FileTypeNone {
		g.Warn("duck.MakeScanQuery: format is empty, cannot determine stream_scanner")
	}

	duckdbFilenameStr := ""
	if fsc.AddsFilenameColumn() {
		duckdbFilenameStr = g.F(", filename = true")
	}

	streamScanner := dbio.TypeDbDuckDb.GetTemplateValue("function." + duck.GetScannerFunc(format))
	if fsc.SQL != "" {
		sql = g.R(
			g.R(fsc.SQL, "stream_scanner", streamScanner),
			"incremental_where_cond", incrementalWhereCond,
			"incremental_value", fsc.IncrementalValue,
			"uri", uri,
			"uris", strings.Join(uris, ", "),
			"filename_expr", duckdbFilenameStr,
		)

		if fsc.Limit > 0 {
			sql = g.F("select * from ( %s ) as t limit %d", sql, fsc.Limit)
		}
		return sql
	}

	fields := fsc.Select
	if len(fields) == 0 || fields[0] == "*" {
		fields = []string{"*"}
	} else {
		fields = dbio.TypeDbDuckDb.QuoteNames(fields...)
	}

	selectStreamScanner := dbio.TypeDbDuckDb.GetTemplateValue("core.select_stream_scanner")
	if selectStreamScanner == "" {
		selectStreamScanner = "select {fields} from {stream_scanner} {where}"
	}

	sql = strings.TrimSpace(g.R(
		g.R(selectStreamScanner, "stream_scanner", streamScanner),
		"fields", strings.Join(fields, ","),
		"uri", uri,
		"uris", strings.Join(uris, ", "),
		"where", where,
		"filename_expr", duckdbFilenameStr,
	))

	if fsc.Limit > 0 {
		sql += fmt.Sprintf(" limit %d", fsc.Limit)
	}

	return sql
}

// StripSQLComments removes all SQL comments (-- or /* */) from the provided SQL string
func StripSQLComments(sql string) (string, error) {
	inQuote := false
	inCommentLine := false
	inCommentMulti := false
	result := strings.Builder{}

	for i := 0; i < len(sql); i++ {
		// Check for comment start/end sequences
		if !inQuote {
			// Check for start of line comment (--)
			if i < len(sql)-1 && sql[i] == '-' && sql[i+1] == '-' && !inCommentMulti {
				inCommentLine = true
				i++ // Skip the second '-'
				continue
			}

			// Check for start of multi-line comment (/*)
			if i < len(sql)-1 && sql[i] == '/' && sql[i+1] == '*' && !inCommentLine {
				inCommentMulti = true
				i++ // Skip the '*'
				continue
			}

			// Check for end of multi-line comment (*/)
			if i < len(sql)-1 && sql[i] == '*' && sql[i+1] == '/' && inCommentMulti {
				inCommentMulti = false
				i++ // Skip the '/'
				continue
			}
		}

		// Handle quotes
		if sql[i] == '\'' && !inCommentLine && !inCommentMulti {
			// Check for escaped quote ('')
			if i < len(sql)-1 && sql[i+1] == '\'' {
				result.WriteByte(sql[i])
				result.WriteByte(sql[i+1])
				i++ // Skip the second quote
				continue
			}
			inQuote = !inQuote
		}

		// End of line comment ends at newline
		if sql[i] == '\n' && inCommentLine {
			inCommentLine = false
		}

		// Only write character if not in a comment
		if !inCommentLine && !inCommentMulti {
			result.WriteByte(sql[i])
		}
	}

	return result.String(), nil
}
