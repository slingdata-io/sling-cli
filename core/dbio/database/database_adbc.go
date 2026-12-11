package database

import (
	"archive/tar"
	"archive/zip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-adbc/go/adbc/drivermgr"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/flarco/g"
	"github.com/flarco/g/net"
	"github.com/klauspost/compress/zstd"
	"github.com/samber/lo"
	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/spf13/cast"
)

// ArrowDBConn is an Arrow FlightSQL connection
type ArrowDBConn struct {
	BaseConn
	URL        string
	db         adbc.Database
	Conn       adbc.Connection
	driverType dbio.Type // Underlying database type for templates

	// arrow lane: set by the eligibility gate before the read. A nil lane
	// means the row path.
	laneRead laneReader
}

// laneReader is the lane's read of an Arrow record reader: the ADBC driver's,
// a native one, or the DuckDB sidecar's.
type laneReader struct {
	lane  iop.ArrowLane
	check LaneSchemaCheck

	// the source columns are the DESCRIBE of the query (DuckDB sidecar), so
	// their json, uuid and geometry types hold for a utf8 field that has no label
	describedTypes bool
}

// LaneSchemaCheck is stage 2 of the arrow lane gate. The sling package builds
// it with the target columns, the update-key column and the logger. It runs
// once per stream, on the real reader schema, before the datastream starts.
// maxCol is the update-key field index for incremental state, or -1.
type LaneSchemaCheck func(src *arrow.Schema, cols iop.Columns) (ok bool, reason string, maxCol int)

// SetArrowLane sets the arrow lane engine on the connection. A nil lane keeps
// the row path. The gate calls this before the read.
func (conn *ArrowDBConn) SetArrowLane(lane iop.ArrowLane, check LaneSchemaCheck) {
	conn.laneRead = laneReader{lane: lane, check: check}
}

// Init initiates the connection
func (conn *ArrowDBConn) Init() error {
	conn.BaseConn.URL = conn.URL
	conn.BaseConn.Type = dbio.TypeDbArrowDBC
	conn.BaseConn.defaultPort = 12345

	// Build ADBC-specific properties map
	// Filter out sling-specific properties and only pass ADBC driver properties
	adbcProps := map[string]string{}

	// List of sling-specific keys to exclude
	excludeKeys := map[string]bool{
		"type":           true,
		"driver_name":    true,
		"orig_prop_keys": true,
		"name":           true,
		"conn":           true,
		"database":       true,
		"schema":         true,
		"url":            true,
	}

	// Property mappings from sling format to ADBC driver format
	// Different drivers expect different property names
	propertyMappings := map[string]string{
		"adbc.postgresql.connection_string": "uri",
		"adbc.sqlserver.connection_string":  "uri",
		"adbc.mssql.connection_string":      "uri",
		"adbc.snowflake.connection_string":  "uri",
		"adbc.sqlite.connection_string":     "uri",
		"adbc.duckdb.connection_string":     "path",
		"adbc.mysql.connection_string":      "uri",
		"adbc.trino.connection_string":      "uri",
		"adbc.clickhouse.connection_string": "uri",
	}

	for key, val := range conn.properties {
		// Skip excluded keys
		if excludeKeys[key] {
			continue
		}

		// Check if there's a property mapping
		if mappedKey, ok := propertyMappings[key]; ok {
			adbcProps[mappedKey] = val
			continue
		}

		// Include driver property and any adbc.* prefixed properties. "path"
		// is the file option of the duckdb and sqlite drivers: dropping it
		// would open an in-memory database instead of the instance file.
		if key == "driver" || key == "driver_entrypoint" || key == "uri" || key == "path" ||
			strings.HasPrefix(key, "adbc.") {
			adbcProps[key] = val
		}

		// the clickhouse driver takes credentials as options, libpq rejects them
		if (key == "username" || key == "password") && strings.EqualFold(conn.GetProp("driver_name"), "clickhouse") {
			adbcProps[key] = val
		}

		// the duckdb driver gives unknown database options to duckdb_set_config
		if key == "storage_compatibility_version" && strings.EqualFold(conn.GetProp("driver_name"), "duckdb") {
			adbcProps[key] = val
		}
	}

	// Resolve driver path if not explicitly provided
	if adbcProps["driver"] == "" {
		driverPath := conn.resolveDriverPath()

		// not found locally, so install it with dbc (which is downloaded if missing)
		if driverPath == "" {
			if driverName := conn.GetProp("driver_name"); driverName != "" && !cast.ToBool(os.Getenv("SLING_DISABLE_DBC_AUTO_INSTALL")) {
				if err := installDriverWithDbc(driverName); err != nil {
					g.Debug("could not auto-install ADBC driver %s: %s", driverName, err.Error())
				} else {
					driverPath = conn.resolveDriverPath()
				}
			}
		}

		if driverPath != "" {
			adbcProps["driver"] = driverPath
			g.Trace("auto-detected ADBC driver: %s", driverPath)
		}
	}

	// Set default entrypoint for known drivers if not explicitly provided
	if adbcProps["entrypoint"] == "" && adbcProps["driver_entrypoint"] == "" {
		driverName := conn.GetProp("driver_name")
		if ep := getDefaultEntrypoint(driverName); ep != "" {
			adbcProps["entrypoint"] = ep
		}
	}

	// Resolve the ADBC driver manager library path if not already set
	resolveDriverManagerLib()

	// not found on the system, so download it (conda-forge is the only channel
	// shipping prebuilt driver-manager binaries; dbc only provides drivers)
	if os.Getenv("ADBC_DRIVER_MANAGER_LIB") == "" && !cast.ToBool(os.Getenv("SLING_DISABLE_DBC_AUTO_INSTALL")) {
		if libPath, err := ensureDriverManagerLib(); err != nil {
			g.Debug("could not auto-download ADBC driver manager: %s", err.Error())
		} else {
			os.Setenv("ADBC_DRIVER_MANAGER_LIB", libPath)
			g.Trace("using downloaded ADBC driver manager: %s", libPath)
		}
	}

	db, err := drivermgr.Driver{}.NewDatabase(adbcProps)
	if err != nil {
		return g.Error(err, "could not init new ADBC database.%s See https://docs.slingdata.io/connections/database-connections/adbc",
			diagnoseADBCLoadError(err))
	}

	conn.db = db
	instance := Connection(conn)
	conn.BaseConn.instance = &instance

	// Determine driver type for template delegation
	driverName := conn.GetProp("driver_name")
	conn.driverType = GetArrowDBCDriverType(driverName)

	if err := conn.BaseConn.Init(); err != nil {
		return err
	}

	// Reload templates with driver-specific overrides
	// (BaseConn.Init() loaded the default ADBC template)
	return conn.LoadTemplates()
}

// isCxxABIError reports whether a load failure is due to the system libstdc++
// being older than the ADBC driver manager requires.
func isCxxABIError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "GLIBCXX_") || strings.Contains(msg, "CXXABI_")
}

// diagnoseADBCLoadError turns a cryptic dynamic-loader failure into actionable
// advice. The prebuilt ADBC libraries are built against newer toolchains than
// some supported distros ship, and the raw loader message ("version
// `GLIBCXX_3.4.29' not found") doesn't say what to do about it.
// Returns a leading-space message, or "" when nothing specific applies.
func diagnoseADBCLoadError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()

	switch {
	case isCxxABIError(err):
		return g.F(" The ADBC driver manager needs a newer C++ runtime (libstdc++) than this system provides%s.%s",
			neededVersion(msg, "GLIBCXX_", "CXXABI_"), libStdCxxRemedy())

	case strings.Contains(msg, "GLIBC_"):
		return g.F(" The ADBC driver manager needs a newer C runtime (glibc) than this system provides%s."+
			" Upgrade the OS, or point ADBC_DRIVER_MANAGER_LIB at a build compatible with this system.",
			neededVersion(msg, "GLIBC_"))

	case strings.Contains(msg, "wrong ELF class"),
		strings.Contains(msg, "incompatible architecture"),
		strings.Contains(msg, "but wrong architecture"):
		return g.F(" The ADBC driver manager was built for a different CPU architecture than this machine (%s/%s)."+
			" Remove the cached copy under %s and retry, or set ADBC_DRIVER_MANAGER_LIB explicitly.",
			runtime.GOOS, runtime.GOARCH, filepath.Join(env.HomeBinDir(), "adbc"))

	case strings.Contains(msg, "ADBC_DRIVER_MANAGER_LIB"):
		// the fork already suggests the env var; don't repeat it
		return ""
	}

	return ""
}

// libStdCxxRemedy fetches a compatible libstdc++ and returns the exact command
// to use it. LD_PRELOAD is the only reliable fix: the loader resolves the
// manager's DT_NEEDED against whichever libstdc++.so.6 is already in the global
// scope, and by the time sling can dlopen anything the system copy is loaded —
// so the newer library must be in place before the process starts.
func libStdCxxRemedy() string {
	generic := " Install a newer libstdc++ (e.g. `apt install libstdc++6` on a current release," +
		" or `conda install -c conda-forge libstdcxx`), or point ADBC_DRIVER_MANAGER_LIB" +
		" at a build compatible with this system."

	if runtime.GOOS != "linux" {
		return generic
	}

	cacheDir := filepath.Join(env.HomeBinDir(), "adbc", AdbcDriverManagerVersion)
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		return generic
	}
	libPath, err := ensureCompatibleLibStdCxx(cacheDir)
	if err != nil {
		g.Debug("could not fetch a compatible libstdc++: %s", err.Error())
		return generic
	}

	return g.F(" A compatible libstdc++ has been downloaded to %s —"+
		" re-run with it preloaded:\n\n    LD_PRELOAD=%s %s\n\n"+
		" To make this permanent, export LD_PRELOAD in your shell profile."+
		" Alternatively install a newer system libstdc++, or point"+
		" ADBC_DRIVER_MANAGER_LIB at a build compatible with this system.",
		libPath, libPath, strings.Join(os.Args, " "))
}

// neededVersion extracts the first required symbol version (e.g. GLIBCXX_3.4.29)
// mentioned in a loader error, formatted for inclusion in a sentence.
func neededVersion(msg string, prefixes ...string) string {
	for _, prefix := range prefixes {
		idx := strings.Index(msg, prefix)
		if idx < 0 {
			continue
		}
		rest := msg[idx:]
		end := strings.IndexFunc(rest, func(r rune) bool {
			return !(r >= '0' && r <= '9') && r != '.' && r != '_' &&
				!(r >= 'A' && r <= 'Z')
		})
		if end > 0 {
			return " (requires " + strings.TrimRight(rest[:end], "._") + ")"
		}
	}
	return ""
}

// getDefaultEntrypoint returns the ADBC driver init function name for known drivers.
// The ADBC driver manager uses this to locate the initialization symbol in the shared library.
func getDefaultEntrypoint(driverName string) string {
	mapping := map[string]string{
		"duckdb": "duckdb_adbc_init",
	}
	if ep, ok := mapping[strings.ToLower(driverName)]; ok {
		return ep
	}
	return ""
}

// resolveDriverManagerLib searches common installation paths for the ADBC driver manager
// shared library and sets the ADBC_DRIVER_MANAGER_LIB env var if found.
// This is called before loading the driver manager so it can be found without
// requiring the user to manually set the env var.
func resolveDriverManagerLib() {
	// Skip if already set
	if os.Getenv("ADBC_DRIVER_MANAGER_LIB") != "" {
		return
	}

	var libName string
	var searchPaths []string

	home, _ := os.UserHomeDir()

	switch runtime.GOOS {
	case "darwin":
		libName = "libadbc_driver_manager.dylib"
		searchPaths = []string{
			"/usr/local/lib",
			"/opt/homebrew/lib",
		}
		// Conda/mamba paths
		if home != "" {
			searchPaths = append(searchPaths,
				filepath.Join(home, "mambaforge", "lib"),
				filepath.Join(home, "miniforge3", "lib"),
				filepath.Join(home, "miniconda3", "lib"),
				filepath.Join(home, "anaconda3", "lib"),
			)
		}
		// Homebrew mambaforge cask path
		searchPaths = append(searchPaths,
			"/opt/homebrew/Caskroom/mambaforge/base/lib",
			"/opt/homebrew/Caskroom/miniforge/base/lib",
		)
		// pip install --user puts .dylib in site-packages
		if home != "" {
			pyGlob := filepath.Join(home, "Library", "Python", "3.*", "lib", "python", "site-packages", "adbc_driver_manager")
			if matches, _ := filepath.Glob(pyGlob); len(matches) > 0 {
				searchPaths = append(searchPaths, matches...)
			}
		}
	case "linux":
		libName = "libadbc_driver_manager.so"
		searchPaths = []string{
			"/usr/lib",
			"/usr/local/lib",
			"/usr/lib/x86_64-linux-gnu",
			"/usr/lib/aarch64-linux-gnu",
			"/lib",
			"/lib64",
		}
		if home != "" {
			searchPaths = append(searchPaths,
				filepath.Join(home, ".local", "lib"),
				filepath.Join(home, "mambaforge", "lib"),
				filepath.Join(home, "miniforge3", "lib"),
				filepath.Join(home, "miniconda3", "lib"),
			)
			// pip install --user puts .so in site-packages
			pyGlob := filepath.Join(home, ".local", "lib", "python3.*", "site-packages", "adbc_driver_manager")
			if matches, _ := filepath.Glob(pyGlob); len(matches) > 0 {
				searchPaths = append(searchPaths, matches...)
			}
		}
	case "windows":
		libName = "adbc_driver_manager.dll"
		// Conda puts DLLs in <prefix>\Library\bin, not <prefix>\lib.
		condaRoots := []string{}
		if home != "" {
			condaRoots = append(condaRoots,
				filepath.Join(home, "mambaforge"),
				filepath.Join(home, "miniforge3"),
				filepath.Join(home, "miniconda3"),
				filepath.Join(home, "anaconda3"),
			)
		}
		if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
			condaRoots = append(condaRoots,
				filepath.Join(localAppData, "mambaforge"),
				filepath.Join(localAppData, "miniforge3"),
				filepath.Join(localAppData, "miniconda3"),
				filepath.Join(localAppData, "Continuum", "anaconda3"),
			)
		}
		if programData := os.Getenv("ProgramData"); programData != "" {
			condaRoots = append(condaRoots,
				filepath.Join(programData, "mambaforge"),
				filepath.Join(programData, "miniforge3"),
				filepath.Join(programData, "miniconda3"),
				filepath.Join(programData, "anaconda3"),
			)
		}
		for _, root := range condaRoots {
			searchPaths = append(searchPaths,
				filepath.Join(root, "Library", "bin"),
				// Active conda env rather than the base install
				filepath.Join(root, "envs", "*", "Library", "bin"),
			)
		}
		// An activated conda env exports its own prefix
		if prefix := os.Getenv("CONDA_PREFIX"); prefix != "" {
			searchPaths = append([]string{filepath.Join(prefix, "Library", "bin")}, searchPaths...)
		}
		// pip puts the DLL in site-packages
		if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
			searchPaths = append(searchPaths,
				filepath.Join(localAppData, "Programs", "Python", "Python3*", "Lib", "site-packages", "adbc_driver_manager"),
			)
		}
		if home != "" {
			searchPaths = append(searchPaths,
				filepath.Join(home, "AppData", "Roaming", "Python", "Python3*", "site-packages", "adbc_driver_manager"),
			)
		}
		if programFiles := os.Getenv("ProgramFiles"); programFiles != "" {
			searchPaths = append(searchPaths, filepath.Join(programFiles, "ADBC", "bin"))
		}
	default:
		return
	}

	// Windows paths may contain globs (conda envs, versioned Python dirs)
	if runtime.GOOS == "windows" {
		expanded := make([]string, 0, len(searchPaths))
		for _, dir := range searchPaths {
			if strings.ContainsAny(dir, "*?") {
				matches, _ := filepath.Glob(dir)
				expanded = append(expanded, matches...)
				continue
			}
			expanded = append(expanded, dir)
		}
		searchPaths = expanded
	}

	for _, dir := range searchPaths {
		libPath := filepath.Join(dir, libName)
		if _, err := os.Stat(libPath); err == nil {
			os.Setenv("ADBC_DRIVER_MANAGER_LIB", libPath)
			g.Trace("auto-detected ADBC driver manager: %s", libPath)
			return
		}
	}
}

// GetArrowDBCDriverType maps ADBC driver names to corresponding database types
// This allows using driver-specific SQL templates
func GetArrowDBCDriverType(driverName string) dbio.Type {
	mapping := map[string]dbio.Type{
		"postgresql": dbio.TypeDbPostgres,
		"postgres":   dbio.TypeDbPostgres,
		"mssql":      dbio.TypeDbSQLServer,
		"sqlserver":  dbio.TypeDbSQLServer,
		"snowflake":  dbio.TypeDbSnowflake,
		"sqlite":     dbio.TypeDbSQLite,
		"duckdb":     dbio.TypeDbDuckDb,
		"bigquery":   dbio.TypeDbBigQuery,
		"mysql":      dbio.TypeDbMySQL,
		"trino":      dbio.TypeDbTrino,
		"clickhouse": dbio.TypeDbClickhouse,
	}
	if t, ok := mapping[strings.ToLower(driverName)]; ok {
		return t
	}
	return dbio.TypeDbArrowDBC // Fallback to ADBC template
}

// getArrowStringValue extracts a string value from an Arrow array at the given index.
// It handles String, LargeString, Binary, and LargeBinary types, and creates a copy
// of the string to avoid referencing Arrow buffer memory which may be freed.
func getArrowStringValue(arr arrow.Array, idx int) string {
	if arr.IsNull(idx) {
		return ""
	}
	switch a := arr.(type) {
	case *array.String:
		return strings.Clone(a.Value(idx))
	case *array.LargeString:
		return strings.Clone(a.Value(idx))
	case *array.Binary:
		return string(a.Value(idx))
	case *array.LargeBinary:
		return string(a.Value(idx))
	default:
		val := iop.GetValueFromArrowArray(arr, idx)
		if val != nil {
			return g.CastToString(val)
		}
		return ""
	}
}

// resolveDriverPath attempts to find the ADBC driver from various locations
// Search order:
// 1. Explicit 'driver' property
// 2. ADBC_DRIVER_PATH environment variable (colon-separated paths on Unix, semicolon on Windows)
// 3. dbc CLI installation paths (~/Library/Application Support/ADBC/Drivers, ~/.dbc/drivers, etc.)
// 4. System library paths (/usr/lib, /usr/local/lib, etc.)
func (conn *ArrowDBConn) resolveDriverPath() string {
	// Check if explicit 'driver' property is set
	if driver := conn.GetProp("driver"); driver != "" {
		return driver
	}

	// Get driver name hint from properties
	driverName := conn.GetProp("driver_name")
	if driverName == "" {
		return ""
	}

	home, err := os.UserHomeDir()
	if err != nil {
		home = ""
	}

	// Platform-specific extension and paths
	var ext string
	var driverPaths []string
	var pathSeparator string

	switch runtime.GOOS {
	case "darwin":
		ext = ".dylib"
		pathSeparator = ":"
		// macOS: dbc installs to ~/Library/Application Support/ADBC/Drivers
		if home != "" {
			driverPaths = []string{
				filepath.Join(home, "Library", "Application Support", "ADBC", "Drivers"),
				filepath.Join(home, ".dbc", "drivers"),
			}
		}
		// System paths for Homebrew and standard locations
		driverPaths = append(driverPaths,
			"/usr/local/lib",
			"/opt/homebrew/lib",
			"/usr/lib",
		)
	case "windows":
		ext = ".dll"
		pathSeparator = ";"
		// Windows: dbc installs to %APPDATA%\adbc\drivers
		appData := os.Getenv("APPDATA")
		if appData != "" {
			driverPaths = append(driverPaths, filepath.Join(appData, "adbc", "drivers"))
		}
		localAppData := os.Getenv("LOCALAPPDATA")
		if localAppData != "" {
			driverPaths = append(driverPaths, filepath.Join(localAppData, "ADBC", "Drivers"))
		}
		if home != "" {
			driverPaths = append(driverPaths,
				filepath.Join(home, ".config", "adbc", "drivers"),
				filepath.Join(home, ".dbc", "drivers"),
			)
		}
		// System paths
		programFiles := os.Getenv("ProgramFiles")
		if programFiles != "" {
			driverPaths = append(driverPaths, filepath.Join(programFiles, "ADBC", "lib"))
		}
	default:
		ext = ".so"
		pathSeparator = ":"
		// Linux: user paths first
		if home != "" {
			driverPaths = []string{
				filepath.Join(home, ".local", "share", "ADBC", "Drivers"),
				filepath.Join(home, ".config", "adbc", "drivers"),
				filepath.Join(home, ".dbc", "drivers"),
			}
		}
		// System paths where apt/deb packages install libraries
		driverPaths = append(driverPaths,
			"/usr/lib",
			"/usr/local/lib",
			"/usr/lib/x86_64-linux-gnu",  // Debian/Ubuntu amd64
			"/usr/lib/aarch64-linux-gnu", // Debian/Ubuntu arm64
			"/lib",
			"/lib64",
			"/opt/arrow/lib", // Common Arrow installation path
		)
	}

	// Check ADBC_DRIVER_PATH environment variable (takes priority after explicit driver property)
	if envPath := os.Getenv("ADBC_DRIVER_PATH"); envPath != "" {
		envPaths := strings.Split(envPath, pathSeparator)
		// Prepend env paths to search first (after explicit driver property)
		driverPaths = append(envPaths, driverPaths...)
	}

	// Look for driver file in each potential location
	for _, basePath := range driverPaths {
		// Try multiple patterns to find the driver
		patterns := []string{
			// Direct in path: /usr/lib/libadbc_driver_postgresql.so
			filepath.Join(basePath, "libadbc_driver_"+driverName+ext),
			filepath.Join(basePath, "*"+driverName+"*"+ext),
			// Pattern: basePath/postgresql/libadbc_driver_postgresql.so
			filepath.Join(basePath, driverName, "*"+driverName+"*"+ext),
			// Pattern: basePath/postgresql-1.9.0/libadbc_driver_postgresql.so
			filepath.Join(basePath, driverName+"-*", "*"+driverName+"*"+ext),
			// Pattern: basePath/*/libadbc_driver_postgresql.so
			filepath.Join(basePath, "*", "*"+driverName+"*"+ext),
		}

		for _, pattern := range patterns {
			matches, _ := filepath.Glob(pattern)
			if len(matches) > 0 {
				return matches[0]
			}
		}
	}

	return ""
}

// DbcVersion is the version of the dbc CLI to download when it's not installed
const DbcVersion = "0.3.0"

// AdbcDriverManagerVersion is the version of the ADBC driver manager to download.
// conda-forge is the only channel publishing prebuilt driver-manager shared
// libraries for every platform we support; dbc distributes drivers, not the manager.
const AdbcDriverManagerVersion = "1.12.0"

// condaDriverManagerBuilds maps GOOS/GOARCH to the conda-forge subdir and build
// string for libadbc-driver-manager. Build strings are version-specific, so these
// must be updated alongside AdbcDriverManagerVersion.
var condaDriverManagerBuilds = map[string]struct{ subdir, build string }{
	"linux/amd64":   {"linux-64", "hb700be7_0"},
	"linux/arm64":   {"linux-aarch64", "hfefdfc9_0"},
	"darwin/amd64":  {"osx-64", "h9536453_0"},
	"darwin/arm64":  {"osx-arm64", "hdf8b884_0"},
	"windows/amd64": {"win-64", "h49e36cd_0"},
}

// ensureDriverManagerLib downloads the ADBC driver manager shared library if it
// isn't already present, and returns its path. The manager is the library that
// sling's bindings dlopen; it then loads the individual database drivers.
func ensureDriverManagerLib() (libPath string, err error) {
	version := AdbcDriverManagerVersion
	if val := os.Getenv("ADBC_DRIVER_MANAGER_VERSION"); val != "" {
		version = val
	}

	var libName string
	switch runtime.GOOS {
	case "windows":
		libName = "adbc_driver_manager.dll"
	case "darwin":
		libName = "libadbc_driver_manager.dylib"
	default:
		libName = "libadbc_driver_manager.so"
	}

	folderPath := filepath.Join(env.HomeBinDir(), "adbc", version)
	libPath = filepath.Join(folderPath, libName)
	if g.PathExists(libPath) {
		return libPath, nil
	}

	build, ok := condaDriverManagerBuilds[runtime.GOOS+"/"+runtime.GOARCH]
	if !ok {
		return "", g.Error("no ADBC driver manager build for %s/%s", runtime.GOOS, runtime.GOARCH)
	}

	pkgURL := g.F("https://conda.anaconda.org/conda-forge/%s/libadbc-driver-manager-%s-%s.conda",
		build.subdir, version, build.build)

	pkgPath := filepath.Join(os.TempDir(), g.F("libadbc-driver-manager-%s.conda", version))
	defer os.Remove(pkgPath)

	g.Info("downloading ADBC driver manager %s for %s/%s", version, runtime.GOOS, runtime.GOARCH)
	if err = net.DownloadFile(pkgURL, pkgPath); err != nil {
		return "", g.Error(err, "unable to download ADBC driver manager")
	}

	if err = os.MkdirAll(folderPath, 0755); err != nil {
		return "", g.Error(err, "could not create adbc folder")
	}

	if err = extractCondaLib(pkgPath, folderPath, libName); err != nil {
		return "", g.Error(err, "could not extract ADBC driver manager")
	}

	if !g.PathExists(libPath) {
		return "", g.Error("cannot find %s after extracting driver manager", libPath)
	}

	return libPath, nil
}

// CondaLibStdCxxVersion is the conda-forge libstdcxx version providing a
// libstdc++ new enough for the ADBC driver manager on distros with an older
// system copy.
const CondaLibStdCxxVersion = "16.1.0"

// conda build hashes differ per architecture, so they must be listed
// explicitly. Update alongside CondaLibStdCxxVersion.
var condaLibStdCxxBuilds = map[string]struct{ subdir, build string }{
	"amd64": {"linux-64", "h934c35e_1"},
	"arm64": {"linux-aarch64", "hef695bb_1"},
}

// ensureCompatibleLibStdCxx downloads a libstdc++ new enough for the ADBC
// driver manager (it needs GLIBCXX_3.4.29; Ubuntu 20.04 ships 3.4.28) and
// returns its path, for the caller to suggest via LD_PRELOAD.
//
// It cannot be applied in-process: the loader resolves the manager's DT_NEEDED
// against whatever libstdc++.so.6 is already in the global scope, and the
// system copy is loaded before sling runs any code. Neither dlopen(RTLD_GLOBAL)
// nor os.Setenv("LD_LIBRARY_PATH") overrides an already-loaded soname.
//
// Called only after a C++ ABI load failure, so a system with a new enough
// libstdc++ never downloads anything.
func ensureCompatibleLibStdCxx(folderPath string) (libStdCxx string, err error) {
	libStdCxx = filepath.Join(folderPath, "libstdc++.so.6")

	if !g.PathExists(libStdCxx) {
		build, ok := condaLibStdCxxBuilds[runtime.GOARCH]
		if !ok {
			return "", g.Error("no libstdc++ build available for linux/%s", runtime.GOARCH)
		}

		pkgName := g.F("libstdcxx-%s-%s", CondaLibStdCxxVersion, build.build)
		pkgURL := g.F("https://conda.anaconda.org/conda-forge/%s/%s.conda", build.subdir, pkgName)

		pkgPath := filepath.Join(os.TempDir(), pkgName+".conda")
		defer os.Remove(pkgPath)

		g.Info("downloading a compatible libstdc++ for the ADBC driver manager")
		if err = net.DownloadFile(pkgURL, pkgPath); err != nil {
			return "", g.Error(err, "unable to download libstdc++")
		}

		if err = extractCondaLib(pkgPath, folderPath, "libstdc++.so.6"); err != nil {
			return "", g.Error(err, "could not extract libstdc++")
		}

		if !g.PathExists(libStdCxx) {
			return "", g.Error("libstdc++ not found after extraction")
		}
	}

	return libStdCxx, nil
}

// isSharedLibName reports whether a file name is a shared library, including
// versioned forms like libfoo.so.1.2.3 and libfoo.112.0.0.dylib.
func isSharedLibName(name string) bool {
	return strings.HasSuffix(name, ".dll") ||
		strings.HasSuffix(name, ".dylib") ||
		strings.Contains(name, ".so")
}

// libStem returns the part of a library file name before the extension, so
// versioned siblings can be matched: libstdc++.so.6 -> libstdc++, and
// libadbc_driver_manager.dylib -> libadbc_driver_manager.
func libStem(libName string) string {
	for _, ext := range []string{".so", ".dylib", ".dll"} {
		if i := strings.Index(libName, ext); i > 0 {
			return libName[:i]
		}
	}
	return libName
}

// extractCondaLib pulls libName out of a .conda package into destDir.
// A .conda file is a zip containing zstd-compressed tarballs; the payload we want
// is the "pkg-" entry. Libraries live under Library/bin on Windows and lib elsewhere.
func extractCondaLib(condaPath, destDir, libName string) (err error) {
	zr, err := zip.OpenReader(condaPath)
	if err != nil {
		return g.Error(err, "could not open conda package")
	}
	defer zr.Close()

	var pkgEntry *zip.File
	for _, f := range zr.File {
		if strings.HasPrefix(f.Name, "pkg-") && strings.HasSuffix(f.Name, ".tar.zst") {
			pkgEntry = f
			break
		}
	}
	if pkgEntry == nil {
		return g.Error("no pkg payload found in conda package")
	}

	rc, err := pkgEntry.Open()
	if err != nil {
		return g.Error(err, "could not open conda payload")
	}
	defer rc.Close()

	zstdReader, err := zstd.NewReader(rc)
	if err != nil {
		return g.Error(err, "could not create zstd reader")
	}
	defer zstdReader.Close()

	// resolved lazily: the versioned file is the real library, the plain name a symlink to it
	symlinks := map[string]string{}
	extracted := map[string]bool{}

	tr := tar.NewReader(zstdReader)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		} else if err != nil {
			return g.Error(err, "could not read conda tar entry")
		}

		// only the shared library itself (and its versioned siblings), not headers.
		// libName is e.g. libadbc_driver_manager.so or libstdc++.so.6; matching on
		// the stem catches libfoo.so.1.2.3 and libfoo.112.0.0.dylib alike.
		base := filepath.Base(header.Name)
		if !strings.HasPrefix(base, libStem(libName)) || !isSharedLibName(base) {
			continue
		}

		switch header.Typeflag {
		case tar.TypeSymlink:
			symlinks[base] = filepath.Base(header.Linkname)
		case tar.TypeReg:
			target := filepath.Join(destDir, base)
			out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0755)
			if err != nil {
				return g.Error(err, "could not create %s", target)
			}
			if _, err = io.Copy(out, tr); err != nil {
				out.Close()
				return g.Error(err, "could not write %s", target)
			}
			out.Close()
			extracted[base] = true
		}
	}

	// the plain library name is a symlink in the package; copy the real file into place
	if !extracted[libName] {
		if link, ok := symlinks[libName]; ok && extracted[link] {
			data, err := os.ReadFile(filepath.Join(destDir, link))
			if err != nil {
				return g.Error(err, "could not read %s", link)
			}
			if err = os.WriteFile(filepath.Join(destDir, libName), data, 0755); err != nil {
				return g.Error(err, "could not write %s", libName)
			}
		}
	}

	return nil
}

// EnsureBinDbc returns the path to the dbc CLI, downloading it if missing.
// dbc (https://columnar.tech/dbc) installs and manages ADBC drivers.
func EnsureBinDbc() (binPath string, err error) {
	version := DbcVersion
	if val := os.Getenv("DBC_VERSION"); val != "" {
		version = val
	}

	// use specified path to dbc binary
	if envPath := os.Getenv("DBC_PATH"); envPath != "" {
		if !g.PathExists(envPath) {
			return "", g.Error("dbc binary not found: %s", envPath)
		}
		if stat, _ := os.Stat(envPath); stat.IsDir() {
			return "", g.Error("DBC_PATH provided is a directory, should be a file: %s", envPath)
		}
		return envPath, nil
	}

	extension := lo.Ternary(runtime.GOOS == "windows", ".exe", "")

	// an existing dbc on PATH is preferred over downloading our own
	if p, err := exec.LookPath("dbc" + extension); err == nil {
		return p, nil
	}

	folderPath := filepath.Join(env.HomeBinDir(), "dbc", version)
	binPath = filepath.Join(folderPath, "dbc"+extension)
	if g.PathExists(binPath) {
		return binPath, nil
	}

	// archives are flat, with the binary at the root
	const baseURL = "https://github.com/columnar-tech/dbc/releases/download/v{version}/dbc-{os}-{arch}-{version}.{ext}"

	var arch, archiveExt string
	switch runtime.GOARCH {
	case "amd64":
		arch = "amd64"
	case "arm64":
		arch = "arm64"
	default:
		return "", g.Error("dbc is not available for %s/%s", runtime.GOOS, runtime.GOARCH)
	}

	switch runtime.GOOS {
	case "windows":
		archiveExt = "zip"
		if arch != "amd64" {
			// no windows/arm64 build; the amd64 binary runs under emulation
			arch = "amd64"
		}
	case "darwin", "linux":
		archiveExt = "tar.gz"
	default:
		return "", g.Error("dbc is not available for %s/%s", runtime.GOOS, runtime.GOARCH)
	}

	downloadURL := g.R(baseURL,
		"version", version, "os", runtime.GOOS, "arch", arch, "ext", archiveExt)

	archivePath := filepath.Join(os.TempDir(), g.F("dbc-%s.%s", version, archiveExt))
	defer os.Remove(archivePath)

	g.Info("downloading dbc %s for %s/%s", version, runtime.GOOS, arch)
	if err = net.DownloadFile(downloadURL, archivePath); err != nil {
		return "", g.Error(err, "unable to download dbc binary")
	}

	if err = os.MkdirAll(folderPath, 0755); err != nil {
		return "", g.Error(err, "could not create dbc folder")
	}

	if archiveExt == "zip" {
		if _, err = iop.Unzip(archivePath, folderPath); err != nil {
			return "", g.Error(err, "error unzipping dbc archive")
		}
	} else if err = g.ExtractTarGz(archivePath, folderPath); err != nil {
		return "", g.Error(err, "error extracting dbc archive")
	}

	if !g.PathExists(binPath) {
		return "", g.Error("cannot find dbc binary at %s after extraction", binPath)
	}

	if err = os.Chmod(binPath, 0755); err != nil {
		return "", g.Error(err, "could not make dbc executable")
	}

	return binPath, nil
}

// installDriverWithDbc installs an ADBC driver via the dbc CLI, downloading dbc if needed.
func installDriverWithDbc(driverName string) (err error) {
	dbcPath, err := EnsureBinDbc()
	if err != nil {
		return g.Error(err, "could not obtain dbc CLI")
	}

	g.Info("installing ADBC driver %s via dbc", driverName)
	out, err := exec.Command(dbcPath, "install", "--level", "user", driverName).CombinedOutput()
	if err != nil {
		return g.Error(err, "could not install ADBC driver %s: %s", driverName, string(out))
	}

	g.Debug("dbc install %s: %s", driverName, strings.TrimSpace(string(out)))
	return nil
}

// Connect opens the ADBC connection
func (conn *ArrowDBConn) Connect(timeOut ...int) (err error) {
	// Re-initialize database if it was closed
	if conn.db == nil {
		if err := conn.Init(); err != nil {
			return g.Error(err, "could not re-initialize ADBC database")
		}
	}

	conn.Conn, err = conn.db.Open(conn.context.Ctx)
	if err != nil {
		return g.Error(err, "could not connect to ADBC database")
	}

	if !cast.ToBool(conn.GetProp("silent")) {
		g.Debug(`opened "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
	}

	conn.SetProp("connected", "true")
	conn.postConnect()

	return nil
}

// Close closes the ADBC connection and database
func (conn *ArrowDBConn) Close() error {
	var connErr, dbErr error

	if conn.Conn != nil {
		connErr = conn.Conn.Close()
		conn.Conn = nil
	}

	if conn.db != nil {
		dbErr = conn.db.Close()
		conn.db = nil
	}

	if !cast.ToBool(conn.GetProp("silent")) && cast.ToBool(conn.GetProp("connected")) {
		g.Debug(`closed "%s" connection (%s)`, conn.Type, conn.GetProp("sling_conn_id"))
	}

	conn.SetProp("connected", "false")

	if connErr != nil {
		return g.Error(connErr, "error closing ADBC connection")
	}
	if dbErr != nil {
		return g.Error(dbErr, "error closing ADBC database")
	}

	return nil
}

// GetTemplateValue returns the template value for the given path
// It first checks the driver-specific template, then falls back to ADBC template
func (conn *ArrowDBConn) GetTemplateValue(path string) string {
	// First try driver-specific template
	if conn.driverType != "" && conn.driverType != dbio.TypeDbArrowDBC {
		value := conn.driverType.GetTemplateValue(path)
		if value != "" {
			return value
		}
	}
	// Fall back to ADBC template, then to the defaults of LoadTemplates
	if value := conn.Type.GetTemplateValue(path); value != "" {
		return value
	}
	return conn.template.Value(path)
}

// GetNativeType returns the native column type from generic
func (conn *ArrowDBConn) GetNativeType(col iop.Column) (nativeType string, err error) {
	var ct iop.ColumnTyping
	if val := conn.GetProp("column_typing"); val != "" {
		g.Unmarshal(val, &ct)
	}
	return col.GetNativeType(conn.driverType, ct)
}

func (conn *ArrowDBConn) Template() dbio.Template {
	return conn.template
}

func (conn *ArrowDBConn) Quote(field string) string {
	return conn.template.Quote(field)
}

func (conn *ArrowDBConn) Unquote(field string) string {
	return conn.template.Unquote(field)
}

// LoadTemplates loads the appropriate yaml template
// For ADBC, it merges the driver-specific template with the ADBC template
// Driver template is base, ADBC template overrides for ADBC-specific behavior
func (conn *ArrowDBConn) LoadTemplates() error {
	// Load ADBC template without base
	adbcTemplate, err := conn.Type.Template(false)
	if err != nil {
		return g.Error(err, "could not load ADBC template")
	}

	// If we have a driver type, start with driver template as base
	if conn.driverType != "" && conn.driverType != dbio.TypeDbArrowDBC {
		driverTemplate, err := conn.driverType.Template()
		if err != nil {
			g.Warn("could not load driver template for %s: %v", conn.driverType, err)
			conn.template = adbcTemplate
			return nil
		}

		// Start with driver template, then overlay ADBC-specific values
		// This allows driver SQL syntax to be used, with ADBC overrides where needed
		for k, v := range adbcTemplate.Core {
			driverTemplate.Core[k] = v
		}
		for k, v := range adbcTemplate.Metadata {
			driverTemplate.Metadata[k] = v
		}
		for k, v := range adbcTemplate.Analysis {
			driverTemplate.Analysis[k] = v
		}
		for k, v := range adbcTemplate.Function {
			driverTemplate.Function[k] = v
		}
		for k, v := range adbcTemplate.Variable {
			driverTemplate.Variable[k] = v
		}

		conn.template = driverTemplate
		conn.Type = conn.driverType

		return nil
	}

	// load with base
	conn.template, err = conn.Type.Template(true)
	if err != nil {
		return g.Error(err, "could not load ADBC template")
	}

	// a driver that sling does not know gets the ANSI rename. Clone first:
	// the maps are shared with the template cache.
	if conn.template.Core["rename_table"] == "" {
		conn.template.Core = maps.Clone(conn.template.Core)
		conn.template.Core["rename_table"] = "alter table {table} rename to {new_table}"
	}

	return nil
}

// adbcResult implements sql.Result for ADBC operations
type adbcResult struct {
	rowsAffected int64
}

func (r adbcResult) LastInsertId() (int64, error) {
	return 0, nil
}

func (r adbcResult) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

// ExecContext executes a SQL statement (read-only operations)
func (conn *ArrowDBConn) ExecContext(ctx context.Context, sql string, args ...interface{}) (result sql.Result, err error) {
	if conn.Conn == nil {
		return nil, g.Error("ADBC connection is not open")
	}

	stmt, err := conn.Conn.NewStatement()
	if err != nil {
		return nil, g.Error(err, "could not create ADBC statement")
	}
	defer stmt.Close()

	// Handle argument substitution if any
	if len(args) > 0 {
		for _, arg := range args {
			switch val := arg.(type) {
			case int, int64, int8, int32, int16:
				sql = strings.Replace(sql, "?", cast.ToString(val), 1)
			case float32, float64:
				sql = strings.Replace(sql, "?", cast.ToString(val), 1)
			case nil:
				sql = strings.Replace(sql, "?", "NULL", 1)
			default:
				v := strings.ReplaceAll(cast.ToString(val), "'", "''")
				sql = strings.Replace(sql, "?", "'"+v+"'", 1)
			}
		}
	}

	conn.LogSQL(sql)

	if err := stmt.SetSqlQuery(sql); err != nil {
		return nil, g.Error(err, "could not set SQL query")
	}

	rowsAffected, err := stmt.ExecuteUpdate(ctx)
	if err != nil {
		return nil, g.Error(err, "could not execute SQL")
	}

	return adbcResult{rowsAffected: rowsAffected}, nil
}

// StreamRowsContext streams query results as a datastream using Arrow record batches
func (conn *ArrowDBConn) StreamRowsContext(ctx context.Context, sql string, options ...map[string]interface{}) (ds *iop.Datastream, err error) {
	if conn.Conn == nil {
		return nil, g.Error("ADBC connection is not open")
	}

	queryContext := g.NewContext(ctx)

	// Get options
	limit := uint64(0)
	noArrowLane := false
	arrowRecords := false
	laneOnly := false
	var srcCols iop.Columns
	if len(options) > 0 {
		if val, ok := options[0]["limit"]; ok {
			limit = cast.ToUint64(val)
		}
		if val, ok := options[0]["no_arrow_lane"]; ok {
			noArrowLane = cast.ToBool(val)
		}
		// Only the lane's own read wants records. Every other caller (schema,
		// count and DDL queries on the same connection) consumes rows, and an
		// Arrow-only stream cannot serve them.
		if val, ok := options[0]["arrow_records"]; ok {
			arrowRecords = cast.ToBool(val)
		}
		// a connection with its own driver reads here only for the lane
		if val, ok := options[0]["lane_only"]; ok {
			laneOnly = cast.ToBool(val)
		}
		if val, ok := options[0]["columns"].(iop.Columns); ok {
			srcCols = val
		}
	}

	// Create and configure statement
	stmt, err := conn.Conn.NewStatement()
	if err != nil {
		return nil, g.Error(err, "could not create ADBC statement")
	}

	conn.LogSQL(sql)

	if err := stmt.SetSqlQuery(sql); err != nil {
		stmt.Close()
		return nil, g.Error(err, "could not set SQL query")
	}

	// the MySQL driver defaults to 1000-row batches, which costs about 2x CPU
	if arrowRecords && conn.driverType == dbio.TypeDbMySQL {
		if err := stmt.SetOption("adbc.statement.batch_size", "100000"); err != nil {
			g.Debug("could not set the ADBC batch size: %s", err.Error())
		}
	}

	// Execute query
	reader, _, err := stmt.ExecuteQuery(ctx)
	if err != nil {
		stmt.Close()
		return nil, g.Error(err, "could not execute query")
	}

	// Arrow lane: stage 2 of the gate runs on the real reader schema, before
	// the datastream starts, so the stream mode never changes after Start.
	if arrowRecords && !noArrowLane && limit == 0 {
		ds, err = conn.laneRead.stream(queryContext, conn, sql, reader, srcCols, func() { stmt.Close() })
		if !errors.Is(err, ErrArrowLaneDeclined) {
			return ds, err
		}
	}

	if laneOnly {
		reader.Release()
		stmt.Close()
		queryContext.Cancel()
		return nil, ErrArrowLaneDeclined
	}

	columns := iop.ArrowSchemaToColumns(reader.Schema()).KeepCatalogTypes(srcCols)
	ds = iop.NewDatastreamIt(queryContext.Ctx, columns, conn.makeRecordNextFunc(queryContext, reader, stmt, limit))
	setStreamProps(conn, ds, sql)

	err = ds.Start()
	if err != nil {
		queryContext.Cancel()
		return ds, g.Error(err, "could not start datastream")
	}

	return ds, nil
}

// stream is the lane's read over an Arrow record reader. It runs stage 2 of
// the gate on the reader schema. A decline returns ErrArrowLaneDeclined and
// keeps the reader open, so the caller can read it on the row path or close
// it. Otherwise the stream owns the reader, and closeReader runs after the
// last record. conn gives the stream props (metadata, transforms). srcCols
// are the catalog columns of the source, which give the precision and scale
// of a decimal that the driver gives as text.
func (lr laneReader) stream(queryContext *g.Context, conn Connection, sql string, reader array.RecordReader, srcCols iop.Columns, closeReader func()) (ds *iop.Datastream, err error) {
	if lr.lane == nil || lr.check == nil {
		return nil, ErrArrowLaneDeclined
	}

	laneRead, ok, maxCol := lr.accept(reader.Schema(), srcCols)
	if !ok {
		return nil, ErrArrowLaneDeclined
	}

	ds = lr.arrowDatastream(queryContext, laneRead, reader, closeReader, maxCol)
	setStreamProps(conn, ds, sql)

	// the gate classified the transforms, so the lane evaluates them on
	// records instead of rows. The sink still casts (Normalize) and renames
	// (Project) the transformed records.
	if err = lr.setArrowLaneTransforms(conn, ds); err != nil {
		queryContext.Cancel()
		return ds, g.Error(err, "could not set the arrow lane transforms")
	}

	if err = ds.Start(); err != nil {
		queryContext.Cancel()
		return ds, g.Error(err, "could not start datastream")
	}

	return ds, nil
}

// accept runs stage 2 of the gate on a reader schema. The check logs its own
// decline line, once.
func (lr laneReader) accept(schema *arrow.Schema, srcCols iop.Columns) (laneRead *adbcLaneRead, ok bool, maxCol int) {
	// the lane reads the driver's type labels; the row path keeps the
	// plain columns and infers from the values, as before the lane
	laneRead = newAdbcLaneRead(schema, srcCols)
	if lr.describedTypes {
		laneRead.keepDescribedTypes(srcCols)
	}
	ok, _, maxCol = lr.check(laneRead.schema, laneRead.columns)
	return laneRead, ok, maxCol
}

func setStreamProps(conn Connection, ds *iop.Datastream, sql string) {
	ds.NoDebug = strings.Contains(sql, noDebugKey)
	ds.Inferred = !InferDBStream && ds.Columns.Sourced()

	if !ds.NoDebug {
		ds.SetMetadata(conn.GetProp("METADATA"))
		ds.SetConfig(conn.Props())
	}
}

// arrowDatastream builds the Arrow-mode datastream: the reader goroutine
// pushes records into a RecordStream and the sink pulls them. No []any row is
// built and no string is cloned.
func (lr laneReader) arrowDatastream(queryContext *g.Context, laneRead *adbcLaneRead, reader array.RecordReader, closeReader func(), maxCol int) *iop.Datastream {
	// a reader with many sources changes the records in its own goroutines
	toLane := laneRead.Record
	if tr, ok := reader.(laneRecordTransformer); ok {
		tr.SetRecordTransform(laneRead.Record)
		toLane = func(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
			rec.Retain()
			return rec, nil
		}
	}

	rs := iop.NewRecordStream(queryContext, lr.lane, laneRead.schema, iop.ArrowLaneBuffer)
	rs.Columns = laneRead.columns // the labels, which the plain schema does not carry
	if maxCol >= 0 {
		rs.TrackMax(maxCol)
	}

	ds := iop.NewDatastreamArrow(queryContext.Ctx, laneRead.columns, rs)

	go func() {
		defer closeReader()
		defer reader.Release()

		for reader.Next() {
			// the reader owns its record until the next Next, so the stream
			// gets its own reference
			record, err := toLane(reader.Record())
			if err != nil {
				rs.Close(err)
				return
			}
			if err := rs.Push(record); err != nil {
				// Push released the record. Close the stream so a Drain
				// goroutine that ranges over it can end.
				rs.Close(nil)
				return
			}
		}

		if err := reader.Err(); err != nil {
			rs.Close(g.Error(err, "error reading Arrow records"))
			return
		}
		rs.Close(nil)
	}()

	return ds
}

// laneRecordTransformer is a record reader that changes each record to the
// lane schema itself. fn returns a record that the caller owns. The reader
// calls fn before Next returns the record.
type laneRecordTransformer interface {
	SetRecordTransform(fn func(arrow.RecordBatch) (arrow.RecordBatch, error))
}

// setArrowLaneTransforms hands the source transforms to the record stream, so
// the lane evaluates them on records. The payload is the same one the stream
// processor parsed into ds.Sp.Config.Transforms, so both paths run the same
// functions map.
func (lr laneReader) setArrowLaneTransforms(conn Connection, ds *iop.Datastream) error {
	prop := conn.GetProp("transforms")
	if strings.TrimSpace(prop) == "" {
		return nil
	}

	// the prop is JSON text, as BaseConn.setTransforms reads it
	var payload any
	if err := g.Unmarshal(prop, &payload); err != nil {
		return g.Error(err, "could not parse the source transforms")
	}
	stages, err := iop.ParseStageTransforms(payload)
	if err != nil {
		return g.Error(err, "could not parse the source transforms")
	}
	if len(stages) == 0 {
		return nil
	}

	// the gate classified these stages, so a failure here is a wiring bug: the
	// stream must not run without them
	return ds.SetArrowTransform(stages)
}

// makeRecordNextFunc tears each record into []any rows, for the row path.
func (conn *ArrowDBConn) makeRecordNextFunc(queryContext *g.Context, reader array.RecordReader, stmt adbc.Statement, limit uint64) func(it *iop.Iterator) bool {
	var currentRecord arrow.Record
	var previousRecord arrow.Record // Keep previous record until next iteration to prevent string memory corruption
	var currentRowIdx int
	var recordChan = make(chan arrow.Record, 10)

	// Stream records in a goroutine
	go func() {
		defer close(recordChan)
		defer reader.Release()
		defer stmt.Close()

		for reader.Next() {
			record := reader.Record()
			record.Retain() // Retain so it doesn't get freed
			select {
			case recordChan <- record:
			case <-queryContext.Ctx.Done():
				record.Release()
				return
			}
		}

		if err := reader.Err(); err != nil {
			queryContext.CaptureErr(g.Error(err, "error reading Arrow records"))
		}
	}()

	return func(it *iop.Iterator) bool {
		// Release the previous record (now safe since its data has been consumed)
		release := func() {
			if previousRecord != nil {
				previousRecord.Release()
				previousRecord = nil
			}
			if currentRecord != nil {
				currentRecord.Release()
				currentRecord = nil
			}
		}

		if limit > 0 && uint64(it.Counter) >= limit {
			release()
			return false
		}

		if previousRecord != nil {
			previousRecord.Release()
			previousRecord = nil
		}

		// Fetch the next record batch. Skip zero-row batches, which are valid Arrow.
		for currentRecord == nil || currentRowIdx >= int(currentRecord.NumRows()) {
			if currentRecord != nil && currentRecord.NumRows() == 0 {
				currentRecord.Release() // no row of it was read
			} else {
				// Move current to previous (will be released on next iteration)
				previousRecord = currentRecord
			}
			currentRecord = nil

			select {
			case record, ok := <-recordChan:
				if !ok {
					// Channel closed, no more records
					release()
					return false
				}
				currentRecord = record
				currentRowIdx = 0
			case <-queryContext.Ctx.Done():
				release()
				return false
			}
		}

		// Convert current row to interface{} slice
		// Copy string values since Arrow buffer memory may be reused
		it.Row = make([]interface{}, currentRecord.NumCols())
		for colIdx := 0; colIdx < int(currentRecord.NumCols()); colIdx++ {
			col := currentRecord.Column(colIdx)
			val := iop.GetValueFromArrowArray(col, currentRowIdx)
			// Copy string values to avoid referencing Arrow buffer memory
			if s, ok := val.(string); ok {
				val = strings.Clone(s)
			}
			it.Row[colIdx] = val
		}

		currentRowIdx++
		return true
	}
}

// GetSQLColumns returns columns for a SQL query using Arrow schema
// This avoids wrapping with LIMIT which may not work for all database types
func (conn *ArrowDBConn) GetSQLColumns(table Table) (columns iop.Columns, err error) {
	if !table.IsQuery() {
		return conn.GetColumns(table.FullName())
	}

	sql := table.SQL
	if sql == "" {
		sql = table.Select()
	}

	// Prefer the schema-only call: it does not run the query.
	if schema, err := conn.ExecuteSchema(sql); err == nil {
		return iop.ArrowSchemaToColumns(schema), nil
	}

	// Fallback: run the query with limit 1. The arrow lane is off here: this
	// call only wants the columns, and it never drains the stream.
	ds, err := conn.StreamRowsContext(conn.Context().Ctx, sql, g.M("limit", 1, "no_arrow_lane", true))
	if err != nil {
		return columns, g.Error(err, "GetSQLColumns Error")
	}

	err = ds.WaitReady()
	if err != nil {
		return columns, g.Error(err, "Datastream Error")
	}

	ds.Collect(0) // advance the datastream so it can close
	return ds.Columns, nil
}

// adbcCatalog is one row of ADBC GetObjects. Null values decode to zero values.
type adbcCatalog struct {
	Name    string `json:"catalog_name"`
	Schemas []struct {
		Name   string        `json:"db_schema_name"`
		Tables []adbcObjects `json:"db_schema_tables"`
	} `json:"catalog_db_schemas"`
}

type adbcObjects struct {
	Catalog string       `json:"-"`
	Schema  string       `json:"-"`
	Name    string       `json:"table_name"`
	Type    string       `json:"table_type"`
	Columns []adbcColumn `json:"table_columns"`
}

var adbcTypeSizeRegex = regexp.MustCompile(`\(\s*(\d+)\s*(?:,\s*(\d+))?\s*\)`)

type adbcColumn struct {
	Name          string `json:"column_name"`
	Position      int    `json:"ordinal_position"`
	TypeName      string `json:"xdbc_type_name"`
	ColumnSize    int    `json:"xdbc_column_size"`
	DecimalDigits int    `json:"xdbc_decimal_digits"`
}

func (o adbcObjects) IsView() bool {
	return strings.Contains(strings.ToUpper(o.Type), "VIEW")
}

// hasMetadata reports whether the template has the metadata query. A driver
// that sling does not know has none, so the ADBC catalog calls replace them.
func (conn *ArrowDBConn) hasMetadata(key string) bool {
	return strings.TrimSpace(conn.template.Metadata[key]) != ""
}

// getObjects returns the tables of ADBC GetObjects, at most down to depth.
// The driver reads the names as search patterns, so the exact names are
// matched again here. A driver without schemas (e.g. SQLite) finds nothing
// for a schema name, so then its tables match any schema name.
func (conn *ArrowDBConn) getObjects(depth adbc.ObjectDepth, catalog, schema, table string) (objects []adbcObjects, schemas []string, err error) {
	objects, schemas, err = conn.readObjects(depth, catalog, schema, table, false)
	if err == nil && schema != "" && len(schemas) == 0 {
		return conn.readObjects(depth, catalog, "", table, true)
	}
	return
}

func (conn *ArrowDBConn) readObjects(depth adbc.ObjectDepth, catalog, schema, table string, noSchema bool) (objects []adbcObjects, schemas []string, err error) {
	if conn.Conn == nil {
		return nil, nil, g.Error("ADBC connection is not open")
	}

	filter := func(s string) *string { return lo.Ternary(s == "", nil, &s) }
	reader, err := conn.Conn.GetObjects(conn.Context().Ctx, depth, filter(catalog), filter(schema), filter(table), nil, nil)
	if err != nil {
		return nil, nil, g.Error(err, "could not get the ADBC objects")
	}
	defer reader.Release()

	match := func(name, want string) bool { return want == "" || strings.EqualFold(name, want) }
	for reader.Next() {
		var buf strings.Builder
		if err = array.RecordToJSON(reader.Record(), &buf); err != nil {
			return nil, nil, g.Error(err, "could not read the ADBC objects")
		}
		dec := json.NewDecoder(strings.NewReader(buf.String()))
		for dec.More() {
			var cat adbcCatalog
			if err = dec.Decode(&cat); err != nil {
				return nil, nil, g.Error(err, "could not decode the ADBC objects")
			}
			for _, s := range cat.Schemas {
				if !match(s.Name, schema) || (noSchema && s.Name != "") {
					continue
				}
				schemas = append(schemas, s.Name)
				for _, t := range s.Tables {
					if match(t.Name, table) {
						t.Catalog, t.Schema = cat.Name, s.Name
						objects = append(objects, t)
					}
				}
			}
		}
	}
	return objects, schemas, reader.Err()
}

// GetSchemas returns the schemas
func (conn *ArrowDBConn) GetSchemas() (iop.Dataset, error) {
	if conn.hasMetadata("schemas") {
		return conn.BaseConn.GetSchemas()
	}

	data := iop.NewDataset(iop.NewColumnsFromFields("schema_name"))
	_, schemas, err := conn.getObjects(adbc.ObjectDepthDBSchemas, "", "", "")
	if err != nil {
		return data, err
	}
	for _, name := range lo.Uniq(schemas) {
		if name != "" {
			data.Append([]any{name})
		}
	}
	return data, nil
}

// objectsDataset returns the tables or views (or both) of a schema
func (conn *ArrowDBConn) objectsDataset(schema string, tables, views bool) (iop.Dataset, error) {
	data := iop.NewDataset(iop.NewColumnsFromFields("schema_name", "table_name", "is_view"))
	objects, _, err := conn.getObjects(adbc.ObjectDepthTables, "", schema, "")
	if err != nil {
		return data, err
	}
	for _, o := range objects {
		if (o.IsView() && views) || (!o.IsView() && tables) {
			data.Append([]any{o.Schema, o.Name, o.IsView()})
		}
	}
	return data, nil
}

// GetTables returns the tables of a schema
func (conn *ArrowDBConn) GetTables(schema string) (iop.Dataset, error) {
	if conn.hasMetadata("tables") {
		return conn.BaseConn.GetTables(schema)
	}
	return conn.objectsDataset(schema, true, false)
}

// GetViews returns the views of a schema
func (conn *ArrowDBConn) GetViews(schema string) (iop.Dataset, error) {
	if conn.hasMetadata("views") {
		return conn.BaseConn.GetViews(schema)
	}
	return conn.objectsDataset(schema, false, true)
}

// GetTablesAndViews returns the tables and views of a schema
func (conn *ArrowDBConn) GetTablesAndViews(schema string) (iop.Dataset, error) {
	if conn.hasMetadata("tables") {
		return conn.BaseConn.GetTablesAndViews(schema)
	}
	return conn.objectsDataset(schema, true, true)
}

// CurrentDatabase returns the current database
func (conn *ArrowDBConn) CurrentDatabase() (string, error) {
	if conn.hasMetadata("current_database") {
		return conn.BaseConn.CurrentDatabase()
	}
	return conn.GetProp("database"), nil
}

// TableExists returns true if the table exists
func (conn *ArrowDBConn) TableExists(table Table) (bool, error) {
	if conn.hasMetadata("columns") {
		return conn.BaseConn.TableExists(table)
	}
	objects, _, err := conn.getObjects(adbc.ObjectDepthTables, table.Database, table.Schema, table.Name)
	if err != nil {
		return false, g.Error(err, "could not check table existence: "+table.FullName())
	}
	return len(objects) > 0, nil
}

// DropTable drops the tables. A driver without a template gets the ANSI
// drop table, which fails for a missing table, so it drops only the tables
// that exist.
func (conn *ArrowDBConn) DropTable(tableNames ...string) error {
	if conn.hasMetadata("columns") {
		return conn.BaseConn.DropTable(tableNames...)
	}
	for _, tableName := range tableNames {
		table, err := ParseTableName(tableName, conn.GetType())
		if err != nil {
			return g.Error(err, "could not parse table name: "+tableName)
		}
		if exists, err := conn.TableExists(table); err != nil {
			return err
		} else if !exists {
			g.Debug("table %s does not exist", tableName)
			continue
		}
		if err = conn.BaseConn.DropTable(tableName); err != nil {
			return err
		}
	}
	return nil
}

// GetTableColumns returns the columns of a table. Without a template, the
// types come from ADBC GetObjects, else from ADBC GetTableSchema.
func (conn *ArrowDBConn) GetTableColumns(table *Table, fields ...string) (columns iop.Columns, err error) {
	if table.IsQuery() {
		return conn.GetSQLColumns(*table)
	} else if conn.hasMetadata("columns") {
		return conn.BaseConn.GetTableColumns(table, fields...)
	}

	objects, _, err := conn.getObjects(adbc.ObjectDepthColumns, table.Database, table.Schema, table.Name)
	if err == nil && len(objects) == 0 {
		return columns, g.Error("did not find any columns for %s. Perhaps it does not exists, or user does not have read permission.", table.FullName())
	}

	if err == nil && len(objects[0].Columns) > 0 && lo.EveryBy(objects[0].Columns, func(c adbcColumn) bool { return c.TypeName != "" }) {
		cols := slices.Clone(objects[0].Columns)
		slices.SortStableFunc(cols, func(a, b adbcColumn) int { return a.Position - b.Position })
		colTypes := make([]ColumnType, len(cols))
		for i, c := range cols {
			// some drivers give the size only in the type name, e.g. numeric(18,2)
			size, digits := c.ColumnSize, c.DecimalDigits
			if m := adbcTypeSizeRegex.FindStringSubmatch(c.TypeName); size == 0 && m != nil {
				size, digits = cast.ToInt(m[1]), cast.ToInt(m[2])
			}
			colTypes[i] = ColumnType{Name: c.Name, DatabaseTypeName: c.TypeName, Sourced: true}
			switch gt := NativeTypeToGeneral(c.Name, c.TypeName, conn); {
			case gt.IsString():
				colTypes[i].Length = size
			case gt == iop.DecimalType:
				colTypes[i].Precision, colTypes[i].Scale = size, digits
			}
		}
		columns = SQLColumns(colTypes, conn)
	} else {
		// the driver lists no column types, so read the Arrow schema
		catalog, schema := table.Database, table.Schema
		if err == nil {
			catalog, schema = objects[0].Catalog, objects[0].Schema
		}
		filter := func(s string) *string { return lo.Ternary(s == "", nil, &s) }
		arrowSchema, err := conn.Conn.GetTableSchema(conn.Context().Ctx, filter(catalog), filter(schema), table.Name)
		if err != nil {
			return columns, g.Error(err, "could not get list of columns for %s", table.FullName())
		}
		columns = iop.ArrowSchemaToColumns(arrowSchema)
	}

	if len(fields) > 0 {
		selected := iop.Columns{}
		for _, field := range fields {
			col := columns.GetColumn(field)
			if col == nil {
				return nil, g.Error("provided field '%s' not found in table %s", strings.ToLower(field), table.FullName())
			}
			selected = append(selected, *col)
		}
		columns = selected
	}

	for i := range columns {
		columns[i].Position = i + 1
		columns[i].Database = table.Database
		columns[i].Schema = table.Schema
		columns[i].Table = table.Name
	}
	table.Columns = columns

	if len(columns) == 0 {
		err = g.Error("unable to obtain columns for " + table.FullName())
	}
	return
}

// GetSchemata returns the schemata. Without a template, the column level
// comes from ADBC GetObjects.
func (conn *ArrowDBConn) GetSchemata(level SchemataLevel, schemaName string, tableNames ...string) (Schemata, error) {
	if level != SchemataLevelColumn || conn.hasMetadata("schemata") {
		return conn.BaseConn.GetSchemata(level, schemaName, tableNames...)
	}

	currDatabase, _ := conn.CurrentDatabase()
	if currDatabase == "" {
		currDatabase = conn.GetType().String()
	}
	schemata := Schemata{Databases: map[string]Database{}, conn: conn}

	objects, _, err := conn.getObjects(adbc.ObjectDepthColumns, "", schemaName, "")
	if err != nil {
		return schemata, g.Error(err, "Could not get schemata at %s level", level)
	}

	tableNames = lo.Filter(tableNames, func(s string, _ int) bool { return strings.TrimSpace(s) != "" })
	schemas := map[string]Schema{}
	for _, o := range objects {
		if len(tableNames) > 0 && !lo.ContainsBy(tableNames, func(n string) bool { return strings.EqualFold(n, o.Name) }) {
			continue
		}
		key := strings.ToLower(o.Schema)
		schema, ok := schemas[key]
		if !ok {
			schema = Schema{Name: o.Schema, Database: currDatabase, Tables: map[string]Table{}}
		}
		table := Table{Name: o.Name, Schema: o.Schema, Database: currDatabase, IsView: o.IsView(), Dialect: conn.GetType()}
		for i, c := range o.Columns {
			table.Columns = append(table.Columns, iop.Column{
				Name:     c.Name,
				Type:     NativeTypeToGeneral(c.Name, c.TypeName, conn),
				Table:    o.Name,
				Schema:   o.Schema,
				Database: currDatabase,
				Position: lo.Ternary(c.Position > 0, c.Position, i+1),
				DbType:   c.TypeName,
			})
		}
		schema.Tables[strings.ToLower(o.Name)] = table
		schemas[key] = schema
	}

	schemata.Databases[strings.ToLower(currDatabase)] = Database{Name: currDatabase, Schemas: schemas}
	return schemata, nil
}

// ExecuteSchema returns the result schema of a query without running it, when
// the driver implements StatementExecuteSchema.
func (conn *ArrowDBConn) ExecuteSchema(sql string) (schema *arrow.Schema, err error) {
	if conn.Conn == nil {
		return nil, g.Error("ADBC connection is not open")
	}

	stmt, err := conn.Conn.NewStatement()
	if err != nil {
		return nil, g.Error(err, "could not create ADBC statement")
	}
	defer stmt.Close()

	execSchema, ok := stmt.(adbc.StatementExecuteSchema)
	if !ok {
		return nil, g.Error("driver does not support ExecuteSchema")
	}

	if err := stmt.SetSqlQuery(sql); err != nil {
		return nil, g.Error(err, "could not set SQL query")
	}

	schema, err = execSchema.ExecuteSchema(conn.Context().Ctx)
	if err != nil {
		return nil, g.Error(err, "could not get query schema")
	}
	return schema, nil
}

// BulkExportStream streams the rows in bulk
func (conn *ArrowDBConn) BulkExportStream(table Table) (ds *iop.Datastream, err error) {
	// the lane's read: records, not rows
	return conn.StreamRowsContext(conn.Context().Ctx, table.Select(), g.M("arrow_records", true))
}

// BulkExportFlow exports data as a dataflow
func (conn *ArrowDBConn) BulkExportFlow(table Table) (df *iop.Dataflow, err error) {
	// Build the query
	sql := table.Select()
	if table.SQL != "" {
		sql = table.SQL
	}

	// the catalog columns keep text, varchar lengths and decimal precision
	ds, err := conn.StreamRowsContext(conn.Context().Ctx, sql, g.M("arrow_records", true, "columns", table.Columns))
	if err != nil {
		return nil, g.Error(err, "could not stream rows")
	}

	df, err = iop.MakeDataFlow(ds)
	if err != nil {
		return nil, g.Error(err, "could not create dataflow")
	}

	return df, nil
}

// BulkImportFlow imports data from a dataflow using ADBC bulk ingestion
func (conn *ArrowDBConn) BulkImportFlow(tableFName string, df *iop.Dataflow) (count uint64, err error) {
	defer df.CleanUp()

	if conn.Conn == nil {
		return 0, g.Error("ADBC connection is not open")
	}

	for ds := range df.StreamCh {
		if err = ds.WaitReady(); err != nil {
			return count, g.Error(err, "error waiting for datastream")
		}

		cnt, err := conn.BulkImportStream(tableFName, ds)
		if err != nil {
			return count, g.Error(err, "error importing stream")
		}
		count += cnt
	}

	if err = df.Err(); err != nil {
		return count, g.Error(err, "error in dataflow")
	}

	return count, nil
}

// BulkImportStream imports data from a datastream using ADBC bulk ingestion
func (conn *ArrowDBConn) BulkImportStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	if conn.Conn == nil {
		return 0, g.Error("ADBC connection is not open")
	}

	// Arrow lane: the records go to the driver as they are.
	if ds != nil && ds.ArrowOnly && ds.RecordStream() != nil {
		return conn.ingestRecordStream(tableFName, ds)
	}

	// Parse table name to get catalog and schema
	table, err := ParseTableName(tableFName, conn.Type)
	if err != nil {
		return count, g.Error(err, "could not parse table name: %s", tableFName)
	}

	// Get ingest mode from property, default to append
	ingestMode := conn.getIngestMode()

	// Target the catalog/schema of the table, not the connection defaults
	opts := conn.ingestOptions(table)

	g.Trace("arrow schema => %s", iop.ColumnsToArrowSchema(ds.Columns))

	// The driver matches the record schema against the target table, so the
	// record is built in the table's own column types when the names agree.
	tgtCols, err := conn.GetSQLColumns(table)
	if err != nil {
		g.Debug("arrow lane: could not get columns of %s: %s", tableFName, err.Error())
		tgtCols = nil
	} else if !sameColumnNames(tgtCols, ds.Columns) {
		tgtCols = nil
	}

	var total atomic.Uint64
	err = conn.withIngestConns(conn.Context().Ctx, conn.insertConcurrency(), func(ctx context.Context, _ int, c adbc.Connection) error {
		for batch := range ds.BatchChan {
			if err := ctx.Err(); err != nil {
				return err // another worker failed, or the run stops
			}

			// Convert batch to Arrow record reader
			reader, batchRows, err := conn.batchToRecordReader(batch, tgtCols)
			if err != nil {
				return g.Error(err, "error converting batch to Arrow")
			}

			reader = conn.ingestReader(reader)
			ingested, err := adbc.IngestStream(ctx, c, reader, table.Name, ingestMode, opts)
			reader.Release()

			if err != nil {
				return g.Error(err, "error ingesting batch via ADBC")
			}

			if ingested > 0 {
				total.Add(uint64(ingested))
			} else {
				// some drivers do not report a row count for a bulk ingest
				total.Add(uint64(batchRows))
			}
		}
		return nil
	})

	return total.Load(), err
}

// duckDbVectorSize is the maximum rows of a DuckDB data chunk. The DuckDB 2.0
// ADBC ingest fails with "Vector::SetSize out of range" on a larger record.
const duckDbVectorSize = 2048

// ingestReader cuts the records for drivers that limit the rows of a record.
func (conn *ArrowDBConn) ingestReader(reader array.RecordReader) array.RecordReader {
	driver := strings.ToLower(filepath.Base(conn.GetProp("driver")))
	if conn.driverType != dbio.TypeDbDuckDb && !strings.Contains(driver, "duckdb") {
		return reader
	}
	r := &slicedRecordReader{RecordReader: reader, size: duckDbVectorSize}
	r.refs.Store(1)
	return r
}

// slicedRecordReader gives the records of a reader in slices of at most size rows.
type slicedRecordReader struct {
	array.RecordReader
	size   int64
	refs   atomic.Int64
	source arrow.RecordBatch
	offset int64
	cur    arrow.RecordBatch
}

func (r *slicedRecordReader) Retain() { r.refs.Add(1) }

func (r *slicedRecordReader) Release() {
	if r.refs.Add(-1) != 0 {
		return
	}
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	r.RecordReader.Release()
}

func (r *slicedRecordReader) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	for r.source == nil || r.offset >= r.source.NumRows() {
		if !r.RecordReader.Next() {
			r.source = nil
			return false
		}
		r.source, r.offset = r.RecordReader.RecordBatch(), 0
	}
	end := min(r.offset+r.size, r.source.NumRows())
	r.cur = r.source.NewSlice(r.offset, end)
	r.offset = end
	return true
}

func (r *slicedRecordReader) RecordBatch() arrow.RecordBatch { return r.cur }

func (r *slicedRecordReader) Record() arrow.RecordBatch { return r.cur }

// insertConcurrency returns the number of concurrent ingests (target option
// insert_concurrency). A driver whose staging table lives in one session
// ingests with one connection.
func (conn *ArrowDBConn) insertConcurrency() int {
	n := cast.ToInt(conn.GetProp("insert_concurrency"))
	if n <= 1 {
		return 1
	}
	switch conn.driverType {
	case dbio.TypeDbDuckDb, dbio.TypeDbSQLite:
		g.Warn("insert_concurrency has no effect on %s, using 1", conn.driverType)
		return 1
	}
	return n
}

// withIngestConns runs fn on n goroutines, each with its own connection. The
// first goroutine uses the main connection. The first error cancels the
// context of the others, and withIngestConns returns it.
func (conn *ArrowDBConn) withIngestConns(parent context.Context, n int, fn func(ctx context.Context, i int, c adbc.Connection) error) error {
	if n <= 1 {
		return fn(parent, 0, conn.Conn)
	}

	conns := []adbc.Connection{conn.Conn}
	defer func() {
		for _, c := range conns[1:] {
			c.Close()
		}
	}()
	for len(conns) < n {
		c, err := conn.db.Open(parent)
		if err != nil {
			return g.Error(err, "could not open ADBC connection for concurrent ingest")
		}
		conns = append(conns, c)
	}
	g.Debug("ingesting with %d concurrent ADBC connections", n)

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if errs[i] = fn(ctx, i, c); errs[i] != nil {
				cancel()
			}
		}()
	}
	wg.Wait()

	// the first real error wins over the cancel errors it caused
	var first error
	for _, err := range errs {
		if err == nil {
			continue
		}
		if !errors.Is(err, context.Canceled) {
			return err
		}
		if first == nil {
			first = err
		}
	}
	return first
}

// ingestOptions targets the catalog and schema of the table, not the
// connection defaults.
func (conn *ArrowDBConn) ingestOptions(table Table) adbc.IngestStreamOptions {
	switch conn.driverType {
	case dbio.TypeDbMySQL:
		// a MySQL schema is the database, which the driver names catalog.
		// The driver joins catalog and schema, so the schema stays empty.
		return adbc.IngestStreamOptions{Catalog: table.Schema}
	case dbio.TypeDbClickhouse:
		// ClickHouse has no catalog level, the driver rejects the option
		return adbc.IngestStreamOptions{DBSchema: table.Schema}
	case dbio.TypeDbDuckDb:
		// the staging table is a temp table, in the "temp" catalog. Driver
		// v1.5+ does not find it with a catalog or schema option.
		if strings.HasSuffix(table.Name, "_sling_duckdb_tmp") {
			return adbc.IngestStreamOptions{Temporary: true}
		}
	case dbio.TypeDbArrowDBC:
		// a driver with no schemas (SQLite) rejects the schema option
		if table.Schema != "" {
			if _, schemas, err := conn.readObjects(adbc.ObjectDepthDBSchemas, "", table.Schema, "", false); err == nil && len(schemas) == 0 {
				table.Schema = ""
			}
		}
	}

	opts := adbc.IngestStreamOptions{
		Catalog:  table.Database,
		DBSchema: table.Schema,
	}
	// For 2-part targets (schema.table), ParseTableName leaves table.Database empty
	if opts.Catalog == "" {
		opts.Catalog = conn.GetProp("database")
	}
	return opts
}

// ingestRecordStream ingests an Arrow datastream with one IngestStream call.
// The records flow through: no batch is materialized into one in-memory
// record and no builder is refilled.
func (conn *ArrowDBConn) ingestRecordStream(tableFName string, ds *iop.Datastream) (count uint64, err error) {
	table, err := ParseTableName(tableFName, conn.Type)
	if err != nil {
		return 0, g.Error(err, "could not parse table name: %s", tableFName)
	}

	rs, err := ds.RecordStream().Normalize(conn.normalizeSchema(ds.Columns))
	if err != nil {
		return 0, g.Error(err, "could not normalize records for %s", tableFName)
	}

	// Align the record field names with the temp table when the target agrees
	// on the column set. The driver matches the record schema against the
	// target table, so its names and order win.
	cols := ds.Columns
	if tgtCols, err := conn.GetSQLColumns(table); err == nil && len(tgtCols) > 0 && sameColumnNames(tgtCols, ds.Columns) {
		rs, err = rs.Project(tgtCols)
		if err != nil {
			return 0, g.Error(err, "could not project records for %s", tableFName)
		}
		cols = tgtCols
	} else if err != nil {
		g.Debug("arrow lane: could not get columns of %s: %s", tableFName, err.Error())
	}

	rs, err = rs.Relabel(conn.ingestSchema(rs.Schema, cols))
	if err != nil {
		return 0, g.Error(err, "could not label records for %s", tableFName)
	}

	g.Trace("arrow lane schema => %s", rs.Schema)

	n := conn.insertConcurrency()
	readers := rs.Readers(n)
	var ingested atomic.Int64
	err = conn.withIngestConns(ds.Context.Ctx, n, func(ctx context.Context, i int, c adbc.Connection) error {
		reader := conn.ingestReader(readers[i])
		defer reader.Release()

		cnt, err := adbc.IngestStream(ctx, c, reader, table.Name, conn.getIngestMode(), conn.ingestOptions(table))
		if err != nil {
			if n > 1 {
				rs.Fail(err) // stop the readers of the other connections
			}
			return g.Error(err, "error ingesting records via ADBC")
		}
		ingested.Add(cnt)
		return nil
	})
	if err != nil {
		return 0, err
	}

	if ingested.Load() != int64(ds.Count) {
		g.Debug("arrow lane: driver ingested %d rows, stream counted %d", ingested.Load(), ds.Count)
	}

	// Return the stream count so the post-load check and the progress bar use
	// the same number.
	return ds.Count, nil
}

// sameColumnNames reports whether two column sets hold the same names, in any
// order and any case.
func sameColumnNames(a, b iop.Columns) bool {
	if len(a) != len(b) {
		return false
	}
	bMap := b.FieldMap(true)
	for _, col := range a {
		if _, ok := bMap[strings.ToLower(col.Name)]; !ok {
			return false
		}
	}
	return true
}

// getIngestMode returns the ADBC ingest mode based on the ingest_mode property
// Valid values: create, append, replace, create_append
// Default: append
func (conn *ArrowDBConn) getIngestMode() string {
	mode := strings.ToLower(conn.GetProp("ingest_mode"))
	switch mode {
	case "create":
		return adbc.OptionValueIngestModeCreate
	case "replace":
		return adbc.OptionValueIngestModeReplace
	case "create_append":
		return adbc.OptionValueIngestModeCreateAppend
	case "append", "":
		return adbc.OptionValueIngestModeAppend
	default:
		g.Warn("Unknown ingest_mode '%s', using 'append'", mode)
		return adbc.OptionValueIngestModeAppend
	}
}

// batchToRecordReader converts an iop.Batch to an Arrow RecordReader
// It consumes all rows from the batch channel
func (conn *ArrowDBConn) batchToRecordReader(batch *iop.Batch, tgtCols iop.Columns) (reader array.RecordReader, rows int, err error) {
	// Create Arrow schema from columns
	cols := batch.Columns
	schema := iop.ColumnsToArrowSchema(cols)

	// The target table's types win when the column names agree: the driver
	// checks the record schema against the table before it ingests.
	srcIdx := make([]int, len(cols))
	for i := range srcIdx {
		srcIdx[i] = i
	}
	onTarget := false
	if len(tgtCols) > 0 {
		tgtIdx := map[string]int{}
		for i, col := range cols {
			tgtIdx[strings.ToLower(col.Name)] = i
		}
		srcIdx = make([]int, len(tgtCols))
		ok := true
		for i, col := range tgtCols {
			j, found := tgtIdx[strings.ToLower(col.Name)]
			if !found {
				ok = false
				break
			}
			srcIdx[i] = j
		}
		if ok {
			cols = tgtCols
			schema = iop.ColumnsToArrowSchema(cols)
			onTarget = true
		}
	}
	schema = conn.ingestSchema(schema, cols)

	// A target decimal with no precision (Postgres numeric) takes any value,
	// so the values of the batch give its type. Else the default decimal(24,6)
	// cuts the fraction digits.
	fits := map[int]*iop.DecimalFit{}
	held := map[int][]any{}
	if onTarget {
		for i, col := range cols {
			if col.IsDecimal() && col.DbPrecision == 0 {
				fits[i] = &iop.DecimalFit{}
			}
		}
	}

	mem := memory.NewGoAllocator()
	builders := make([]array.Builder, len(cols))
	defer func() {
		for _, b := range builders {
			if b != nil {
				b.Release()
			}
		}
	}()
	for i, field := range schema.Fields() {
		if fits[i] == nil {
			builders[i] = array.NewBuilder(mem, field.Type)
		}
	}

	rowCount := 0
	for row := range batch.Rows() {
		for colIdx, col := range cols {
			srcCol := srcIdx[colIdx]
			var val interface{}
			if srcCol < len(row) {
				val = row[srcCol]
			}
			if fit := fits[colIdx]; fit != nil {
				fit.Add(val)
				held[colIdx] = append(held[colIdx], val)
				continue
			}
			iop.AppendToBuilder(builders[colIdx], &col, val)
		}
		rowCount++
	}

	fields := slices.Clone(schema.Fields())
	for i, fit := range fits {
		fields[i].Type, err = fit.ArrowType()
		if err != nil {
			return nil, 0, g.Error(err, "column %s does not fit a decimal type. Set a string type for the column, for example with `columns: {%s: string}`", cols[i].Name, cols[i].Name)
		}
		builders[i] = array.NewBuilder(mem, fields[i].Type)
		for _, val := range held[i] {
			iop.AppendToBuilder(builders[i], &cols[i], val)
		}
	}
	if len(fits) > 0 {
		meta := schema.Metadata()
		schema = arrow.NewSchema(fields, &meta)
	}

	arrays := make([]arrow.Array, len(builders))
	for i, b := range builders {
		arrays[i] = b.NewArray()
		defer arrays[i].Release()
	}
	record := array.NewRecord(schema, arrays, int64(rowCount))

	if rowCount == 0 {
		// Return empty reader with schema
		record.Release()
		reader, err = array.NewRecordReader(schema, []arrow.Record{})
		return reader, 0, err
	}

	// Create a RecordReader from the single record
	reader, err = array.NewRecordReader(schema, []arrow.Record{record})
	if err != nil {
		record.Release()
		return nil, 0, g.Error(err, "error creating record reader")
	}

	// Note: record will be released when reader is released
	return reader, rowCount, nil
}

// NewAdbcConn creates a new ADBC conn from a parent conn
// constructs the connection string with complete URIs/paths for each database type
func NewAdbcConn(parentConn Connection) (adbcConn Connection, err error) {
	connMap := map[string]string{
		"url":  "adbc://",
		"name": parentConn.GetProp("name") + "-adbc",
	}

	// Get connection info and property accessor
	info := parentConn.Info()
	getProp := func(key string) string {
		return parentConn.GetProp(key)
	}

	// Copy ADBC-specific properties from parent (adbc.*, driver_name, driver)
	copyAdbcProperties(parentConn, connMap)

	switch parentConn.GetType() {
	case dbio.TypeDbPostgres:
		connMap["driver_name"] = "postgresql"
		connMap["uri"] = buildPostgresAdbcURI(info, getProp)

	case dbio.TypeDbSQLServer:
		connMap["driver_name"] = "mssql"
		connMap["uri"] = buildSQLServerAdbcURI(info, getProp)

	case dbio.TypeDbSnowflake:
		connMap["driver_name"] = "snowflake"
		// the driver has no "adbc.snowflake.sql.uri" option; the generic "uri"
		// is parsed with gosnowflake.ParseDSN
		connMap["uri"] = buildSnowflakeAdbcURI(info, getProp)

	case dbio.TypeDbSQLite:
		connMap["driver_name"] = "sqlite"
		connMap["uri"] = buildSQLiteAdbcURI(info, getProp)

	case dbio.TypeDbDuckDb:
		connMap["driver_name"] = "duckdb"
		connMap["path"] = buildDuckDbAdbcPath(info, getProp)

	case dbio.TypeDbDuckLake:
		// the catalog comes from the session SQL (ATTACH), not a database file
		connMap["driver_name"] = "duckdb"
		connMap["path"] = ":memory:"

	case dbio.TypeDbMotherDuck:
		return nil, g.Error("use_adbc is not supported for MotherDuck; remove use_adbc to use the DuckDB CLI")

	case dbio.TypeDbBigQuery:
		connMap["driver_name"] = "bigquery"
		buildBigQueryAdbcConfig(getProp, connMap)

	case dbio.TypeDbMySQL:
		connMap["driver_name"] = "mysql"
		connMap["uri"] = buildMySQLAdbcURI(info, getProp)

	case dbio.TypeDbClickhouse:
		connMap["driver_name"] = "clickhouse"
		// the driver speaks the HTTP interface, credentials go as options
		uri, user, password := buildClickhouseAdbcURI(info, getProp)
		connMap["uri"] = uri
		if user != "" {
			connMap["username"] = user
		}
		if password != "" {
			connMap["password"] = password
		}

	case dbio.TypeDbTrino:
		connMap["driver_name"] = "trino"
		connMap["uri"] = parentConn.GetProp("http_url")
		// Flight SQL auth via separate options
		if info.User != "" {
			connMap["username"] = info.User
		}
		if info.Password != "" {
			connMap["password"] = info.Password
		}
	}

	if uri := parentConn.GetProp("adbc_uri"); uri != "" {
		switch parentConn.GetType() {
		case dbio.TypeDbDuckDb, dbio.TypeDbDuckLake:
			connMap["path"] = uri
		case dbio.TypeDbBigQuery:
			// no uri option exists, and unknown keys are rejected
			g.Warn("adbc_uri is not supported for BigQuery, ignoring")
		default:
			connMap["uri"] = uri
		}
	}

	// DuckDB: the driver is libduckdb of the CLI version, not a dbc install
	var libDuckDB, libDuckDBVersion string
	duckParent, isDuck := parentConn.Self().(interface{ DuckDb() *iop.DuckDb })
	if isDuck && connMap["driver"] == "" && g.In(parentConn.GetType(), dbio.TypeDbDuckDb, dbio.TypeDbDuckLake) {
		duck := duckParent.DuckDb()
		libDuckDBVersion = duck.ResolveVersion(duck.GetProp("duckdb_version"))
		if libDuckDB, err = duck.EnsureLibDuckDB(libDuckDBVersion); err != nil {
			return nil, g.Error(err, "could not get libduckdb %s for use_adbc (set DUCKDB_LIB_PATH or the driver property)", libDuckDBVersion)
		}
		connMap["driver"] = libDuckDB
		g.Debug("using libduckdb %s for ADBC: %s", libDuckDBVersion, libDuckDB)

		if sv := duck.GetProp("storage_version"); sv != "" {
			if v, _ := g.VersionNumber(libDuckDBVersion); v >= 20000 {
				connMap["storage_compatibility_version"] = sv
			} else {
				g.Warn("duckdb storage_version (%s) needs DuckDB 2.0 or later, ignoring it", sv)
			}
		}

		// held until the library is loaded (Init), so two versions cannot race
		loadedLibDuckDB.mu.Lock()
		defer loadedLibDuckDB.mu.Unlock()
		if loadedLibDuckDB.path != "" && loadedLibDuckDB.path != libDuckDB {
			return nil, g.Error("libduckdb %s is already loaded in this process; set the same duckdb_version on each use_adbc connection", loadedLibDuckDB.version)
		}
	}

	props := g.MapToKVArr(connMap)
	c, err := NewConnContext(parentConn.Context().Ctx, "adbc://", props...)
	if err != nil {
		return nil, g.Error(err, "could not init ADBC Connection")
	}

	if err = c.Init(); err != nil {
		return c, err
	}
	if libDuckDB != "" {
		loadedLibDuckDB.version, loadedLibDuckDB.path = libDuckDBVersion, libDuckDB
	}
	return c, nil
}

// loadedLibDuckDB is the libduckdb that this process loaded for ADBC. Two
// builds in one process share symbol names, so a second version is refused.
var loadedLibDuckDB struct {
	mu      sync.Mutex
	version string
	path    string
}

// copyAdbcProperties copies ADBC-specific and driver properties from parent to connMap
func copyAdbcProperties(parentConn Connection, connMap map[string]string) {
	for key, val := range parentConn.Props() {
		// Pass through adbc.* properties (driver-specific options)
		if strings.HasPrefix(key, "adbc.") {
			connMap[key] = val
		}
	}
	// Pass driver_name for driver resolution in Init()
	if dn := parentConn.GetProp("driver_name"); dn != "" {
		connMap["driver_name"] = dn
	}
	// Pass driver path if explicitly set
	if driver := parentConn.GetProp("driver"); driver != "" {
		connMap["driver"] = driver
	}
}

// buildPostgresAdbcURI builds a PostgreSQL ADBC connection URI
// Format: postgresql://[user[:password]@][host][:port][/dbname][?params]
func buildPostgresAdbcURI(info ConnInfo, getProp func(string) string) string {
	var uri strings.Builder
	uri.WriteString("postgresql://")

	// User and password
	if info.User != "" {
		uri.WriteString(url.QueryEscape(info.User))
		if info.Password != "" {
			uri.WriteString(":")
			uri.WriteString(url.QueryEscape(info.Password))
		}
		uri.WriteString("@")
	}

	// Host and port
	if info.Host != "" {
		uri.WriteString(info.Host)
		if info.Port > 0 {
			uri.WriteString(fmt.Sprintf(":%d", info.Port))
		}
	}

	// Database
	if info.Database != "" {
		uri.WriteString("/")
		uri.WriteString(info.Database)
	}

	// Query parameters
	params := url.Values{}
	if val := getProp("sslmode"); val != "" {
		params.Set("sslmode", val)
	}
	if val := getProp("connect_timeout"); val != "" {
		params.Set("connect_timeout", val)
	}
	if val := getProp("application_name"); val != "" {
		params.Set("application_name", val)
	}

	if len(params) > 0 {
		uri.WriteString("?")
		uri.WriteString(params.Encode())
	}

	result := uri.String()
	return result
}

// buildSnowflakeAdbcURI builds a Snowflake ADBC connection URI
// Format: user[:password]@account/database/schema[?params]
func buildSnowflakeAdbcURI(info ConnInfo, getProp func(string) string) string {
	var uri strings.Builder

	// User and secret. A programmatic access token is carried in the password
	// position, which is where gosnowflake expects it.
	authenticator := getProp("authenticator")
	secret := info.Password
	if strings.EqualFold(authenticator, "programmatic_access_token") {
		if token := getProp("token"); token != "" {
			secret = token
		}
	}

	if info.User != "" {
		uri.WriteString(url.QueryEscape(info.User))
		if secret != "" {
			uri.WriteString(":")
			uri.WriteString(url.QueryEscape(secret))
		}
		uri.WriteString("@")
	}

	// Account - prefer explicit "account" property, then extract from host
	account := getProp("account")
	if account == "" {
		// Handle full host: "account.region.snowflakecomputing.com" → "account.region"
		account = strings.TrimSuffix(info.Host, ".snowflakecomputing.com")
	}
	uri.WriteString(account)

	// Database and schema
	if info.Database != "" {
		uri.WriteString("/")
		uri.WriteString(info.Database)
		if info.Schema != "" {
			uri.WriteString("/")
			uri.WriteString(info.Schema)
		}
	}

	// Query parameters
	params := url.Values{}
	if info.Warehouse != "" {
		params.Set("warehouse", info.Warehouse)
	}
	if info.Role != "" {
		params.Set("role", info.Role)
	}
	if authenticator != "" {
		params.Set("authenticator", authenticator)
	}
	// key-pair auth: gosnowflake reads the DER key from the DSN
	if epk := getProp("encoded_private_key"); epk != "" {
		params.Set("authenticator", "SNOWFLAKE_JWT")
		params.Set("privateKey", epk)
	}

	if len(params) > 0 {
		uri.WriteString("?")
		uri.WriteString(params.Encode())
	}

	result := uri.String()
	return result
}

// buildSQLiteAdbcURI builds a SQLite ADBC connection URI
// Format: file:path/to/file.db or :memory:
func buildSQLiteAdbcURI(info ConnInfo, getProp func(string) string) string {
	// Get database path
	dbPath := info.Database
	if dbPath == "" {
		dbPath = getProp("database")
	}
	if dbPath == "" {
		dbPath = ":memory:"
	}

	// If it's a file path and doesn't start with "file:" or ":memory:", add "file:" prefix
	if dbPath != ":memory:" && !strings.HasPrefix(dbPath, "file:") {
		dbPath = "file:" + dbPath
	}

	return dbPath
}

// buildDuckDbAdbcPath builds a DuckDB ADBC path parameter
// DuckDB uses 'path' parameter instead of 'uri'
// Format: /path/to/file.db or :memory:
func buildDuckDbAdbcPath(info ConnInfo, getProp func(string) string) string {
	// The instance property holds the file path (or the "md:" DSN) as written.
	// ConnInfo.Database strips the slashes, so it cannot carry a path: using it
	// would open a different file than the CLI session does.
	dbPath := getProp("instance")
	if dbPath == "" {
		dbPath = info.URL.Path()
	}
	if dbPath == "" {
		dbPath = getProp("database")
	}
	if dbPath == "" {
		dbPath = ":memory:"
	}

	g.Debug("Built DuckDB ADBC path: %s", dbPath)
	return dbPath
}

// BigQuery ADBC option keys and auth_type values. The driver rejects unknown
// options outright, and auth_type values are fully qualified, not bare words.
const (
	bqOptProjectID       = "adbc.bigquery.sql.project_id"
	bqOptDatasetID       = "adbc.bigquery.sql.dataset_id"
	bqOptLocation        = "adbc.bigquery.sql.location"
	bqOptAuthType        = "adbc.bigquery.sql.auth_type"
	bqOptAuthCredentials = "adbc.bigquery.sql.auth_credentials"

	bqAuthJSONFile   = "adbc.bigquery.sql.auth_type.json_credential_file"
	bqAuthJSONString = "adbc.bigquery.sql.auth_type.json_credential_string"
	bqAuthDefault    = "adbc.bigquery.sql.auth_type.app_default_credentials"
)

// buildBigQueryAdbcConfig populates ADBC BigQuery configuration parameters
// BigQuery uses configuration parameters instead of URI format
func buildBigQueryAdbcConfig(getProp func(string) string, connMap map[string]string) {
	// Required: Project ID
	if projectID := getProp("project"); projectID != "" {
		connMap[bqOptProjectID] = projectID
	} else if projectID := getProp("project_id"); projectID != "" {
		connMap[bqOptProjectID] = projectID
	}

	// Auth type and credentials travel together: auth_type says how to read
	// the single auth_credentials value.
	keyBody, keyFile := getProp("GC_KEY_BODY"), getProp("GC_KEY_FILE")
	authType := getProp("auth_type")
	switch {
	case authType != "":
		// allow a bare value to be passed through in qualified form
		if !strings.HasPrefix(authType, "adbc.bigquery.sql.auth_type.") {
			authType = "adbc.bigquery.sql.auth_type." + authType
		}
		if keyBody != "" {
			connMap[bqOptAuthCredentials] = keyBody
		} else if keyFile != "" {
			connMap[bqOptAuthCredentials] = keyFile
		}
	case keyBody != "":
		authType = bqAuthJSONString
		connMap[bqOptAuthCredentials] = keyBody
	case keyFile != "":
		authType = bqAuthJSONFile
		connMap[bqOptAuthCredentials] = keyFile
	default:
		authType = bqAuthDefault
	}
	connMap[bqOptAuthType] = authType

	// Optional: Dataset/Schema
	if dataset := getProp("dataset"); dataset != "" {
		connMap[bqOptDatasetID] = dataset
	} else if schema := getProp("schema"); schema != "" {
		connMap[bqOptDatasetID] = schema
	}

	// Optional: Location/Region
	if location := getProp("location"); location != "" {
		connMap[bqOptLocation] = location
	}

	g.Debug("Built BigQuery ADBC configuration with auth_type=%s", authType)
}

// buildSQLServerAdbcURI builds a SQL Server ADBC connection URI
// Format: Server=host,port;Database=db;User Id=user;Password=pwd;
func buildSQLServerAdbcURI(info ConnInfo, getProp func(string) string) string {
	var parts []string

	// Server
	if info.Host != "" {
		serverStr := info.Host
		if info.Port > 0 {
			serverStr = fmt.Sprintf("%s,%d", info.Host, info.Port)
		}
		parts = append(parts, fmt.Sprintf("Server=%s", serverStr))
	}

	// Database
	if info.Database != "" {
		parts = append(parts, fmt.Sprintf("Database=%s", info.Database))
	}

	// User and Password
	if info.User != "" {
		parts = append(parts, fmt.Sprintf("User Id=%s", info.User))
	}
	if info.Password != "" {
		// ODBC escaping: wrap in braces if contains special chars, double any }
		pwd := info.Password
		if strings.ContainsAny(pwd, ";{}") {
			pwd = "{" + strings.ReplaceAll(pwd, "}", "}}") + "}"
		}
		parts = append(parts, fmt.Sprintf("Password=%s", pwd))
	}

	// Additional parameters
	if encrypt := getProp("encrypt"); encrypt != "" {
		parts = append(parts, fmt.Sprintf("Encrypt=%s", encrypt))
	}
	if trustCert := getProp("TrustServerCertificate"); trustCert != "" {
		parts = append(parts, fmt.Sprintf("TrustServerCertificate=%s", trustCert))
	}

	result := strings.Join(parts, ";")
	return result
}

// buildMySQLAdbcURI builds a MySQL ADBC connection URI
// Note: MySQL does not have an official ADBC driver
// Format: user:password@tcp(host:port)/database
func buildMySQLAdbcURI(info ConnInfo, getProp func(string) string) string {
	// the mysql:// form decodes the credentials, the Go DSN form does not
	u := url.URL{Scheme: "mysql", Host: info.Host, Path: "/" + info.Database}
	if info.Port > 0 {
		u.Host = fmt.Sprintf("%s:%d", info.Host, info.Port)
	}
	if info.User != "" {
		u.User = url.User(info.User)
		if info.Password != "" {
			u.User = url.UserPassword(info.User, info.Password)
		}
	}
	return u.String()
}

// buildClickhouseAdbcURI builds the HTTP URL of the ClickHouse ADBC driver.
// It returns the credentials apart, since the driver takes them as options.
// Format: http[s]://host:port?database=db
func buildClickhouseAdbcURI(info ConnInfo, getProp func(string) string) (uri, user, password string) {
	user, password = info.User, info.Password

	u := &url.URL{Scheme: "http", Host: info.Host}
	if httpURL := getProp("http_url"); httpURL != "" {
		if parsed, err := url.Parse(httpURL); err == nil {
			u = parsed
			if u.User != nil {
				user = u.User.Username()
				if pass, ok := u.User.Password(); ok {
					password = pass
				}
				u.User = nil
			}
		} else {
			g.Warn("invalid http_url: %s", err.Error())
		}
	} else {
		// the native port does not serve HTTP
		port := getProp("http_port")
		if cast.ToBool(getProp("secure")) {
			u.Scheme = "https"
			if port == "" {
				port = "8443"
			}
		} else if port == "" {
			port = "8123"
		}
		u.Host = info.Host + ":" + port
	}

	database := info.Database
	if db := strings.Trim(u.Path, "/"); db != "" {
		database = db
	}
	u.Path = ""
	if database != "" {
		q := u.Query()
		q.Set("database", database)
		u.RawQuery = q.Encode()
	}

	return u.String(), user, password
}

// ErrArrowLaneDeclined is returned by a lane-only read when stage 2 declines.
// The caller then reads with its own driver, as it does without the lane.
var ErrArrowLaneDeclined = errors.New("arrow lane: declined by the schema check")

// adbcLaneRead is the lane's view of an ADBC reader schema. The postgres
// driver labels the types that have no plain Arrow type: numeric comes as
// utf8, json as utf8 and uuid as binary. The row path infers these types from
// the values. The lane reads the labels, and decodes numeric to the same
// decimal the row path builds.
type adbcLaneRead struct {
	schema   *arrow.Schema // the schema the lane carries
	columns  iop.Columns
	decimals []int // utf8 numeric fields, decoded to decimal128
	mem      memory.Allocator
}

func newAdbcLaneRead(src *arrow.Schema, srcCols iop.Columns) *adbcLaneRead {
	srcColMap := srcCols.FieldMap(true)
	r := &adbcLaneRead{
		columns: iop.ArrowSchemaToColumns(src),
		mem:     memory.NewGoAllocator(),
	}

	fields := slices.Clone(src.Fields())
	for i, field := range fields {
		col := &r.columns[i]
		switch adbcFieldTypeName(field) {
		case "json", "jsonb":
			col.Type = iop.JsonType
			col.DbType = "JSON"
		case "uuid":
			// stage 2 derives arrow.uuid, which the binary field does not
			// reach, so the stream stays on the row path
			col.Type = iop.UUIDType
			col.DbType = "UUID"
		case "numeric":
			if !g.In(arrowStorageType(field.Type).ID(), arrow.STRING, arrow.LARGE_STRING) {
				continue
			}
			col.Type = iop.DecimalType
			col.DbType = "DECIMAL"
			// the driver gives no typmod. Without a catalog precision that a
			// decimal128 holds, stage 2 declines, so no value is cut.
			if j, ok := srcColMap[strings.ToLower(field.Name)]; ok && srcCols[j].IsDecimal() && srcCols[j].DbPrecision <= 38 {
				col.DbPrecision = srcCols[j].DbPrecision
				col.DbScale = srcCols[j].DbScale
			}
			fields[i] = arrow.Field{
				Name:     field.Name,
				Type:     iop.ColumnsToArrowSchema(iop.Columns{*col}).Field(0).Type,
				Nullable: true,
			}
			r.decimals = append(r.decimals, i)
		}
	}

	meta := src.Metadata()
	r.schema = arrow.NewSchema(fields, &meta)
	return r
}

// keepDescribedTypes takes the json and uuid types of the described source
// columns, by name, for the utf8 fields that have no label. The uuid type
// keeps the stream on the row path, as for a labeled uuid.
func (r *adbcLaneRead) keepDescribedTypes(srcCols iop.Columns) {
	srcColMap := srcCols.FieldMap(true)
	for i, field := range r.schema.Fields() {
		j, ok := srcColMap[strings.ToLower(field.Name)]
		if !ok || adbcFieldTypeName(field) != "" || !g.In(field.Type.ID(), arrow.STRING, arrow.LARGE_STRING) {
			continue
		}
		switch srcCols[j].Type {
		case iop.JsonType:
			r.columns[i].Type, r.columns[i].DbType = iop.JsonType, "JSON"
		case iop.UUIDType:
			r.columns[i].Type, r.columns[i].DbType = iop.UUIDType, "UUID"
		case iop.GeometryType:
			r.columns[i].Type, r.columns[i].DbType = iop.GeometryType, "GEOMETRY"
		}
	}
}

// Record returns rec in the lane schema. The caller owns the result, and
// still owns rec.
func (r *adbcLaneRead) Record(rec arrow.RecordBatch) (arrow.RecordBatch, error) {
	if len(r.decimals) == 0 {
		rec.Retain()
		return rec, nil
	}

	cols := slices.Clone(rec.Columns())
	for _, i := range r.decimals {
		arr, err := r.decodeDecimal(cols[i], i)
		if err != nil {
			return nil, err
		}
		defer arr.Release()
		cols[i] = arr
	}
	return array.NewRecordBatch(r.schema, cols, rec.NumRows()), nil
}

// decodeDecimal builds the decimal array the row path builds from the same
// text values (iop.AppendToBuilder).
func (r *adbcLaneRead) decodeDecimal(arr arrow.Array, i int) (arrow.Array, error) {
	col := &r.columns[i]
	if ext, ok := arr.(array.ExtensionArray); ok {
		arr = ext.Storage()
	}
	type stringArray interface {
		arrow.Array
		Value(int) string
	}
	strs, ok := arr.(stringArray)
	if !ok {
		return nil, g.Error("arrow lane: numeric column %q is %s, not utf8", col.Name, arr.DataType())
	}

	b := array.NewDecimal128Builder(r.mem, r.schema.Field(i).Type.(*arrow.Decimal128Type))
	defer b.Release()
	b.Reserve(strs.Len())
	for j := 0; j < strs.Len(); j++ {
		if strs.IsNull(j) {
			b.AppendNull()
			continue
		}
		iop.AppendToBuilder(b, col, strs.Value(j))
	}
	return b.NewArray(), nil
}

// adbcFieldTypeName returns the database type an ADBC driver labels a field
// with, in lower case, or "" when the field has no label.
func adbcFieldTypeName(field arrow.Field) string {
	switch ext := field.Type.(type) {
	case *extensions.OpaqueType:
		return strings.ToLower(ext.TypeName)
	case arrow.ExtensionType:
		return extensionTypeName(ext.ExtensionName(), "")
	}

	if name, ok := field.Metadata.GetValue("ADBC:postgresql:typname"); ok {
		return strings.ToLower(name)
	}
	if name, ok := field.Metadata.GetValue("ARROW:extension:name"); ok {
		extMeta, _ := field.Metadata.GetValue("ARROW:extension:metadata")
		return extensionTypeName(name, extMeta)
	}
	return ""
}

// extensionTypeName maps an extension name (and the opaque metadata) to a
// database type name.
func extensionTypeName(name, extMeta string) string {
	switch name {
	case "arrow.json":
		return "json"
	case "arrow.uuid":
		return "uuid"
	case "arrow.opaque":
		opaque := struct {
			TypeName string `json:"type_name"`
		}{}
		_ = json.Unmarshal([]byte(extMeta), &opaque)
		return strings.ToLower(opaque.TypeName)
	}
	return ""
}

// arrowStorageType returns the storage type of an extension type, or dt.
func arrowStorageType(dt arrow.DataType) arrow.DataType {
	if ext, ok := dt.(arrow.ExtensionType); ok {
		return ext.StorageType()
	}
	return dt
}

// arrowJSONMetadata labels a utf8 field as the arrow.json extension.
var arrowJSONMetadata = arrow.NewMetadata(
	[]string{"ARROW:extension:name", "ARROW:extension:metadata"},
	[]string{"arrow.json", ""},
)

// ingestSchema labels the json fields for the postgres driver. Its COPY
// writer sends a labeled utf8 field in the jsonb binary format, and a plain
// one as raw text, which a jsonb column rejects. A json column takes raw
// text, so it keeps a plain field.
func (conn *ArrowDBConn) ingestSchema(schema *arrow.Schema, cols iop.Columns) *arrow.Schema {
	if conn.driverType != dbio.TypeDbPostgres {
		return schema
	}

	colMap := cols.FieldMap(true)
	fields := slices.Clone(schema.Fields())
	changed := false
	for i, field := range fields {
		j, ok := colMap[strings.ToLower(field.Name)]
		if !ok || field.Type.ID() != arrow.STRING {
			continue
		}
		if col := cols[j]; col.Type != iop.JsonType || strings.EqualFold(col.DbType, "json") {
			continue
		}
		fields[i].Metadata = arrowJSONMetadata
		changed = true
	}
	if !changed {
		return schema
	}

	meta := schema.Metadata()
	return arrow.NewSchema(fields, &meta)
}

// normalizeSchema is the schema the lane casts records to before the ingest.
// DuckDB (libduckdb 1.5.5, the version of the CLI) can crash when it converts a timestamp[s] or [ms]
// array from a Go-allocated buffer, so those units widen to microseconds.
func (conn *ArrowDBConn) normalizeSchema(cols iop.Columns) *arrow.Schema {
	schema := iop.ColumnsToArrowSchema(cols)
	if conn.driverType != dbio.TypeDbDuckDb {
		return schema
	}

	fields := slices.Clone(schema.Fields())
	changed := false
	for i, field := range fields {
		ts, ok := field.Type.(*arrow.TimestampType)
		if !ok || (ts.Unit != arrow.Second && ts.Unit != arrow.Millisecond) {
			continue
		}
		fields[i].Type = &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: ts.TimeZone}
		changed = true
	}
	if !changed {
		return schema
	}

	meta := schema.Metadata()
	return arrow.NewSchema(fields, &meta)
}

// arrowLaneReader returns the ADBC sub-connection the lane reads through,
// when the gate marked this connection as a candidate.
func (conn *BaseConn) arrowLaneReader() (*ArrowDBConn, bool) {
	if !conn.UseADBC() || conn.GetProp("arrow_lane") != "candidate" {
		return nil, false
	}
	adbcConn, ok := conn.adbc.(*ArrowDBConn)
	return adbcConn, ok
}

// laneExportStream is the lane's read for a connection that reads with its
// own driver otherwise. It returns ErrArrowLaneDeclined when stage 2
// declines, so the caller keeps its own reader for the row path. srcCols are
// the catalog columns of the source, or nil.
func (conn *ArrowDBConn) laneExportStream(sql string, srcCols iop.Columns) (*iop.Datastream, error) {
	return conn.StreamRowsContext(conn.Context().Ctx, sql, g.M("arrow_records", true, "lane_only", true, "columns", srcCols))
}

// laneExportFlow is laneExportStream as a dataflow.
func (conn *ArrowDBConn) laneExportFlow(sql string) (*iop.Dataflow, error) {
	ds, err := conn.laneExportStream(sql, nil)
	if err != nil {
		return nil, err
	}
	return iop.MakeDataFlow(ds)
}
