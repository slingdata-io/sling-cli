package sling

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/slingdata-io/sling-cli/core/env"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPythonRequirementParse(t *testing.T) {
	accept := []struct {
		in        string
		name      string
		extras    []string
		specifier string
		marker    string
		canonical string
	}{
		{in: "pandas", name: "pandas", canonical: "pandas"},
		{in: "Pandas_Core", name: "Pandas_Core", canonical: "Pandas_Core"},
		{in: "requests[socks,security]>=2.31,<3", name: "requests", extras: []string{"socks", "security"}, specifier: ">=2.31,<3", canonical: "requests[socks,security]>=2.31,<3"},
		{in: "numpy==1.26.*", name: "numpy", specifier: "==1.26.*", canonical: "numpy==1.26.*"},
		{in: "foo~=1.4.2", name: "foo", specifier: "~=1.4.2", canonical: "foo~=1.4.2"},
		{in: "bar===weird-1", name: "bar", specifier: "===weird-1", canonical: "bar===weird-1"},
		{in: `pywin32; sys_platform == "win32"`, name: "pywin32", marker: `sys_platform == "win32"`, canonical: `pywin32; sys_platform == "win32"`},
		{in: "x (>=1.0)", name: "x", specifier: ">=1.0", canonical: "x>=1.0"},
		{in: "x >= 1.0, != 1.2", name: "x", specifier: ">=1.0,!=1.2", canonical: "x>=1.0,!=1.2"},
		{
			in:   `y>=1; python_version >= '3.10' and (os_name != 'nt' or extra == 'z')`,
			name: "y", specifier: ">=1", marker: `python_version >= '3.10' and (os_name != 'nt' or extra == 'z')`,
			canonical: `y>=1; python_version >= '3.10' and (os_name != 'nt' or extra == 'z')`,
		},
		{in: `z; python_version not in "3.8 3.9"`, name: "z", marker: `python_version not in "3.8 3.9"`, canonical: `z; python_version not in "3.8 3.9"`},
		{in: "v==1!2.0.post1.dev2+local.1", name: "v", specifier: "==1!2.0.post1.dev2+local.1", canonical: "v==1!2.0.post1.dev2+local.1"},
	}
	for _, tc := range accept {
		t.Run("accept "+tc.in, func(t *testing.T) {
			req, err := ParsePythonRequirement(tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.name, req.Name)
			assert.Equal(t, tc.extras, req.Extras)
			assert.Equal(t, tc.specifier, req.Specifier)
			assert.Equal(t, tc.marker, req.Marker)
			assert.Equal(t, tc.canonical, req.String())
		})
	}

	reject := []struct{ in, reason string }{
		{"-e .", "option lines are not allowed"},
		{"--index-url x", "option lines are not allowed"},
		{"git+https://g/x", "VCS references are not allowed"},
		{"https://x/y.whl", "URLs are not allowed"},
		{"foo @ file:///x", "direct references are not allowed"},
		{"foo @ https://x", "direct references are not allowed"},
		{"./pkg", "paths and archives are not allowed"},
		{"/abs", "paths and archives are not allowed"},
		{"~/x", "paths and archives are not allowed"},
		{"x.tar.gz", "paths and archives are not allowed"},
		{"C:x", "paths and archives are not allowed"},
		{"a`b", "character '`' is not allowed"},
		{"a$(b)", "character '$' is not allowed"},
		{"a|b", "character '|' is not allowed"},
		{"a&b", "character '&' is not allowed"},
		{"a\nb", `character '\n' is not allowed`},
		{"a\tb", `character '\t' is not allowed`},
		{"a; b == 'c'; d", "character ';' is not allowed"},
		{"foo>=1.*", `invalid version specifier ">=1.*"`},
		{"foo~=1", `invalid version specifier "~=1"`},
		{"foo==1.0+x.*", `invalid version specifier "==1.0+x.*"`},
		{"foo>=abc", `invalid version specifier ">=abc"`},
		{"foo>=1,", `invalid version specifier ""`},
		{"foo bar", `invalid version specifier "bar"`},
		{"x (>=1", `invalid version specifier "(>=1"`},
		{"-foo", "option lines are not allowed"},
		{"foo_", `invalid package name "foo_"`},
		{"[x]", `invalid package name ""`},
		{"foo[a b]>=1", `invalid extra "a b"`},
		{"foo[a", `invalid extra "a"`},
		{`foo; evil == "x"`, `invalid marker: unknown variable "evil"`},
		{"foo; os_name ==", "invalid marker: unexpected end of marker"},
		{"foo;", "invalid marker: empty marker"},
		{`foo; os_name == "a,b"`, `invalid marker: invalid string "a,b"`},
		{`foo; os_name == "a`, "invalid marker: unterminated string"},
		{`foo; (os_name == "a"`, "invalid marker: unexpected end of marker"},
		{`foo; os_name <> "a"`, `invalid marker: invalid operator "<>"`},
		{`foo; os_name == "a" os_name == "b"`, `invalid marker: unexpected token "os_name"`},
		{"", "empty requirement"},
		{"   ", "empty requirement"},
		{strings.Repeat("a", 201), "requirement is longer than 200 characters"},
	}
	for _, tc := range reject {
		t.Run("reject "+tc.in, func(t *testing.T) {
			_, err := ParsePythonRequirement(tc.in)
			var reqErr *PythonRequirementError
			require.True(t, errors.As(err, &reqErr), "got %v", err)
			assert.Equal(t, tc.reason, reqErr.Reason)
			assert.Zero(t, reqErr.Line)
		})
	}

	_, err := ParsePythonRequirement(strings.Repeat("a", 200))
	assert.NoError(t, err)

	err = &PythonRequirementError{Line: 2, Input: "x y", Reason: "bad"}
	assert.Equal(t, `line 2: "x y": bad`, err.Error())
	err = &PythonRequirementError{Input: "x y", Reason: "bad"}
	assert.Equal(t, `"x y": bad`, err.Error())
}

func TestPythonRequirementLines(t *testing.T) {
	reqs, err := ParsePythonRequirementLines("# header\n\npandas>=2  # trailing\n  \nrequests # x\r\n#last\n")
	require.NoError(t, err)
	require.Len(t, reqs, 2)
	assert.Equal(t, "pandas", reqs[0].Name)
	assert.Equal(t, "requests", reqs[1].Name)

	var reqErr *PythonRequirementError

	_, err = ParsePythonRequirementLines("A_b\na-B\n")
	require.True(t, errors.As(err, &reqErr))
	assert.Equal(t, 2, reqErr.Line)
	assert.Equal(t, `line 2: "a-B": duplicate package "a-b"`, err.Error())

	lines := make([]string, 101)
	for i := range lines {
		lines[i] = "pkg" + strings.Repeat("a", i/26) + string(rune('a'+i%26))
	}
	_, err = ParsePythonRequirementLines(strings.Join(lines, "\n"))
	require.True(t, errors.As(err, &reqErr))
	assert.Equal(t, 101, reqErr.Line)
	assert.Equal(t, "too many packages (max 100)", reqErr.Reason)

	_, err = ParsePythonRequirementLines(strings.Join(lines[:100], "\n"))
	assert.NoError(t, err)

	_, err = ParsePythonRequirementLines("a\n\n-r other.txt\n")
	require.True(t, errors.As(err, &reqErr))
	assert.Equal(t, 3, reqErr.Line)
	assert.Equal(t, "option lines are not allowed", reqErr.Reason)
	assert.Equal(t, `line 3: "-r other.txt": option lines are not allowed`, err.Error())
}

func TestPythonRequirementNormalize(t *testing.T) {
	assert.Equal(t, "foo-bar-baz", NormalizePythonName("Foo.Bar__baz"))
	req, err := ParsePythonRequirement("Foo.Bar__baz>=1")
	require.NoError(t, err)
	assert.Equal(t, "foo-bar-baz", req.NormalizedName())
}

func TestPythonPolicyCheck(t *testing.T) {
	mustParse := func(s string) PythonRequirement {
		req, err := ParsePythonRequirement(s)
		require.NoError(t, err)
		return req
	}

	open := PythonPackagePolicy{}
	assert.NoError(t, open.Check(mustParse("anything")))
	assert.NoError(t, PythonPackagePolicy{Mode: PythonPolicyOpen, List: []string{"x"}}.Check(mustParse("x")))

	block := PythonPackagePolicy{Mode: PythonPolicyBlock, List: []string{"Pandas"}}
	assert.EqualError(t, block.Check(mustParse("numpy"), mustParse("pandas>=2")), `package "pandas" is blocked`)
	assert.NoError(t, block.Check(mustParse("numpy")))

	allow := PythonPackagePolicy{Mode: PythonPolicyAllow, List: []string{"requests"}}
	assert.NoError(t, allow.Check(mustParse("Requests[socks]")))
	assert.EqualError(t, allow.Check(mustParse("requests"), mustParse("numpy")), `package "numpy" is not in the allow list`)

	empty := PythonPackagePolicy{Mode: PythonPolicyAllow}
	assert.EqualError(t, empty.Check(mustParse("requests")), `package "requests" is not in the allow list`)
	assert.NoError(t, empty.Check())

	assert.EqualError(t, PythonPackagePolicy{Mode: "x"}.Validate(), `invalid policy mode "x"`)
	assert.EqualError(t, PythonPackagePolicy{Mode: PythonPolicyAllow, List: []string{"pandas>=2"}}.Validate(), `policy list entry "pandas>=2" is not a package name`)
	assert.NoError(t, allow.Validate())
}

func TestPythonSettingsValidate(t *testing.T) {
	valid := PythonSettings{
		Version:           "3.12",
		Packages:          []string{"pandas>=2", "requests"},
		IndexURL:          "https://pypi.org/simple",
		ExtraIndexURLs:    []string{"http://localhost:8080/simple"},
		Policy:            PythonPackagePolicy{Mode: PythonPolicyAllow, List: []string{"pandas", "requests"}},
		WheelsOnly:        true,
		MinPackageAgeDays: 7,
	}
	require.NoError(t, valid.Validate())
	require.NoError(t, PythonSettings{}.Validate())
	require.NoError(t, PythonSettings{Version: "3.13.1"}.Validate())

	cases := []struct {
		name   string
		mutate func(s *PythonSettings)
		errHas string
	}{
		{"old version", func(s *PythonSettings) { s.Version = "2.7" }, "version: invalid python version"},
		{"injected version", func(s *PythonSettings) { s.Version = "3.12; rm" }, "version: invalid python version"},
		{"ftp index", func(s *PythonSettings) { s.IndexURL = "ftp://x" }, "index_url: URL"},
		{"userinfo", func(s *PythonSettings) { s.IndexURL = "https://u:p@x" }, "index_url: URL must not contain credentials"},
		{"space", func(s *PythonSettings) { s.IndexURL = "https://x y" }, "index_url: URL must not contain whitespace"},
		{"extra userinfo", func(s *PythonSettings) { s.ExtraIndexURLs = []string{"https://u:p@x"} }, "extra_index_urls: URL must not contain credentials"},
		{"too many extra", func(s *PythonSettings) { s.ExtraIndexURLs = make([]string, 11) }, "extra_index_urls: too many URLs"},
		{"age", func(s *PythonSettings) { s.MinPackageAgeDays = 400 }, "min_package_age_days: must be between 0 and 365"},
		{"negative age", func(s *PythonSettings) { s.MinPackageAgeDays = -1 }, "min_package_age_days"},
		{"policy mode", func(s *PythonSettings) { s.Policy.Mode = "x" }, `policy: invalid policy mode "x"`},
		{"package syntax", func(s *PythonSettings) { s.Packages = []string{"ok", "bad;;"} }, `packages: line 2: "bad;;"`},
		{"duplicate", func(s *PythonSettings) { s.Packages = []string{"a_b", "a-b"} }, `packages: line 2: "a-b": duplicate package "a-b"`},
		{"outside allow list", func(s *PythonSettings) { s.Packages = []string{"numpy"} }, `packages: package "numpy" is not in the allow list`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			err := s.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.errHas)
			assert.NotContains(t, err.Error(), "u:p")
		})
	}
}

func TestPythonSettingsUVArgs(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC)

	full := PythonSettings{
		Version:           "3.11",
		IndexURL:          "https://pypi.org/simple",
		ExtraIndexURLs:    []string{"https://a/simple", "https://b/simple"},
		WheelsOnly:        true,
		MinPackageAgeDays: 7,
	}
	assert.Equal(t, []string{
		"--python", "3.11",
		"--index-url", "https://pypi.org/simple",
		"--extra-index-url", "https://a/simple",
		"--extra-index-url", "https://b/simple",
		"--no-build",
		"--exclude-newer", "2026-12-01T10:30:00Z",
	}, full.UVArgs(now))

	assert.Equal(t, []string{"--python", "3.12"}, PythonSettings{}.UVArgs(now))

	local := now.In(time.FixedZone("x", 3600))
	assert.Equal(t, "2026-12-01T10:30:00Z", PythonSettings{MinPackageAgeDays: 7}.UVArgs(local)[3])

	assert.False(t, PythonSettings{}.Enforced())
	assert.False(t, PythonSettings{Policy: PythonPackagePolicy{Mode: PythonPolicyOpen}}.Enforced())
	assert.True(t, PythonSettings{Policy: PythonPackagePolicy{Mode: PythonPolicyBlock}}.Enforced())
	assert.True(t, PythonSettings{Policy: PythonPackagePolicy{Mode: PythonPolicyAllow}}.Enforced())
}

func TestPythonSettingsLoadFrozen(t *testing.T) {
	restore := env.SetFrozenPythonSettingsForTest(`{"version":"3.11","policy":{"mode":"allow","list":["six"]}}`)
	defer restore()

	t.Setenv(PythonSettingsEnvKey, "{}")
	s, err := LoadPythonSettings()
	require.NoError(t, err)
	assert.Equal(t, "3.11", s.Version)
	assert.Equal(t, PythonPolicyAllow, s.Policy.Mode)
	assert.Equal(t, []string{"six"}, s.Policy.List)

	os.Setenv(PythonSettingsEnvKey, `{"policy":{"mode":"open"}}`)
	s, err = LoadPythonSettings()
	require.NoError(t, err)
	assert.Equal(t, "3.11", s.Version)

	env.SetFrozenPythonSettingsForTest("")
	s, err = LoadPythonSettings()
	require.NoError(t, err)
	assert.Equal(t, PythonSettings{}, s)

	env.SetFrozenPythonSettingsForTest("{not json")
	_, err = LoadPythonSettings()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid SLING_PYTHON_SETTINGS")
}

func TestPythonSettingsScriptMetadata(t *testing.T) {
	src := "#!/usr/bin/env python\n# /// script\n# requires-python = \">=3.12\"\n# dependencies = [\n#   \"requests<3\",\n#   \"rich\",\n# ]\n#\n# [tool.uv]\n# exclude-newer = \"2020-01-01T00:00:00Z\"\n# ///\nprint('x')\n"
	block, found := scriptMetadataBlock(src)
	require.True(t, found)
	assert.Contains(t, block, `"requests<3"`)

	_, found = scriptMetadataBlock("# /// script\n# dependencies = []\nprint(1)\n")
	assert.False(t, found, "an unclosed block is not metadata")
	_, found = scriptMetadataBlock("print(1)\n")
	assert.False(t, found)

	allow := PythonSettings{Policy: PythonPackagePolicy{Mode: PythonPolicyAllow, List: []string{"requests", "rich"}}}
	assert.EqualError(t, allow.checkScriptMetadata(src), "[tool.uv] is not allowed when a package policy is set")

	noUV := strings.Replace(src, "# [tool.uv]\n# exclude-newer = \"2020-01-01T00:00:00Z\"\n", "", 1)
	assert.NoError(t, allow.checkScriptMetadata(noUV))

	block2 := PythonSettings{Policy: PythonPackagePolicy{Mode: PythonPolicyBlock, List: []string{"rich"}}}
	assert.EqualError(t, block2.checkScriptMetadata(noUV), `package "rich" is blocked`)

	bad := "# /// script\n# dependencies = [\"x @ https://y\"]\n# ///\n"
	assert.Contains(t, allow.checkScriptMetadata(bad).Error(), "direct references are not allowed")
	assert.Contains(t, allow.checkScriptMetadata("# /// script\n# dependencies = \n# ///\n").Error(), "invalid TOML")
}

// TestEnsureBinUV downloads the pinned uv to a new folder, checks it, and
// uses it again with no download.
func TestEnsureBinUV(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("SLING_UV_DIR", dir)
	t.Setenv("UV_PATH", "")

	bin, err := EnsureBinUV()
	require.NoError(t, err)
	assert.Equal(t, uvBinPath(), bin)
	assert.True(t, strings.HasPrefix(bin, dir))
	out, err := exec.Command(bin, "--version").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "uv "+UVVersion)
	assert.Equal(t, bin, FindBinUV())

	info, err := os.Stat(bin)
	require.NoError(t, err)
	again, err := EnsureBinUV()
	require.NoError(t, err)
	assert.Equal(t, bin, again)
	info2, _ := os.Stat(bin)
	assert.Equal(t, info.ModTime(), info2.ModTime(), "no second download")
	entries, _ := os.ReadDir(dir)
	assert.Len(t, entries, 1, "the temp download folder is removed")

	t.Setenv("UV_PATH", "/no/such/uv")
	_, err = EnsureBinUV()
	assert.ErrorContains(t, err, "UV_PATH")
}

func TestUVCacheLimit(t *testing.T) {
	cache, py := t.TempDir(), t.TempDir()
	t.Setenv("SLING_UV_CACHE_MAX_MB", "3")
	t.Setenv("UV_CACHE_DIR", cache)
	t.Setenv("UV_PYTHON_INSTALL_DIR", py)
	t.Setenv("SLING_UV_DIR", "")
	l := NewUVCacheLimit()
	require.True(t, l.Enabled())
	assert.Equal(t, []string{cache, py}, l.Dirs)

	mb := make([]byte, 1<<20)
	write := func(dir, name string, n int) {
		f, err := os.Create(filepath.Join(dir, name))
		require.NoError(t, err)
		for range n {
			f.Write(mb)
		}
		f.Close()
	}
	write(py, "python", 1)
	write(cache, "a", 1)
	assert.EqualValues(t, 2, l.SizeMB())

	// the watch stops the step when the folders grow over the limit
	stopped := make(chan struct{})
	end := l.Watch(func() { close(stopped) })
	write(cache, "b", 2)
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the watch did not stop the step")
	}
	assert.EqualValues(t, 4, end())

	// no stop under the limit
	end = l.Watch(func() { t.Error("stop under the limit") })
	assert.EqualValues(t, 0, end())

	uv, err := EnsureBinUV()
	require.NoError(t, err)
	require.NoError(t, l.Check(uv), "Check clears the cache")
	assert.EqualValues(t, 1, l.SizeMB(), "the Python folder stays")

	write(py, "python2", 3)
	assert.ErrorContains(t, l.Check(uv), "over the limit of 3 MB, also after Sling cleared the uv cache")

	// without UV_CACHE_DIR, no limit: Sling never clears the default uv cache
	t.Setenv("UV_CACHE_DIR", "")
	l = NewUVCacheLimit()
	assert.False(t, l.Enabled())
	assert.Empty(t, l.Dirs)
	l.WarnIgnored()

	t.Setenv("SLING_UV_CACHE_MAX_MB", "")
	assert.False(t, NewUVCacheLimit().Enabled())
}
