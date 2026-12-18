package assist

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	"gopkg.in/yaml.v3"
)

var embeddedSkillNames = "sling, sling-api-specs, sling-build, sling-pipelines, sling-platform, sling-python, sling-replications"

func TestSkillCatalogExcludesAgentBrowser(t *testing.T) {
	skills, err := NewSkillCatalog().Skills()
	if err != nil {
		t.Fatal(err)
	}
	if len(skills) != 7 {
		t.Fatalf("got %d skills, want 7", len(skills))
	}
	if skills[0].Name != "sling" {
		t.Fatalf("first skill is %q, want sling", skills[0].Name)
	}
	for _, s := range skills {
		if s.Name == "agent-browser" {
			t.Fatal("agent-browser is in the catalog")
		}
	}
}

func TestSkillCatalogEmbeddedValid(t *testing.T) {
	skills, err := NewSkillCatalog().Skills()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range skills {
		main, err := fs.ReadFile(SkillsFS, "skills/"+s.Name+"/SKILL.md")
		if err != nil {
			t.Fatalf("%s: %v", s.Name, err)
		}
		block, ok := frontmatter(string(main))
		if !ok || !strings.Contains(block, "name: "+s.Name+"\n") {
			t.Errorf("%s: frontmatter name is not the folder name", s.Name)
		}
		if s.Description == "" {
			t.Errorf("%s: empty description", s.Name)
		}
		for _, f := range s.Files {
			if f.Title == "" {
				t.Errorf("%s/%s: no title", s.Name, f.Name)
			}
		}
	}
}

// padTo makes text exactly n bytes long.
func padTo(text string, n int) string {
	return text + strings.Repeat("x", n-len(text)-1) + "\n"
}

func testCatalog() *SkillCatalog {
	return NewSkillCatalogFS(fstest.MapFS{
		"alpha/SKILL.md":     {Data: []byte(padTo("---\nname: alpha\ndescription: >\n  First line\n  second line.\n---\n# Alpha\nUse the MCP tools.\n", 1536))},
		"alpha/GUIDE.md":     {Data: []byte(padTo("# Alpha Guide\nText.\n", 512))},
		"alpha/BASICS.md":    {Data: []byte(padTo("Intro.\n# Basics\n", 2048))},
		"alpha/notes.txt":    {Data: []byte("not a skill file")},
		"beta/SKILL.md":      {Data: []byte(padTo("---\nname: beta\ndescription: Beta skill.\n---\n# Beta\n", 1024))},
		"hidden/SKILL.md":    {Data: []byte("---\nname: hidden\ndescription: x\n---\n")},
		"hidden/EXTRA.md":    {Data: []byte("# Extra\n")},
		"stray-file-at-root": {Data: []byte("x")},
	}, []string{"hidden"})
}

func TestSkillIndexFormat(t *testing.T) {
	got, err := testCatalog().Index("1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	want := "# Sling skills\n\n" +
		"Sling 1.2.3 has 2 skills. Print one with `sling skills <skill>`. Print a sub-file with `sling skills <skill>/<FILE>.md`.\n" +
		"To install the skills for later sessions, run `sling assist setup`.\n\n" +
		"## alpha (SKILL.md, 1.5 KB)\n" +
		"First line second line.\n" +
		"Sub-files:\n" +
		"- BASICS.md (2.0 KB): Basics\n" +
		"- GUIDE.md (0.5 KB): Alpha Guide\n\n" +
		"## beta (SKILL.md, 1.0 KB)\n" +
		"Beta skill.\n\n" +
		SkillsCLIMap
	if got != want {
		t.Fatalf("index mismatch\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
	if strings.Count(got, "## Without the Sling MCP server") != 1 {
		t.Fatal("the CLI table heading must show one time")
	}
}

// TestSlingSkillStub keeps the installed stub in step with the catalog:
// its frontmatter is valid, the description fits the 1024-character limit,
// and its table names each topic.
func TestSlingSkillStub(t *testing.T) {
	block, ok := frontmatter(string(SlingSkillStub))
	if !ok {
		t.Fatal("stub has no frontmatter")
	}
	front := struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}{}
	if err := yaml.Unmarshal([]byte(block), &front); err != nil {
		t.Fatal(err)
	}
	if front.Name != "sling" {
		t.Errorf("name is %q", front.Name)
	}
	if n := len(strings.TrimSpace(front.Description)); n == 0 || n > 1024 {
		t.Errorf("description has %d characters, want 1-1024", n)
	}

	skills, err := NewSkillCatalog().Skills()
	if err != nil {
		t.Fatal(err)
	}
	cmdRe := regexp.MustCompile("`sling skills ([a-z-]+)`")
	listed := map[string]bool{}
	for _, m := range cmdRe.FindAllStringSubmatch(string(SlingSkillStub), -1) {
		listed[m[1]] = true
	}
	for _, s := range skills {
		if !listed[s.Name] {
			t.Errorf("stub does not route to topic %s", s.Name)
		}
		delete(listed, s.Name)
	}
	for name := range listed {
		t.Errorf("stub routes to unknown topic %s", name)
	}
}

func TestSkillRenderCrossTopicLinks(t *testing.T) {
	got, err := NewSkillCatalog().Render("sling-replications")
	if err != nil {
		t.Fatal(err)
	}
	head, _, _ := strings.Cut(got, "\n---\n")
	want := "Links such as [sling/PROJECT.md](../sling/PROJECT.md) mean: run `sling skills sling/PROJECT.md`.\n"
	if !strings.Contains(head, want) {
		t.Fatalf("header does not explain links to other topics\n--- got ---\n%s", head)
	}

	// each link to another topic must resolve in the catalog
	c := NewSkillCatalog()
	skills, err := c.Skills()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range skills {
		names := []string{skillMainFile}
		for _, f := range s.Files {
			names = append(names, f.Name)
		}
		for _, name := range names {
			data, err := fs.ReadFile(SkillsFS, "skills/"+s.Name+"/"+name)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range crossTopicLinkRe.FindAllStringSubmatch(string(data), -1) {
				if _, err := c.Render(m[1] + "/" + m[2]); err != nil {
					t.Errorf("%s/%s links to %s/%s: %v", s.Name, name, m[1], m[2], err)
				}
			}
		}
	}
}

func TestSkillRenderSubFile(t *testing.T) {
	c := NewSkillCatalog()
	for _, ref := range []string{"sling/connections", "SLING/CONNECTIONS.md"} {
		got, err := c.Render(ref)
		if err != nil {
			t.Fatalf("%s: %v", ref, err)
		}
		if !strings.HasPrefix(got, "# Skill: sling (CONNECTIONS.md)\n") {
			t.Errorf("%s: wrong header: %q", ref, strings.SplitN(got, "\n", 2)[0])
		}
		if !strings.Contains(got, "# Connection Management") {
			t.Errorf("%s: no file text", ref)
		}
		if strings.Contains(got, "Sub-files:") {
			t.Errorf("%s: sub-file output must not list sub-files", ref)
		}
	}

	// sub-files link to their siblings, so their header explains the links too
	got, err := testCatalog().Render("alpha/guide")
	if err != nil {
		t.Fatal(err)
	}
	wantHead := "# Skill: alpha (GUIDE.md)\n" +
		"Links such as [BASICS.md](BASICS.md) in this text mean: run `sling skills alpha/BASICS.md`.\n\n"
	if !strings.HasPrefix(got, wantHead) {
		t.Fatalf("render mismatch\n--- got ---\n%s", got[:min(len(got), 300)])
	}
	got, err = testCatalog().Render("alpha/basics")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "Links such as [GUIDE.md](GUIDE.md) in this text mean: run `sling skills alpha/GUIDE.md`.\n") {
		t.Fatalf("example must name another file\n--- got ---\n%s", got[:min(len(got), 300)])
	}
}

func TestSkillRenderMain(t *testing.T) {
	got, err := testCatalog().Render("alpha")
	if err != nil {
		t.Fatal(err)
	}
	wantHead := "# Skill: alpha (SKILL.md)\n" +
		"Sub-files: `sling skills alpha/BASICS.md`, `sling skills alpha/GUIDE.md`\n" +
		"Links such as [BASICS.md](BASICS.md) in this text mean: run `sling skills alpha/BASICS.md`.\n\n" +
		SkillsCLIMap + "---\n---\nname: alpha\n"
	if !strings.HasPrefix(got, wantHead) {
		t.Fatalf("render mismatch\n--- got ---\n%s", got[:min(len(got), 1500)])
	}

	got, err = testCatalog().Render("beta")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "# Skill: beta (SKILL.md)\n\n---\n---\nname: beta\n") {
		t.Fatalf("render mismatch: %q", got[:80])
	}
}

func TestSkillRenderCLIMapOnlyWhenMCP(t *testing.T) {
	c := NewSkillCatalog()
	py, err := c.Render("sling-python")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(py, "## Without the Sling MCP server") {
		t.Error("sling-python must not have the CLI table")
	}
	sl, err := c.Render("sling")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sl, "## Without the Sling MCP server") {
		t.Error("sling must have the CLI table")
	}
}

func TestSkillCatalogExport(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "alpha", "STALE.md")
	if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(other), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}

	names, err := testCatalog().Export(dir)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(names, ",") != "alpha,beta" {
		t.Fatalf("names = %v", names)
	}
	for _, rel := range []string{"alpha/SKILL.md", "alpha/GUIDE.md", "alpha/BASICS.md", "alpha/notes.txt", "beta/SKILL.md"} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(rel))); err != nil {
			t.Errorf("missing %s: %v", rel, err)
		}
	}
	got, err := os.ReadFile(filepath.Join(dir, "alpha", "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(got), "---\nname: alpha\n") {
		t.Errorf("exported SKILL.md must be raw embedded text, got %q", got[:min(len(got), 40)])
	}
	if strings.Contains(string(got), "# Skill:") {
		t.Error("exported SKILL.md must not have the sling skills render header")
	}
	for _, rel := range []string{"alpha/STALE.md", "hidden/SKILL.md", "stray-file-at-root"} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(rel))); !os.IsNotExist(err) {
			t.Errorf("%s should not exist", rel)
		}
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("unrelated skill dir was touched: %v", err)
	}
}

func TestSkillExportLinksResolve(t *testing.T) {
	dir := t.TempDir()
	c := NewSkillCatalog()
	if _, err := c.Export(dir); err != nil {
		t.Fatal(err)
	}

	skills, err := c.Skills()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range skills {
		main := filepath.Join(dir, s.Name, skillMainFile)
		if _, err := os.Stat(main); err != nil {
			t.Fatalf("%s: %v", main, err)
		}
	}

	linkRe := regexp.MustCompile(`\]\(([^)\s]+\.md)(?:#[^)]*)?\)`)
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() || !strings.HasSuffix(p, ".md") {
			return werr
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for _, m := range linkRe.FindAllStringSubmatch(string(data), -1) {
			link := m[1]
			if strings.Contains(link, "://") {
				continue
			}
			target := filepath.Join(filepath.Dir(p), filepath.FromSlash(link))
			if _, err := os.Stat(target); err != nil {
				t.Errorf("%s links to missing %s", p, link)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestWritePointerSkill(t *testing.T) {
	dir := t.TempDir()
	stale := filepath.Join(dir, "sling", "CONNECTIONS.md")
	if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "other", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(other), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}

	gotPath, err := WritePointerSkill(dir)
	if err != nil {
		t.Fatal(err)
	}
	wantPath := filepath.Join(dir, "sling", "SKILL.md")
	if gotPath != wantPath {
		t.Fatalf("path = %q, want %q", gotPath, wantPath)
	}
	data, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(SlingSkillStub) {
		t.Fatal("pointer skill does not match SlingSkillStub")
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Error("stale file under sling/ was not removed")
	}
	if _, err := os.Stat(other); err != nil {
		t.Errorf("unrelated skill dir was touched: %v", err)
	}
}

func TestSkillRenderUnknown(t *testing.T) {
	c := NewSkillCatalog()
	for _, ref := range []string{"foo", "agent-browser"} {
		_, err := c.Render(ref)
		if err == nil || !strings.Contains(err.Error(), "unknown skill") || !strings.Contains(err.Error(), embeddedSkillNames) {
			t.Errorf("%s: got %v", ref, err)
		}
	}
	_, err := c.Render("sling/FOO.md")
	if err == nil || !strings.Contains(err.Error(), "has no file") || !strings.Contains(err.Error(), "CONNECTIONS.md, PROJECT.md, TROUBLESHOOTING.md") {
		t.Errorf("sling/FOO.md: got %v", err)
	}
}

func TestSkillRefTraversal(t *testing.T) {
	c := NewSkillCatalog()
	for _, ref := range []string{"../assist.go", "sling/../sling-build", "a/b/c", "", `sling\SKILL.md`, "/SKILL.md"} {
		_, err := c.Render(ref)
		if err == nil || !strings.Contains(err.Error(), "bad skill reference") {
			t.Errorf("%q: got %v", ref, err)
		}
	}
}

func TestSkillCLIMapCoversMCPTools(t *testing.T) {
	actionRe := regexp.MustCompile(`"action"\s*:\s*"(\w+)"`)
	toolRe := regexp.MustCompile("`(connection|database|file_system|api_spec|replication|pipeline)[ .](\\w+)`")

	// first cell of each table row, as words
	rows := [][]string{}
	for _, line := range strings.Split(SkillsCLIMap, "\n") {
		cells := strings.Split(line, "|")
		if len(cells) < 3 {
			continue
		}
		rows = append(rows, strings.FieldsFunc(cells[1], func(r rune) bool { return r == ' ' || r == '/' }))
	}
	covered := func(words ...string) bool {
		for _, row := range rows {
			n := 0
			for _, w := range words {
				for _, cell := range row {
					if cell == w {
						n++
						break
					}
				}
			}
			if n == len(words) {
				return true
			}
		}
		return false
	}

	skills, err := NewSkillCatalog().Skills()
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, s := range skills {
		names := []string{"SKILL.md"}
		for _, f := range s.Files {
			names = append(names, f.Name)
		}
		for _, name := range names {
			data, err := fs.ReadFile(SkillsFS, "skills/"+s.Name+"/"+name)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range actionRe.FindAllStringSubmatch(string(data), -1) {
				found++
				if !covered(m[1]) {
					t.Errorf("%s/%s: MCP action %q has no row in skills_cli.md", s.Name, name, m[1])
				}
			}
			for _, m := range toolRe.FindAllStringSubmatch(string(data), -1) {
				found++
				if !covered(m[1], m[2]) {
					t.Errorf("%s/%s: MCP action %q has no row in skills_cli.md", s.Name, name, m[1]+" "+m[2])
				}
			}
		}
	}
	if found == 0 {
		t.Fatal("found no MCP actions in the skills")
	}
}
