package env

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/flarco/g"
	"github.com/rs/zerolog"
)

func line(s string) *g.LogLine { return &g.LogLine{Level: 1, Text: s} }

func TestLogCaptureOffByDefault(t *testing.T) {
	logs.Stop()
	logs.Capture(line("dropped"))
	if got := logs.Recent(); got != "" {
		t.Fatalf("want empty when off, got %q", got)
	}
}

func TestLogCaptureKeepsOrder(t *testing.T) {
	logs.Start()
	defer logs.Stop()
	for i := 1; i <= 3; i++ {
		logs.Capture(line(fmt.Sprintf("l%d", i)))
	}
	lines := strings.Split(logs.Recent(), "\n")
	if len(lines) != 3 {
		t.Fatalf("want 3 lines, got %d: %q", len(lines), lines)
	}
	for i, l := range lines {
		if !strings.HasSuffix(l, fmt.Sprintf("l%d", i+1)) {
			t.Fatalf("line %d out of order: %q", i, l)
		}
	}
}

func TestLogCaptureWrapsKeepingNewest(t *testing.T) {
	logs.Start()
	defer logs.Stop()
	total := recentLogLines + 10
	for i := 0; i < total; i++ {
		logs.Capture(line(fmt.Sprintf("l%d", i)))
	}
	got := logs.Recent()
	lines := strings.Split(got, "\n")
	if len(lines) != recentLogLines {
		t.Fatalf("want %d lines, got %d", recentLogLines, len(lines))
	}
	// Oldest 10 evicted; newest retained, still in order.
	if !strings.HasSuffix(lines[0], fmt.Sprintf("l%d", total-recentLogLines)) {
		t.Fatalf("wrong first line: %q", lines[0])
	}
	if !strings.HasSuffix(lines[len(lines)-1], fmt.Sprintf("l%d", total-1)) {
		t.Fatalf("wrong last line: %q", lines[len(lines)-1])
	}
	if strings.Contains(got, "l0\n") {
		t.Fatal("evicted line l0 still present")
	}
}

func TestLogCaptureSkipsBlank(t *testing.T) {
	logs.Start()
	defer logs.Stop()
	logs.Capture(line("   "))
	logs.Capture(nil)
	if got := logs.Recent(); got != "" {
		t.Fatalf("want empty, got %q", got)
	}
}

func TestLogCaptureRestartClears(t *testing.T) {
	logs.Start()
	logs.Capture(line("old"))
	logs.Start() // restart must drop prior content
	defer logs.Stop()
	if got := logs.Recent(); got != "" {
		t.Fatalf("restart must clear, got %q", got)
	}
}

func TestLogBufferWriteFileRespectsLevel(t *testing.T) {
	dir := t.TempDir()
	debugPath := filepath.Join(dir, "debug.log")
	tracePath := filepath.Join(dir, "trace.log")
	t.Setenv("SLING_DEBUG_FILE", debugPath)
	t.Setenv("SLING_TRACE_FILE", tracePath)

	lb := &logBuffer{}
	lb.SetupFiles()
	defer lb.CloseFiles()

	lb.WriteFile(&g.LogLine{Level: int8(zerolog.TraceLevel), Text: "trace-only"})
	lb.WriteFile(&g.LogLine{Level: int8(zerolog.ErrorLevel), Text: "an-error"})
	lb.CloseFiles()

	debug, err := os.ReadFile(debugPath)
	if err != nil {
		t.Fatalf("read debug: %v", err)
	}
	trace, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace: %v", err)
	}
	if strings.Contains(string(debug), "trace-only") {
		t.Error("trace line must not reach the debug file")
	}
	if !strings.Contains(string(debug), "an-error") {
		t.Error("error line missing from debug file")
	}
	for _, want := range []string{"trace-only", "an-error"} {
		if !strings.Contains(string(trace), want) {
			t.Errorf("trace file missing %q", want)
		}
	}
}

func TestLogBufferInstancesAreIndependent(t *testing.T) {
	a, b := &logBuffer{}, &logBuffer{}
	a.Start()
	defer a.Stop()
	a.Capture(line("only-in-a"))
	if got := b.Recent(); got != "" {
		t.Fatalf("second buffer must stay empty, got %q", got)
	}
}

func TestPrintFatalCapturesToLogBuffer(t *testing.T) {
	logs.Start()
	defer logs.Stop()

	old := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	PrintFatal(g.Error("connection refused", "could not connect"))
	_ = w.Close()
	os.Stderr = old
	_, _ = r.Read(make([]byte, 64*1024))

	got := logs.Recent()
	if !strings.Contains(got, "fatal:") {
		t.Fatalf("missing fatal prefix: %q", got)
	}
	if !strings.Contains(got, "could not connect") && !strings.Contains(got, "connection refused") {
		t.Fatalf("missing error text: %q", got)
	}
	if strings.Contains(got, "0001-01-01") {
		t.Fatalf("zero timestamp on captured fatal: %q", got)
	}
}

// Regression: an agent child runs in a project dir whose .env.sling repeats keys
// that the agent passes in the env. The loader logs, and that must not deadlock on lb.mu.
func TestLogBufferSetupFilesLogsWithoutDeadlock(t *testing.T) {
	dir := t.TempDir()
	const key = "SLING_TEST_SETUP_FILES_HIDDEN_KEY"
	if err := os.WriteFile(filepath.Join(dir, ".env.sling"), []byte(key+"=from-file\n"), 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(key, "from-process")
	t.Setenv("SLING_DEBUG_FILE", filepath.Join(dir, "missing-dir", "debug.log")) // forces a Warn too
	t.Chdir(dir)

	lb := &logBuffer{} // no deferred Stop/CloseFiles: they lock lb.mu, which would hang a failing run
	lb.Start()

	oldHooks := g.LogHooks
	defer func() { g.LogHooks = oldHooks }()
	g.SetLogHook(g.NewLogHook(g.DebugLevel, lb.Capture))

	done := make(chan struct{})
	go func() {
		lb.SetupFiles()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("SetupFiles deadlocked")
	}
	defer lb.Stop()
	defer lb.CloseFiles()

	got := lb.Recent()
	for _, want := range []string{key, "could not open debug log file"} {
		if !strings.Contains(got, want) {
			t.Errorf("captured logs missing %q:\n%s", want, got)
		}
	}
}

func saveTelMap(t *testing.T) {
	orig := TelMapSnapshot()
	t.Cleanup(func() {
		TelMux.Lock()
		TelMap = orig
		TelMux.Unlock()
	})
}

func TestTelMapSnapshotRace(t *testing.T) {
	saveTelMap(t)
	stop := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("k%d_%d", id, n%10)
				SetTelVal(key, n)
				UnsetTelVal(key)
				if n%20 == 0 {
					ResetTelMap("begin_time", n)
				}
			}
		}(i)
	}

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = g.Marshal(TelMapSnapshot())
				_ = GetTelVal("begin_time")
			}
		}()
	}

	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestTelMapSnapshotIsCopy(t *testing.T) {
	saveTelMap(t)
	SetTelVal("copy_key", "old")
	snap := TelMapSnapshot()
	snap["copy_key"] = "changed"
	if got := GetTelVal("copy_key"); got != "old" {
		t.Fatalf("want old, got %v", got)
	}

	SetTelVal("new_key", 1)
	if _, ok := snap["new_key"]; ok {
		t.Fatal("snapshot must not see later writes")
	}
}

func TestResetTelMap(t *testing.T) {
	saveTelMap(t)
	ResetTelMap("a", 1)
	snap := TelMapSnapshot()
	if len(snap) != 1 || snap["a"] != 1 {
		t.Fatalf("want {a:1}, got %v", snap)
	}
}
