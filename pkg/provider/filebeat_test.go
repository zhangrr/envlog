package provider

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteConfigAtomicAndSkipsIdentical(t *testing.T) {
	dir := t.TempDir()
	f := NewFilebeatPointer(nil, "")
	f.ConfDir = dir

	changed, err := f.WriteConfig("c1", []byte("a: 1\n"))
	if err != nil || !changed {
		t.Fatalf("first write: changed=%v err=%v", changed, err)
	}
	changed, err = f.WriteConfig("c1", []byte("a: 1\n"))
	if err != nil || changed {
		t.Fatalf("identical write: changed=%v err=%v", changed, err)
	}
	changed, err = f.WriteConfig("c1", []byte("a: 2\n"))
	if err != nil || !changed {
		t.Fatalf("changed write: changed=%v err=%v", changed, err)
	}

	b, _ := os.ReadFile(filepath.Join(dir, "c1.yml"))
	if string(b) != "a: 2\n" {
		t.Fatalf("content = %q", b)
	}
	st, _ := os.Stat(filepath.Join(dir, "c1.yml"))
	if st.Mode().Perm() != 0o644 {
		t.Fatalf("perm = %v, want 0644", st.Mode().Perm())
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("temp files left behind: %v", entries)
	}
}

func TestTempFileDoesNotMatchInputsGlob(t *testing.T) {
	dir := t.TempDir()
	tmp, err := os.CreateTemp(dir, ".abc.yml.tmp")
	if err != nil {
		t.Fatal(err)
	}
	tmp.Close()
	matches, _ := filepath.Glob(filepath.Join(dir, "*.yml"))
	if len(matches) != 0 {
		t.Fatalf("temp file %s matches filebeat glob *.yml", tmp.Name())
	}
}

func TestCleanStaleConfigs(t *testing.T) {
	dir := t.TempDir()
	f := NewFilebeatPointer(nil, "")
	f.ConfDir = dir
	for _, n := range []string{"live.yml", "gone.yml", ".gone.yml.tmp123"} {
		os.WriteFile(filepath.Join(dir, n), []byte("x"), 0o644)
	}
	if err := f.CleanStaleConfigs(map[string]bool{"live": true}); err != nil {
		t.Fatal(err)
	}
	if !f.ConfigExists("live") || f.ConfigExists("gone") {
		t.Fatal("wrong configs removed")
	}

	if err := f.CleanConfigs(); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 0 {
		t.Fatalf("CleanConfigs left %v", entries)
	}
}

func TestRemoveConfigIdempotent(t *testing.T) {
	f := NewFilebeatPointer(nil, "")
	f.ConfDir = t.TempDir()
	if err := f.RemoveConfig("nope"); err != nil {
		t.Fatal(err)
	}
}

func newTestSupervisor(t *testing.T, script string) (*FilebeatPointer, string) {
	t.Helper()
	dir := t.TempDir()
	f := NewFilebeatPointer(nil, "")
	f.Command = []string{"/bin/sh", "-c", script, "sh", dir}
	return f, dir
}

func countStarts(dir string) int {
	b, _ := os.ReadFile(filepath.Join(dir, "starts"))
	return strings.Count(string(b), "x")
}

func TestSupervisorRestartsCrashedFilebeat(t *testing.T) {
	f, dir := newTestSupervisor(t, `echo -n x >> "$1/starts"; exit 1`)
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for countStarts(dir) < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	f.Stop(time.Second)
	if n := countStarts(dir); n < 2 {
		t.Fatalf("filebeat started %d times, want restart", n)
	}
	after := countStarts(dir)
	time.Sleep(1500 * time.Millisecond)
	if countStarts(dir) != after {
		t.Fatal("filebeat restarted after Stop")
	}
}

func TestSupervisorStopSendsSIGTERM(t *testing.T) {
	f, dir := newTestSupervisor(t, `trap 'echo term > "$1/term"; exit 0' TERM; while :; do sleep 0.05; done`)
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	f.Stop(3 * time.Second)
	if time.Since(start) > 2*time.Second {
		t.Fatal("Stop waited for the kill timeout; SIGTERM not handled")
	}
	if _, err := os.Stat(filepath.Join(dir, "term")); err != nil {
		t.Fatal("filebeat did not receive SIGTERM")
	}
}

func TestSupervisorStopKillsAfterTimeout(t *testing.T) {
	f, _ := newTestSupervisor(t, `trap '' TERM; while :; do sleep 0.05; done`)
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	done := make(chan struct{})
	go func() { f.Stop(200 * time.Millisecond); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not kill a filebeat that ignores SIGTERM")
	}
}

// If filebeat cannot even be respawned, the failure is reported instead of
// leaving envlog running without a collector.
func TestSupervisorReportsRespawnFailure(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "fakebeat")
	// The fake binary deletes itself and exits, so the restart cannot exec.
	os.WriteFile(bin, []byte("#!/bin/sh\nrm -f \"$0\"\nexit 1\n"), 0o755)
	f := NewFilebeatPointer(nil, "")
	f.Command = []string{bin}
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	defer f.Stop(time.Second)
	select {
	case err := <-f.Failed():
		if err == nil {
			t.Fatal("nil error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("respawn failure not reported")
	}
}
