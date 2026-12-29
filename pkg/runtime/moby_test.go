package runtime

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// A node without containerd.sock must not pay a dial on every container.
func TestMobyUpperDirThrottlesFailedConnect(t *testing.T) {
	m := &MobyUpperDir{Namespace: DefaultMobyNamespace, SockPath: filepath.Join(t.TempDir(), "missing.sock")}

	if _, err := m.Resolve(context.Background(), "overlayfs", "id"); err == nil {
		t.Fatal("expected error for missing socket")
	}
	first := m.lastFail

	start := time.Now()
	if _, err := m.Resolve(context.Background(), "overlayfs", "id"); err == nil {
		t.Fatal("expected cached error")
	}
	if m.lastFail != first {
		t.Fatal("retried connect within mobyRetryAfter")
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("cached failure took %v", d)
	}
}

func TestMobyUpperDirRejectsEmptyArgs(t *testing.T) {
	m := &MobyUpperDir{SockPath: "/nonexistent"}
	if _, err := m.Resolve(context.Background(), "", "id"); err == nil {
		t.Fatal("expected error for empty snapshotter")
	}
	if !m.lastFail.IsZero() {
		t.Fatal("should not dial for empty args")
	}
}
