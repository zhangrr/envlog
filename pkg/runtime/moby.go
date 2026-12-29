package runtime

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/containerd/containerd"
	"github.com/containerd/containerd/namespaces"
)

const (
	// DefaultMobyNamespace is the containerd namespace dockerd uses unless
	// started with --containerd-namespace.
	DefaultMobyNamespace = "moby"

	mobyDialTimeout = 5 * time.Second
	// mobyRetryAfter limits how often a failed containerd connection is
	// retried, so a node without containerd.sock does not slow every scan.
	mobyRetryAfter = time.Minute
)

// MobyUpperDir finds the writable layer of a docker container when dockerd
// uses the containerd image store (the default for new Docker 29 installs).
// In that mode docker inspect has no GraphDriver.UpperDir; the layer is a
// containerd snapshot in dockerd's namespace, keyed by the container ID,
// in the snapshotter named by the container's Driver field.
//
// The containerd client is created on first use and kept; gRPC reconnects
// by itself after that.
type MobyUpperDir struct {
	Namespace string
	SockPath  string

	mu       sync.Mutex
	cli      *containerd.Client
	lastFail time.Time
	lastErr  error
}

// NewMobyUpperDir uses DOCKER_CONTAINERD_NAMESPACE (default "moby") and the
// same containerd socket lookup as the containerd runtime.
func NewMobyUpperDir() *MobyUpperDir {
	ns := os.Getenv("DOCKER_CONTAINERD_NAMESPACE")
	if ns == "" {
		ns = DefaultMobyNamespace
	}
	return &MobyUpperDir{Namespace: ns, SockPath: ContainerdSockPath()}
}

func (m *MobyUpperDir) client() (*containerd.Client, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cli != nil {
		return m.cli, nil
	}
	if !m.lastFail.IsZero() && time.Since(m.lastFail) < mobyRetryAfter {
		return nil, m.lastErr
	}
	if fi, err := os.Stat(m.SockPath); err != nil || fi.Mode()&os.ModeSocket == 0 {
		// Missing, or an empty dir that kubelet created for the hostPath.
		m.lastFail = time.Now()
		m.lastErr = fmt.Errorf("containerd socket %s not available", m.SockPath)
		return nil, m.lastErr
	}
	cli, err := containerd.New(m.SockPath, containerd.WithTimeout(mobyDialTimeout))
	if err != nil {
		m.lastFail = time.Now()
		m.lastErr = fmt.Errorf("connect containerd %s: %w", m.SockPath, err)
		return nil, m.lastErr
	}
	m.cli = cli
	return cli, nil
}

// Resolve returns the host path of the container's writable layer.
func (m *MobyUpperDir) Resolve(ctx context.Context, snapshotter, containerID string) (string, error) {
	if snapshotter == "" || containerID == "" {
		return "", fmt.Errorf("no snapshotter or container id")
	}
	cli, err := m.client()
	if err != nil {
		return "", err
	}
	return GetContainerdUpperDir(namespaces.WithNamespace(ctx, m.Namespace), cli, snapshotter, containerID)
}

// Close releases the containerd connection, if any.
func (m *MobyUpperDir) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cli == nil {
		return nil
	}
	err := m.cli.Close()
	m.cli = nil
	return err
}
