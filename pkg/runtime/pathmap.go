package runtime

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/containerd"
)

type Mount struct {
	Source      string
	Destination string
}

// ApplyHostPathPrefix converts an absolute host path into a path accessible inside the EnvLog container.
// For example, with prefix "/host": "/var/log/pods/x/0.log" -> "/host/var/log/pods/x/0.log".
func ApplyHostPathPrefix(prefix, hostPath string) string {
	hostPath = filepath.Clean(hostPath)
	if prefix == "" {
		return hostPath
	}
	prefix = filepath.Clean(prefix)
	if !filepath.IsAbs(prefix) || !filepath.IsAbs(hostPath) {
		return hostPath
	}
	return strings.TrimRight(prefix, string(filepath.Separator)) + hostPath
}

func isSubPath(pth, base string) bool {
	if base == "/" {
		return filepath.IsAbs(pth)
	}
	if pth == base {
		return true
	}
	return strings.HasPrefix(pth, base+string(filepath.Separator))
}

// MapPathInContainerToHostPath maps an absolute path inside a container (e.g. "/tmp/a.log") to a host path.
// It prefers bind mounts (longest Destination prefix match), otherwise falls back to overlay upperdir.
func MapPathInContainerToHostPath(containerPath string, mounts []Mount, upperDir string) (string, error) {
	containerPath = filepath.Clean(containerPath)
	if !filepath.IsAbs(containerPath) {
		return "", fmt.Errorf("container path must be absolute: %q", containerPath)
	}

	var best Mount
	bestDstLen := -1
	for _, m := range mounts {
		dst := filepath.Clean(m.Destination)
		if dst == "." || dst == "" {
			continue
		}
		if isSubPath(containerPath, dst) && len(dst) > bestDstLen {
			best = m
			bestDstLen = len(dst)
		}
	}

	if bestDstLen >= 0 {
		dst := filepath.Clean(best.Destination)
		src := filepath.Clean(best.Source)
		suffix := strings.TrimPrefix(containerPath, dst)
		// suffix is "" when containerPath == dst.
		if suffix == "" {
			suffix = string(filepath.Separator)
		}
		return filepath.Clean(src + suffix), nil
	}

	upperDir = filepath.Clean(upperDir)
	if upperDir == "" || upperDir == "." {
		return "", fmt.Errorf("no mount match and upperdir is empty for %q", containerPath)
	}
	// NOTE: filepath.Join would drop upperDir because containerPath is absolute.
	return filepath.Clean(strings.TrimRight(upperDir, string(filepath.Separator)) + containerPath), nil
}

// GetContainerdUpperDir tries to locate overlayfs upperdir for a containerd snapshot.
func GetContainerdUpperDir(parent context.Context, cli *containerd.Client, snapshotter, snapshotKey string) (string, error) {
	if cli == nil || snapshotter == "" || snapshotKey == "" {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	mounts, err := cli.SnapshotService(snapshotter).Mounts(ctx, snapshotKey)
	if err != nil {
		return "", err
	}
	for _, m := range mounts {
		for _, opt := range m.Options {
			if strings.HasPrefix(opt, "upperdir=") {
				return strings.TrimPrefix(opt, "upperdir="), nil
			}
		}
	}
	return "", fmt.Errorf("upperdir not found (snapshotter=%s key=%s)", snapshotter, snapshotKey)
}
