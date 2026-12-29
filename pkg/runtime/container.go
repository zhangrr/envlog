package runtime

import (
	"fmt"
	"os"

	"github.com/containerd/containerd"
)

const (
	defaultContainerdSockRun = "/run/containerd/containerd.sock"
	defaultContainerdSockVar = "/var/run/containerd/containerd.sock"
)

// ContainerdSockPath returns CONTAINERD_SOCK_PATH, else the first default
// socket that exists.
func ContainerdSockPath() string {
	if sockPath := os.Getenv("CONTAINERD_SOCK_PATH"); sockPath != "" {
		return sockPath
	}
	if _, err := os.Stat(defaultContainerdSockRun); err == nil {
		return defaultContainerdSockRun
	}
	if _, err := os.Stat(defaultContainerdSockVar); err == nil {
		return defaultContainerdSockVar
	}
	return defaultContainerdSockRun
}

func NewContainerClient() *containerd.Client {
	cli, err := containerd.New(ContainerdSockPath())
	if err != nil {
		panic(fmt.Sprintf("Error: Create container client failed, %s", err.Error()))
	}

	return cli
}
