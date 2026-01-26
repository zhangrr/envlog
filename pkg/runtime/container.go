package runtime

import (
	"fmt"
	"github.com/containerd/containerd"
	"os"
)

const (
	defaultContainerdSockRun = "/run/containerd/containerd.sock"
	defaultContainerdSockVar = "/var/run/containerd/containerd.sock"
)

func NewContainerClient() *containerd.Client {
	sockPath := os.Getenv("CONTAINERD_SOCK_PATH")
	if sockPath == "" {
		if _, err := os.Stat(defaultContainerdSockRun); err == nil {
			sockPath = defaultContainerdSockRun
		} else if _, err := os.Stat(defaultContainerdSockVar); err == nil {
			sockPath = defaultContainerdSockVar
		} else {
			sockPath = defaultContainerdSockRun
		}
	}

	cli, err := containerd.New(sockPath)
	if err != nil {
		panic(fmt.Sprintf("Error: Create container client failed, %s", err.Error()))
	}

	return cli
}
