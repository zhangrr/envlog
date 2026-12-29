package controller

import (
	"context"
	"fmt"
	"strings"

	"envlog/pkg/ctx"
	"envlog/pkg/runtime"

	"github.com/containerd/containerd"
	apiEvents "github.com/containerd/containerd/api/events"
	"github.com/containerd/containerd/errdefs"
	"github.com/containerd/containerd/events"
	"github.com/containerd/containerd/namespaces"
	typeurl "github.com/containerd/typeurl/v2"
	"github.com/zeromicro/go-zero/core/logc"
)

const containerdNamespace = "k8s.io"

type Containerd struct {
	ctx *ctx.Context
}

func NewContainerInterface(ctx *ctx.Context) InterRuntime {
	return &Containerd{ctx: ctx}
}

// Run watches containerd until ctx is cancelled.
func (c *Containerd) Run(ctx context.Context) {
	ctx = namespaces.WithNamespace(ctx, containerdNamespace)
	runLoop[*events.Envelope](ctx, "containerd", c, defaultLoopConfig())
}

func (c *Containerd) Subscribe(ctx context.Context) (<-chan *events.Envelope, <-chan error) {
	return c.ctx.ContainerdCli.EventService().Subscribe(ctx,
		`topic=="/containers/create"`,
		`topic=="/containers/delete"`,
	)
}

// Scan (re)generates collect configs for all existing containers and removes
// configs of containers that are gone.
func (c *Containerd) Scan(ctx context.Context) error {
	cctx, cancel := rpcCtx(ctx)
	containers, err := c.ctx.ContainerdCli.Containers(cctx)
	cancel()
	if err != nil {
		return fmt.Errorf("list containers: %w", err)
	}

	live := make(map[string]bool, len(containers))
	for _, container := range containers {
		live[container.ID()] = true
		if err := c.processContainer(ctx, container); err != nil {
			logc.Errorf(ctx, "process container %s failed: %v", container.ID(), err)
		}
	}
	return c.ctx.FilebeatPointer.CleanStaleConfigs(live)
}

func (c *Containerd) processContainer(ctx context.Context, container containerd.Container) error {
	cctx, cancel := rpcCtx(ctx)
	defer cancel()

	meta, err := container.Info(cctx)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get container meta info: %w", err)
	}

	spec, err := container.Spec(cctx)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get container spec: %w", err)
	}
	if spec.Process == nil || !Collect(spec.Process.Env, c.ctx.LogPrefix) {
		return nil
	}

	upperDir, err := runtime.GetContainerdUpperDir(cctx, c.ctx.ContainerdCli, meta.Snapshotter, meta.SnapshotKey)
	if err != nil {
		logc.Errorf(ctx, "GetContainerdUpperDir failed, container=%s err=%v", meta.ID, err)
	}
	mounts := make([]runtime.Mount, 0, len(spec.Mounts))
	for _, m := range spec.Mounts {
		if m.Source == "" || m.Destination == "" {
			continue
		}
		mounts = append(mounts, runtime.Mount{Source: m.Source, Destination: m.Destination})
	}

	fields := CollectFields{
		Id:       meta.ID,
		Env:      filterLogEnvs(spec.Process.Env, c.ctx.LogPrefix),
		Labels:   meta.Labels,
		LogPath:  stdoutLogPattern(meta.Labels),
		Mounts:   mounts,
		UpperDir: upperDir,
	}
	return NewCollectFile(c.ctx, fields)
}

// Handle applies a containerd event.
func (c *Containerd) Handle(ctx context.Context, msg *events.Envelope) error {
	if msg == nil || msg.Event == nil {
		return nil
	}

	evt, err := typeurl.UnmarshalAny(msg.Event)
	if err != nil {
		return err
	}

	switch e := evt.(type) {
	case *apiEvents.ContainerCreate:
		containerId := strings.TrimSpace(e.GetID())
		if containerId == "" {
			return nil
		}
		cctx, cancel := rpcCtx(ctx)
		container, err := c.ctx.ContainerdCli.LoadContainer(cctx, containerId)
		cancel()
		if err != nil {
			if errdefs.IsNotFound(err) {
				return nil
			}
			return err
		}
		return c.processContainer(ctx, container)

	case *apiEvents.ContainerDelete:
		containerId := strings.TrimSpace(e.GetID())
		if containerId == "" || !Exists(c.ctx, containerId) {
			return nil
		}
		logc.Infof(ctx, "process container destroy event: %s", containerId)
		return DelContainerLogFile(c.ctx, containerId)

	default:
		return nil
	}
}
