package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	"envlog/pkg/ctx"
	"envlog/pkg/runtime"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"github.com/zeromicro/go-zero/core/logc"
)

type Docker struct {
	ctx *ctx.Context
	f   filters.Args
	// moby resolves the writable layer via containerd when dockerd uses the
	// containerd image store. nil disables that fallback.
	moby *runtime.MobyUpperDir
}

// NewDockerInterface creates a new Docker interface.
func NewDockerInterface(ctx *ctx.Context, f filters.Args) InterRuntime {
	return &Docker{ctx: ctx, f: f, moby: runtime.NewMobyUpperDir()}
}

// Run watches docker until ctx is cancelled.
func (d *Docker) Run(ctx context.Context) {
	if d.moby != nil {
		defer d.moby.Close()
	}
	runLoop[events.Message](ctx, "docker", d, defaultLoopConfig())
}

func (d *Docker) Subscribe(ctx context.Context) (<-chan events.Message, <-chan error) {
	// client.Events blocks until dockerd sends the response headers. Bound
	// that phase with rpcTimeout so a hung dockerd cannot stall the loop; on
	// timeout the stream ends with a ctx error and runLoop reconnects. The
	// stream itself must not have a deadline, so the timer is stopped once
	// Events returns. sctx is released when runLoop cancels ctx.
	sctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(rpcTimeout, cancel)
	msgs, errs := d.ctx.DockerCli.Events(sctx, types.EventsOptions{Filters: d.f})
	timer.Stop()
	return msgs, errs
}

// Scan (re)generates collect configs for all existing containers and removes
// configs of containers that are gone.
func (d *Docker) Scan(ctx context.Context) error {
	cctx, cancel := rpcCtx(ctx)
	// All: stopped-but-not-removed containers may still have unshipped log
	// lines, keep their configs until the container is destroyed.
	containers, err := d.ctx.DockerCli.ContainerList(cctx, container.ListOptions{All: true})
	cancel()
	if err != nil {
		return fmt.Errorf("list containers: %w", err)
	}

	live := make(map[string]bool, len(containers))
	for _, c := range containers {
		if c.State == "removing" {
			continue
		}
		live[c.ID] = true
		if err := d.processContainer(ctx, c.ID); err != nil {
			logc.Errorf(ctx, "process container %s failed: %v", c.ID, err)
		}
	}
	return d.ctx.FilebeatPointer.CleanStaleConfigs(live)
}

// processContainer inspects and processes an individual container.
func (d *Docker) processContainer(ctx context.Context, containerID string) error {
	cctx, cancel := rpcCtx(ctx)
	containerJSON, err := d.ctx.DockerCli.ContainerInspect(cctx, containerID)
	cancel()
	if err != nil {
		if client.IsErrNotFound(err) {
			return nil
		}
		return fmt.Errorf("inspect container %s: %w", containerID, err)
	}
	if containerJSON.Config == nil || !Collect(containerJSON.Config.Env, d.ctx.LogPrefix) {
		return nil
	}

	mounts := make([]runtime.Mount, 0, len(containerJSON.Mounts))
	for _, m := range containerJSON.Mounts {
		if m.Source == "" || m.Destination == "" {
			continue
		}
		mounts = append(mounts, runtime.Mount{Source: m.Source, Destination: m.Destination})
	}
	upperDir := ""
	if containerJSON.GraphDriver.Data != nil {
		upperDir = containerJSON.GraphDriver.Data["UpperDir"]
	}
	logEnvs := filterLogEnvs(containerJSON.Config.Env, d.ctx.LogPrefix)
	// containerd image store (Docker 29 default): no GraphDriver data. Only
	// ask containerd when a log path is not on a mount and needs the layer.
	if upperDir == "" && d.moby != nil && needsUpperDir(logEnvs, mounts) {
		upperDir, err = d.moby.Resolve(ctx, containerJSON.Driver, containerJSON.ID)
		if err != nil {
			logc.Errorf(ctx, "resolve writable layer via containerd failed, container=%s snapshotter=%s: %v",
				containerJSON.ID, containerJSON.Driver, err)
		}
	}

	labels := containerJSON.Config.Labels
	fields := CollectFields{
		Id:       containerJSON.ID,
		Env:      logEnvs,
		Labels:   labels,
		LogPath:  stdoutLogPattern(labels),
		Mounts:   mounts,
		UpperDir: upperDir,
	}
	return NewCollectFile(d.ctx, fields)
}

// needsUpperDir reports whether any absolute log path in envs is not
// covered by a mount and therefore lives in the container's writable layer.
func needsUpperDir(envs []string, mounts []runtime.Mount) bool {
	for _, v := range getLogEnvs(envs) {
		if strings.HasPrefix(v, "/") {
			if _, err := runtime.MapPathInContainerToHostPath(v, mounts, ""); err != nil {
				return true
			}
		}
	}
	return false
}

// Handle applies a docker container event.
func (d *Docker) Handle(ctx context.Context, msg events.Message) error {
	containerID := msg.Actor.ID
	if containerID == "" {
		return nil
	}
	switch msg.Action {
	case "start", "restart":
		return d.processContainer(ctx, containerID)
	case "destroy":
		// Only on destroy, not die: removing the input on die stops the
		// harvester before it reaches EOF and drops the last lines, which
		// are usually the crash stack.
		if !Exists(d.ctx, containerID) {
			return nil
		}
		logc.Infof(ctx, "process container destroy event: %s", containerID)
		return DelContainerLogFile(d.ctx, containerID)
	default:
		return nil
	}
}
