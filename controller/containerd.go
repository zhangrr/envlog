package controller

import (
	"context"
	"fmt"
	"github.com/containerd/containerd"
	apiEvents "github.com/containerd/containerd/api/events"
	"github.com/containerd/containerd/containers"
	"github.com/containerd/containerd/errdefs"
	"github.com/containerd/containerd/events"
	"github.com/containerd/containerd/namespaces"
	typeurl "github.com/containerd/typeurl/v2"
	"github.com/zeromicro/go-zero/core/logc"
	"strings"
	"time"
	"envlog/pkg/ctx"
	"envlog/pkg/runtime"
)

type Containerd struct {
	ctx *ctx.Context
}

func NewContainerInterface(ctx *ctx.Context) InterRuntime {
	return &Containerd{
		ctx: ctx,
	}
}

func (c *Containerd) ProcessContainers() error {
	c.ctx.Lock()
	defer c.ctx.Unlock()

	containerCtx := namespaces.WithNamespace(c.ctx.Context, "k8s.io")
	c.watchEvent(c.ctx, containerCtx)

	return c.scanContainers(containerCtx)
}

// scanContainers (re)generates collect configs for all existing containers.
// Used at startup and after an event-stream reconnect, so containers created
// while the subscription was down are not missed.
func (c *Containerd) scanContainers(containerCtx context.Context) error {
	containers, err := c.ctx.ContainerdCli.Containers(containerCtx)
	if err != nil {
		logc.Errorf(context.Background(), fmt.Sprintf("get containers failed, %s", err.Error()))
		return err
	}

	live := make(map[string]bool, len(containers))
	for _, container := range containers {
		live[container.ID()] = true
		if err := c.processContainer(containerCtx, container); err != nil {
			logc.Errorf(context.Background(), "process container failed: %v", err)
		}
	}

	return c.ctx.FilebeatPointer.CleanStaleConfigs(live)
}

func (c *Containerd) processContainer(containerCtx context.Context, container containerd.Container) error {
	meta, err := container.Info(containerCtx)
	if err != nil {
		return fmt.Errorf("get container meta info failed: %s", err.Error())
	}

	spec, err := container.Spec(containerCtx)
	if err != nil {
		return fmt.Errorf("get container spec failed: %s", err.Error())
	}

	upperDir, err := runtime.GetContainerdUpperDir(containerCtx, c.ctx.ContainerdCli, meta.Snapshotter, meta.SnapshotKey)
	if err != nil {
		logc.Errorf(context.Background(), fmt.Sprintf("GetContainerdUpperDir failed, container=%s err=%v", meta.ID, err))
	}
	mounts := make([]runtime.Mount, 0, len(spec.Mounts))
	for _, m := range spec.Mounts {
		if m.Source == "" || m.Destination == "" {
			continue
		}
		mounts = append(mounts, runtime.Mount{Source: m.Source, Destination: m.Destination})
	}

	return processCollectFile(c.ctx, spec.Process.Env, meta, mounts, upperDir)
}

func (c *Containerd) watchEvent(ctx *ctx.Context, containerCtx context.Context) {
	go func() {
		backoff := time.Second
		for {
			msgs, errs := c.ctx.ContainerdCli.EventService().Subscribe(containerCtx, "")
			logc.Infof(context.Background(), "begin to watch containerd event")

		loop:
			for {
				select {
				case msg, ok := <-msgs:
					if !ok {
						break loop
					}
					backoff = time.Second
					if err := c.processEvent(ctx, containerCtx, msg); err != nil {
						logc.Errorf(context.Background(), "process event failed: %v", err)
					}
				case err := <-errs:
					if err != nil {
						logc.Errorf(context.Background(), "event subscription error: %v", err)
					}
					break loop
				}
			}

			// Subscription dropped (containerd restart, socket hiccup...).
			// Reconnect with backoff, then rescan so containers created
			// while we were disconnected still get collect configs.
			logc.Errorf(context.Background(), "containerd event stream closed, reconnecting in %v", backoff)
			time.Sleep(backoff)
			if backoff < 30*time.Second {
				backoff *= 2
			}
			if err := c.scanContainers(containerCtx); err != nil {
				logc.Errorf(context.Background(), "rescan after reconnect failed: %v", err)
			}
		}
	}()
}

func (c *Containerd) processEvent(ctx *ctx.Context, containerCtx context.Context, msg *events.Envelope) error {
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
		if containerId == "" || Exists(ctx, containerId) {
			return nil
		}

		container, err := ctx.ContainerdCli.LoadContainer(containerCtx, containerId)
		if err != nil {
			if errdefs.IsNotFound(err) {
				return nil
			}
			return err
		}
		return c.processContainer(containerCtx, container)

	case *apiEvents.ContainerDelete:
		containerId := strings.TrimSpace(e.GetID())
		if containerId == "" {
			return nil
		}
		if !Exists(ctx, containerId) {
			return nil
		}
		logc.Infof(context.Background(), "Process container destroy event: %s", containerId)
		return DelContainerLogFile(ctx, containerId)

	default:
		return nil
	}
}

func processCollectFile(c *ctx.Context, envs []string, meta containers.Container, mounts []runtime.Mount, upperDir string) error {
	// 符合条件的 Env
	var logEnvs []string
	prefix := c.LogPrefix + "_"
	for _, envVar := range envs {
		// LogPrefix: aliyun_logs_tencent-prod-hermione=stdout ,envVar: aliyun_logs
		if strings.HasPrefix(envVar, prefix) {
			logEnvs = append(logEnvs, envVar)
		}
	}

	fields := CollectFields{
		Id:       meta.ID,
		Env:      logEnvs,
		Labels:   meta.Labels,
		LogPath:  fmt.Sprintf("%s_%s_%s-*.log", meta.Labels[runtime.KubernetesPodName], meta.Labels[runtime.KubernetesContainerNamespace], meta.Labels[runtime.KubernetesContainerName]),
		Mounts:   mounts,
		UpperDir: upperDir,
	}
	return NewCollectFile(c, fields)
}
