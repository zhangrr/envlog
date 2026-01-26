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
	"io"
	"strings"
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

	containers, err := c.ctx.ContainerdCli.Containers(containerCtx)
	if err != nil {
		logc.Errorf(context.Background(), fmt.Sprintf("get containers failed, %s", err.Error()))
		return err
	}

	for _, container := range containers {
		if err := c.processContainer(containerCtx, container); err != nil {
			logc.Errorf(context.Background(), "process container failed: %v", err)
		}
	}

	return nil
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
	msgs, errs := c.ctx.ContainerdCli.EventService().Subscribe(containerCtx, "")

	go func() {
		defer logc.Info(context.Background(), "finish to watch containerd event")
		logc.Infof(context.Background(), "begin to watch containerd event")

		for {
			select {
			case msg := <-msgs:
				if err := c.processEvent(ctx, containerCtx, msg); err != nil {
					logc.Errorf(context.Background(), "process event failed: %v", err)
				}
			case err := <-errs:
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					return
				}
				logc.Errorf(context.Background(), "event subscription error: %v", err)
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
