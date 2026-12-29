package log

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"text/template"
	"time"

	"envlog/controller"
	"envlog/pkg/ctx"
	"envlog/pkg/provider"

	"github.com/docker/docker/api/types/filters"
	"github.com/zeromicro/go-zero/core/logc"
)

// filebeatStopTimeout must stay below the pod's terminationGracePeriodSeconds
// (30s in deploy/kubernetes/envlog.yaml) so filebeat is not SIGKILLed by
// kubelet while it is still flushing.
const filebeatStopTimeout = 20 * time.Second

// Run starts envlog and blocks until SIGINT/SIGTERM or a fatal error.
func Run(tmplPath, logPrefix, baseDir string) error {
	tmpl, err := loadTemplate(tmplPath)
	if err != nil {
		return err
	}

	p := provider.NewFilebeatPointer(tmpl, baseDir)
	c := ctx.NewContext(baseDir, logPrefix, p)
	return startWorker(c)
}

// templateFuncs are available to the filebeat input template.
var templateFuncs = template.FuncMap{
	// yamlQuote renders s as a double-quoted YAML scalar, so values like
	// "on", "true" or "123" stay strings and ':' or '#' do not break YAML.
	// A JSON string is a valid YAML double-quoted scalar.
	"yamlQuote": func(s string) string {
		b, _ := json.Marshal(s)
		return string(b)
	},
}

// loadTemplate reads and parses the template file.
func loadTemplate(path string) (*template.Template, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return template.New("envlog").Funcs(templateFuncs).Parse(string(data))
}

// startWorker runs filebeat and the runtime controller until shutdown.
func startWorker(c *ctx.Context) error {
	root, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c.Context = root

	if err := c.FilebeatPointer.CleanConfigs(); err != nil {
		return err
	}

	rt, err := newRuntime(c)
	if err != nil {
		return err
	}

	if err := c.FilebeatPointer.Start(); err != nil {
		return err
	}

	ctrlDone := make(chan struct{})
	go func() {
		defer close(ctrlDone)
		rt.Run(root)
	}()

	var runErr error
	select {
	case <-root.Done():
		logc.Infof(context.Background(), "received shutdown signal")
	case err := <-c.FilebeatPointer.Failed():
		runErr = fmt.Errorf("filebeat supervisor gave up: %w", err)
		stop()
	}

	// Configs are written atomically, so there is no need to wait for the
	// controller before stopping filebeat; wait briefly only for clean logs.
	c.FilebeatPointer.Stop(filebeatStopTimeout)
	select {
	case <-ctrlDone:
	case <-time.After(time.Second):
	}

	logc.Infof(context.Background(), "envlog stopped")
	return runErr
}

// newRuntime builds the controller for RUNTIME_TYPE.
func newRuntime(c *ctx.Context) (controller.InterRuntime, error) {
	switch rt := os.Getenv("RUNTIME_TYPE"); rt {
	case "docker":
		filter := filters.NewArgs()
		filter.Add("type", "container")
		return controller.NewDockerInterface(c, filter), nil
	case "containerd":
		return controller.NewContainerInterface(c), nil
	default:
		return nil, fmt.Errorf("unsupported RUNTIME_TYPE %q, want docker or containerd", rt)
	}
}
