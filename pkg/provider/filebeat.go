package provider

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"text/template"
	"time"

	logtypes "envlog/log/config"

	"github.com/zeromicro/go-zero/core/logc"
)

const (
	restartMinBackoff = time.Second
	restartMaxBackoff = 30 * time.Second
	// A filebeat that stayed up this long is considered healthy and the
	// restart backoff is reset.
	restartResetAfter = time.Minute
)

var errStopping = errors.New("filebeat supervisor is stopping")

// FilebeatPointer Filebeat 插件：渲染/写入采集配置，并守护 filebeat 进程。
type FilebeatPointer struct {
	Name    string
	Tmpl    *template.Template
	BaseDir string
	// ConfDir is the inputs.d directory filebeat reloads configs from.
	ConfDir string
	// Command is the filebeat command line; overridable for tests.
	Command []string

	mu       sync.Mutex
	cmd      *exec.Cmd
	stopping bool
	stopOnce sync.Once
	stopCh   chan struct{}
	done     chan struct{}
	failed   chan error
}

func NewFilebeatPointer(tmpl *template.Template, baseDir string) *FilebeatPointer {
	return &FilebeatPointer{
		Name:    "Filebeat",
		Tmpl:    tmpl,
		BaseDir: baseDir,
		ConfDir: FilebeatConfDir,
		Command: []string{FilebeatExecCmd, "-c", FilebeatConfFile},
	}
}

// Start launches filebeat and a supervisor goroutine that restarts it with
// backoff if it exits. If a restart cannot even be spawned, the error is
// delivered on Failed() so the caller can exit and let kubelet restart us,
// instead of running on silently with no collector.
func (f *FilebeatPointer) Start() error {
	f.mu.Lock()
	if f.done != nil {
		f.mu.Unlock()
		return fmt.Errorf("filebeat already started")
	}
	f.stopCh = make(chan struct{})
	f.done = make(chan struct{})
	f.failed = make(chan error, 1)
	f.mu.Unlock()

	cmd, err := f.spawn()
	if err != nil {
		close(f.done)
		return err
	}
	go f.supervise(cmd)
	return nil
}

// Failed yields an error if the supervisor gave up restarting filebeat.
func (f *FilebeatPointer) Failed() <-chan error {
	return f.failed
}

func (f *FilebeatPointer) spawn() (*exec.Cmd, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopping {
		return nil, errStopping
	}
	cmd := exec.Command(f.Command[0], f.Command[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start filebeat: %w", err)
	}
	f.cmd = cmd
	logc.Infof(context.Background(), "filebeat started, pid: %d", cmd.Process.Pid)
	return cmd, nil
}

func (f *FilebeatPointer) isStopping() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stopping
}

func (f *FilebeatPointer) supervise(cmd *exec.Cmd) {
	defer close(f.done)
	backoff := restartMinBackoff
	for {
		startedAt := time.Now()
		waitErr := cmd.Wait()
		if f.isStopping() {
			logc.Infof(context.Background(), "filebeat stopped: %v", waitErr)
			return
		}
		logc.Errorf(context.Background(), "filebeat exited unexpectedly: %v", waitErr)

		if time.Since(startedAt) >= restartResetAfter {
			backoff = restartMinBackoff
		}
		logc.Infof(context.Background(), "restarting filebeat in %v", backoff)
		select {
		case <-f.stopCh:
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > restartMaxBackoff {
			backoff = restartMaxBackoff
		}

		next, err := f.spawn()
		if err != nil {
			if !errors.Is(err, errStopping) {
				f.failed <- err
			}
			return
		}
		cmd = next
	}
}

// Stop sends SIGTERM to filebeat so it can flush in-flight events and the
// registry, waits up to timeout, then SIGKILLs it. No restarts happen after
// Stop is called.
func (f *FilebeatPointer) Stop(timeout time.Duration) {
	f.mu.Lock()
	f.stopping = true
	cmd := f.cmd
	done := f.done
	f.mu.Unlock()
	if done == nil {
		return
	}
	f.stopOnce.Do(func() { close(f.stopCh) })

	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
	}
	select {
	case <-done:
		return
	case <-time.After(timeout):
	}

	logc.Errorf(context.Background(), "filebeat did not exit within %v, killing", timeout)
	f.mu.Lock()
	cmd = f.cmd
	f.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

// RenderLogConfig 生成日志采集配置文件
func (f *FilebeatPointer) RenderLogConfig(containerId string, container map[string]string, configList []logtypes.LogConfig) (string, error) {
	var buf bytes.Buffer
	m := map[string]interface{}{
		"containerId": containerId,
		"configList":  configList,
		"container":   container,
		"output":      "FILEBEAT_OUTPUT",
	}
	if err := f.Tmpl.Execute(&buf, m); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// ConfigExists reports whether a collect config exists for the container.
func (f *FilebeatPointer) ConfigExists(id string) bool {
	_, err := os.Stat(f.GetConfPath(id))
	return err == nil
}

// RemoveConfig deletes a container's collect config. Missing is not an error.
func (f *FilebeatPointer) RemoveConfig(id string) error {
	if err := os.Remove(f.GetConfPath(id)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// WriteConfig atomically writes a container's collect config and reports
// whether the file changed. Identical content is not rewritten, so periodic
// resyncs do not make filebeat reload inputs.
func (f *FilebeatPointer) WriteConfig(id string, data []byte) (bool, error) {
	path := f.GetConfPath(id)
	if old, err := os.ReadFile(path); err == nil && bytes.Equal(old, data) {
		return false, nil
	}
	if err := writeFileAtomic(path, data, 0o644); err != nil {
		return false, err
	}
	return true, nil
}

// writeFileAtomic writes to a temp file in the same directory and renames it
// over path, so a reader (filebeat config reload) never sees a partial file.
// The temp name ends in ".tmp<random>" and does not match filebeat's *.yml
// glob.
func writeFileAtomic(path string, data []byte, perm os.FileMode) (err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	if _, err = tmp.Write(data); err != nil {
		return err
	}
	if err = tmp.Chmod(perm); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	// Best effort: persist the rename itself.
	if d, derr := os.Open(dir); derr == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// CleanStaleConfigs removes collect configs whose container no longer
// exists. live holds the IDs of currently existing containers. It keeps going
// on individual failures and returns the first error.
func (f *FilebeatPointer) CleanStaleConfigs(live map[string]bool) error {
	confDir := f.GetConfHome()
	entries, err := os.ReadDir(confDir)
	if err != nil {
		return err
	}
	var firstErr error
	for _, e := range entries {
		if !e.Type().IsRegular() || !strings.HasSuffix(e.Name(), ".yml") {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".yml")
		if live[id] {
			continue
		}
		logc.Infof(context.Background(), "removing stale log config %s", e.Name())
		if err := os.Remove(filepath.Join(confDir, e.Name())); err != nil && !os.IsNotExist(err) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// CleanConfigs 清理旧配置（含上次进程遗留的临时文件）
func (f *FilebeatPointer) CleanConfigs() error {
	confDir := f.GetConfHome()
	entries, err := os.ReadDir(confDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		if err := os.Remove(filepath.Join(confDir, e.Name())); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}
