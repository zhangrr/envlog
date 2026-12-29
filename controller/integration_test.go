//go:build integration

// Integration tests against the real dockerd / containerd on this host.
//
//	go test -tags integration -race -count=1 -v ./controller/
//
// A byte-level unix socket proxy sits between envlog and the runtime so the
// tests can cut connections (reconnect + full rescan) and make the runtime
// hang (RPC timeout). Containerd tests use their own namespace; docker tests
// only touch containers labelled envlog-it=1.
package controller

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"text/template"
	"time"

	"envlog/pkg/ctx"
	"envlog/pkg/provider"
	"envlog/pkg/runtime"

	"github.com/containerd/containerd"
	"github.com/containerd/containerd/events"
	"github.com/containerd/containerd/namespaces"
	"github.com/containerd/containerd/oci"
	"github.com/docker/docker/api/types/container"
	dockerevents "github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
)

const (
	dockerSock     = "/var/run/docker.sock"
	containerdSock = "/run/containerd/containerd.sock"
	testImage      = "redis:alpine"
	itLabel        = "envlog-it=1"
)

// ---- socket proxy ----

type proxyMode int

const (
	modeForward proxyMode = iota
	modeDrop              // accept and close immediately: runtime down
	modeHang              // accept and never answer: runtime hung
)

type sockProxy struct {
	t      *testing.T
	target string
	ln     net.Listener
	path   string

	mu    sync.Mutex
	mode  proxyMode
	conns map[net.Conn]struct{}
}

func newSockProxy(t *testing.T, target string) *sockProxy {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rt.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	p := &sockProxy{t: t, target: target, ln: ln, path: path, conns: map[net.Conn]struct{}{}}
	go p.serve()
	t.Cleanup(func() { ln.Close(); p.breakAll() })
	return p
}

func (p *sockProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *sockProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		mode := p.mode
		p.mu.Unlock()
		switch mode {
		case modeDrop:
			c.Close()
		case modeHang:
			p.track(c)
		case modeForward:
			up, err := net.Dial("unix", p.target)
			if err != nil {
				c.Close()
				continue
			}
			p.track(c)
			p.track(up)
			go func() { io.Copy(up, c); up.Close(); c.Close() }()
			go func() { io.Copy(c, up); up.Close(); c.Close() }()
		}
	}
}

func (p *sockProxy) setMode(m proxyMode) {
	p.mu.Lock()
	p.mode = m
	p.mu.Unlock()
}

// breakAll closes every open connection (both directions).
func (p *sockProxy) breakAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
}

// ---- helpers ----

// recWatcher records Scan results so tests can assert on them.
type recWatcher[E any] struct {
	watcher[E]
	mu    sync.Mutex
	scans []error
}

func (r *recWatcher[E]) Scan(ctx context.Context) error {
	err := r.watcher.Scan(ctx)
	r.mu.Lock()
	r.scans = append(r.scans, err)
	r.mu.Unlock()
	return err
}

func (r *recWatcher[E]) scanCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.scans)
}

func (r *recWatcher[E]) scansSince(n int) []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.scans[n:]...)
}

// isDeadline: docker client v23 does not always wrap ctx errors with %w.
func isDeadline(err error) bool {
	return err != nil && (errors.Is(err, context.DeadlineExceeded) ||
		strings.Contains(err.Error(), "deadline exceeded") || strings.Contains(err.Error(), "DeadlineExceeded"))
}

func waitUntil(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, what)
}

func newTestPointer(t *testing.T) *provider.FilebeatPointer {
	t.Helper()
	tmpl := template.Must(template.New("t").Funcs(template.FuncMap{
		"yamlQuote": func(s string) string { return `"` + s + `"` },
	}).Parse("id: {{.containerId}}\n{{range .configList}}- {{.Name}} {{index .Paths 0}}\n{{end}}"))
	p := provider.NewFilebeatPointer(tmpl, "/var/log/containers")
	p.ConfDir = t.TempDir()
	return p
}

func hasConf(p *provider.FilebeatPointer, id string) func() bool {
	return func() bool { return p.ConfigExists(id) }
}

func noConf(p *provider.FilebeatPointer, id string) func() bool {
	return func() bool { return !p.ConfigExists(id) }
}

func testLoopConfig() loopConfig {
	return loopConfig{
		// Long resync: anything picked up quickly must come from events or
		// from the rescan after a reconnect.
		resync:     time.Hour,
		scanRetry:  500 * time.Millisecond,
		minBackoff: 100 * time.Millisecond,
		maxBackoff: time.Second,
	}
}

// startLoop runs runLoop in the background and returns a stop func that
// cancels it and asserts it exits within limit.
func startITLoop[E any](t *testing.T, parent context.Context, w watcher[E]) (stop func(limit time.Duration)) {
	c, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runLoop[E](c, "it", w, testLoopConfig())
	}()
	stopped := false
	stop = func(limit time.Duration) {
		if stopped {
			return
		}
		stopped = true
		start := time.Now()
		cancel()
		select {
		case <-done:
			t.Logf("runLoop exited %v after cancel", time.Since(start))
		case <-time.After(limit):
			t.Fatalf("runLoop did not exit within %v after cancel", limit)
		}
	}
	t.Cleanup(func() { stop(15 * time.Second) })
	return stop
}

// ---- docker ----

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func dockerRun(t *testing.T, name string) string {
	t.Helper()
	return docker(t, "run", "-d", "--name", name, "--label", itLabel,
		"-e", "envlog_app=stdout", "--entrypoint", "sleep", testImage, "600")
}

func cleanupDocker(t *testing.T) {
	out, _ := exec.Command("docker", "ps", "-aq", "--filter", "label="+itLabel).Output()
	ids := strings.Fields(string(out))
	if len(ids) > 0 {
		_ = exec.Command("docker", append([]string{"rm", "-f"}, ids...)...).Run()
	}
}

func requireSock(t *testing.T, path string) {
	if _, err := os.Stat(path); err != nil {
		t.Skipf("%s not available: %v", path, err)
	}
}

func TestIntegrationDocker(t *testing.T) {
	requireSock(t, dockerSock)
	cleanupDocker(t)
	t.Cleanup(func() { cleanupDocker(t) })

	px := newSockProxy(t, dockerSock)
	// Same options as runtime.NewDockerClient, pointed at the proxy.
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithHost("unix://"+px.path), client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	p := newTestPointer(t)
	c := &ctx.Context{Context: context.Background(), FilebeatPointer: p, LogPrefix: "envlog",
		BaseDir: "/var/log/containers", DockerCli: cli}
	f := filters.NewArgs()
	f.Add("type", "container")
	w := &recWatcher[dockerevents.Message]{watcher: &Docker{ctx: c, f: f}}

	// Existing container + a stale config from a previous run.
	c1 := dockerRun(t, "envlog-it-1")
	stale := filepath.Join(p.ConfDir, "deadbeef.yml")
	if err := os.WriteFile(stale, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	stop := startITLoop[dockerevents.Message](t, context.Background(), w)

	t.Run("initial scan", func(t *testing.T) {
		waitUntil(t, "c1 config from initial scan", 10*time.Second, hasConf(p, c1))
		waitUntil(t, "stale config removed", 5*time.Second, func() bool { _, err := os.Stat(stale); return os.IsNotExist(err) })
	})

	var c2 string
	t.Run("start event", func(t *testing.T) {
		c2 = dockerRun(t, "envlog-it-2")
		waitUntil(t, "c2 config from start event", 5*time.Second, hasConf(p, c2))
	})

	t.Run("stop keeps config, rm deletes it", func(t *testing.T) {
		docker(t, "stop", "-t", "0", c2)
		time.Sleep(time.Second)
		if !p.ConfigExists(c2) {
			t.Fatal("config removed on die/stop; should stay until destroy")
		}
		docker(t, "rm", c2)
		waitUntil(t, "c2 config removed on destroy", 5*time.Second, noConf(p, c2))
	})

	t.Run("reconnect and full rescan after outage", func(t *testing.T) {
		before := w.scanCount()
		px.setMode(modeDrop)
		px.breakAll()

		// Changes during the outage: events are lost, only the rescan
		// after reconnect can catch them.
		c3 := dockerRun(t, "envlog-it-3")
		docker(t, "rm", "-f", c1)
		time.Sleep(1500 * time.Millisecond)
		if p.ConfigExists(c3) {
			t.Fatal("c3 config appeared while runtime was unreachable")
		}

		px.setMode(modeForward)
		waitUntil(t, "c3 config after reconnect", 10*time.Second, hasConf(p, c3))
		waitUntil(t, "c1 config removed after reconnect", 10*time.Second, noConf(p, c1))

		// And events work again on the new subscription.
		c4 := dockerRun(t, "envlog-it-4")
		waitUntil(t, "c4 config from event after reconnect", 5*time.Second, hasConf(p, c4))
		t.Logf("scans during outage+recovery: %v", w.scansSince(before))
	})

	t.Run("hung runtime: scan times out, cancel exits promptly", func(t *testing.T) {
		before := w.scanCount()
		px.setMode(modeHang)
		px.breakAll()
		defer func() { t.Logf("scans since hang: %q", w.scansSince(before)) }()

		start := time.Now()
		// Subscribe (bounded by rpcTimeout) then Scan (rpcTimeout).
		waitUntil(t, "a scan to fail with deadline exceeded", 2*rpcTimeout+5*time.Second, func() bool {
			for _, err := range w.scansSince(before) {
				if isDeadline(err) {
					return true
				}
			}
			return false
		})
		took := time.Since(start)
		t.Logf("hung scan failed after %v", took)
		if took < rpcTimeout-time.Second {
			t.Fatalf("scan failed after %v, expected ~rpcTimeout (%v): %v", took, rpcTimeout, w.scansSince(before))
		}
		// Cancel while a scan is (likely) stuck on the hung socket.
		stop(2 * time.Second)
	})
}

// ---- containerd ----

// The first request happening while dockerd is down must not pin the API
// version to the 1.24 fallback (the daemon may reject it once back).
func TestIntegrationDockerNegotiateAfterOutage(t *testing.T) {
	requireSock(t, dockerSock)
	px := newSockProxy(t, dockerSock)
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithHost("unix://"+px.path), client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	px.setMode(modeDrop)
	cctx, cancel := rpcCtx(context.Background())
	_, err = cli.ContainerList(cctx, container.ListOptions{})
	cancel()
	if err == nil {
		t.Fatal("expected error while daemon unreachable")
	}

	px.setMode(modeForward)
	cctx, cancel = rpcCtx(context.Background())
	defer cancel()
	if _, err := cli.ContainerList(cctx, container.ListOptions{}); err != nil {
		t.Fatalf("after daemon is back (client version %s): %v", cli.ClientVersion(), err)
	}
	t.Logf("negotiated API version %s", cli.ClientVersion())
}

func TestIntegrationContainerd(t *testing.T) {
	requireSock(t, containerdSock)

	const ns = "envlog-it"
	nsCtx := namespaces.WithNamespace(context.Background(), ns)

	direct, err := containerd.New(containerdSock)
	if err != nil {
		t.Fatal(err)
	}
	created := map[string]bool{}
	create := func(id string) {
		t.Helper()
		_, err := direct.NewContainer(nsCtx, id,
			containerd.WithNewSpec(oci.WithEnv([]string{"envlog_app=stdout"})))
		if err != nil {
			t.Fatal(err)
		}
		created[id] = true
	}
	del := func(id string) {
		t.Helper()
		ctr, err := direct.LoadContainer(nsCtx, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := ctr.Delete(nsCtx); err != nil {
			t.Fatal(err)
		}
		delete(created, id)
	}
	t.Cleanup(func() {
		for id := range created {
			if ctr, err := direct.LoadContainer(nsCtx, id); err == nil {
				_ = ctr.Delete(nsCtx)
			}
		}
		_ = direct.NamespaceService().Delete(context.Background(), ns)
		direct.Close()
	})

	px := newSockProxy(t, containerdSock)
	cli, err := containerd.New(px.path)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	p := newTestPointer(t)
	c := &ctx.Context{Context: context.Background(), FilebeatPointer: p, LogPrefix: "envlog",
		BaseDir: "/var/log/containers", ContainerdCli: cli}
	w := &recWatcher[*events.Envelope]{watcher: &Containerd{ctx: c}}

	create("it-c1")
	stop := startITLoop[*events.Envelope](t, nsCtx, w)

	t.Run("initial scan", func(t *testing.T) {
		waitUntil(t, "c1 config from initial scan", 10*time.Second, hasConf(p, "it-c1"))
	})
	t.Run("create/delete events", func(t *testing.T) {
		create("it-c2")
		waitUntil(t, "c2 config from create event", 5*time.Second, hasConf(p, "it-c2"))
		del("it-c2")
		waitUntil(t, "c2 config removed on delete event", 5*time.Second, noConf(p, "it-c2"))
	})
	t.Run("reconnect and full rescan after outage", func(t *testing.T) {
		px.setMode(modeDrop)
		px.breakAll()
		create("it-c3")
		del("it-c1")
		time.Sleep(1500 * time.Millisecond)
		if p.ConfigExists("it-c3") {
			t.Fatal("c3 config appeared while runtime was unreachable")
		}
		px.setMode(modeForward)
		waitUntil(t, "c3 config after reconnect", 15*time.Second, hasConf(p, "it-c3"))
		waitUntil(t, "c1 config removed after reconnect", 15*time.Second, noConf(p, "it-c1"))
		create("it-c4")
		waitUntil(t, "c4 config from event after reconnect", 5*time.Second, hasConf(p, "it-c4"))
	})
	t.Run("hung runtime: scan times out, cancel exits promptly", func(t *testing.T) {
		before := w.scanCount()
		px.setMode(modeHang)
		px.breakAll()
		defer func() { t.Logf("scans since hang: %q", w.scansSince(before)) }()
		start := time.Now()
		// gRPC fails the handshake on a silent socket by itself; the point
		// is that scans keep returning instead of blocking the loop.
		waitUntil(t, "a scan to fail", rpcTimeout+5*time.Second, func() bool {
			for _, err := range w.scansSince(before) {
				if err != nil {
					return true
				}
			}
			return false
		})
		t.Logf("hung scan failed after %v: %v", time.Since(start), w.scansSince(before))
		stop(2 * time.Second)
	})
}

// Docker 29 with the containerd image store has no GraphDriver.UpperDir; a
// log file in the container's own filesystem must still map to a host path.
func TestIntegrationDockerWritableLayerLog(t *testing.T) {
	requireSock(t, dockerSock)
	requireSock(t, containerdSock)
	cleanupDocker(t)
	t.Cleanup(func() { cleanupDocker(t) })

	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	id := docker(t, "run", "-d", "--name", "envlog-it-layer", "--label", itLabel,
		"-e", "envlog_app=/var/applog/app.log", "--entrypoint", "sh", testImage,
		"-c", "mkdir -p /var/applog && echo envlog-layer-probe > /var/applog/app.log && sleep 600")
	time.Sleep(500 * time.Millisecond)

	insp, err := cli.ContainerInspect(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Driver=%q GraphDriver.Data=%v", insp.Driver, insp.GraphDriver.Data)

	p := newTestPointer(t)
	c := &ctx.Context{Context: context.Background(), FilebeatPointer: p, LogPrefix: "envlog",
		BaseDir: "/var/log/containers", DockerCli: cli}
	moby := &runtime.MobyUpperDir{Namespace: runtime.DefaultMobyNamespace, SockPath: containerdSock}
	defer moby.Close()
	d := &Docker{ctx: c, moby: moby}

	if err := d.processContainer(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	conf, err := os.ReadFile(p.GetConfPath(id))
	if err != nil {
		t.Fatalf("no config written: %v", err)
	}
	t.Logf("config:\n%s", conf)

	var hostPath string
	for _, line := range strings.Split(string(conf), "\n") {
		if f := strings.Fields(line); len(f) == 3 && f[0] == "-" && f[1] == "app" {
			hostPath = f[2]
		}
	}
	if hostPath == "" || !strings.HasSuffix(hostPath, "/var/applog/app.log") {
		t.Fatalf("unexpected host path %q", hostPath)
	}
	data, err := os.ReadFile(hostPath)
	if err != nil || strings.TrimSpace(string(data)) != "envlog-layer-probe" {
		t.Fatalf("host path %s does not hold the container's file: %q %v", hostPath, data, err)
	}
}
