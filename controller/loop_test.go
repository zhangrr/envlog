package controller

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeWatcher records the order of calls. state is mutated without a lock by
// both Scan and Handle on purpose: if runLoop ever ran them concurrently,
// `go test -race` would flag it.
type fakeWatcher struct {
	mu   sync.Mutex
	log  []string
	subs []chan int
	errs []chan error

	scanErrs     int32 // fail the first N scans
	inFlight     int32
	maxInFlight  int32
	state        map[int]bool
	onScan       func(n int)
	scanCount    int32
	subscribedCh chan struct{}
}

func newFake() *fakeWatcher {
	return &fakeWatcher{state: map[int]bool{}, subscribedCh: make(chan struct{}, 100)}
}

func (f *fakeWatcher) record(s string) {
	f.mu.Lock()
	f.log = append(f.log, s)
	f.mu.Unlock()
}

func (f *fakeWatcher) Log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.log...)
}

func (f *fakeWatcher) enter() func() {
	n := atomic.AddInt32(&f.inFlight, 1)
	for {
		m := atomic.LoadInt32(&f.maxInFlight)
		if n <= m || atomic.CompareAndSwapInt32(&f.maxInFlight, m, n) {
			break
		}
	}
	return func() { atomic.AddInt32(&f.inFlight, -1) }
}

func (f *fakeWatcher) Subscribe(ctx context.Context) (<-chan int, <-chan error) {
	msgs := make(chan int)
	errs := make(chan error, 1)
	f.mu.Lock()
	f.subs = append(f.subs, msgs)
	f.errs = append(f.errs, errs)
	f.log = append(f.log, "subscribe")
	f.mu.Unlock()
	f.subscribedCh <- struct{}{}
	return msgs, errs
}

func (f *fakeWatcher) Scan(ctx context.Context) error {
	defer f.enter()()
	n := int(atomic.AddInt32(&f.scanCount, 1))
	f.record("scan")
	if f.onScan != nil {
		f.onScan(n)
	}
	time.Sleep(5 * time.Millisecond)
	f.state[-1] = true
	if atomic.AddInt32(&f.scanErrs, -1) >= 0 {
		return errors.New("runtime not ready")
	}
	return nil
}

func (f *fakeWatcher) Handle(ctx context.Context, e int) error {
	defer f.enter()()
	f.record("event")
	f.state[e] = true
	return nil
}

func (f *fakeWatcher) conn(i int) (chan int, chan error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.subs[i], f.errs[i]
}

func testConfig() loopConfig {
	return loopConfig{
		resync:     time.Hour,
		scanRetry:  20 * time.Millisecond,
		minBackoff: 10 * time.Millisecond,
		maxBackoff: 40 * time.Millisecond,
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func countOf(log []string, s string) int {
	n := 0
	for _, l := range log {
		if l == s {
			n++
		}
	}
	return n
}

func startLoop(t *testing.T, f *fakeWatcher, cfg loopConfig) (cancel func()) {
	ctx, c := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runLoop[int](ctx, "fake", f, cfg)
	}()
	return func() {
		c()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("runLoop did not exit after cancel")
		}
	}
}

// Every connection must subscribe before scanning, including reconnects,
// so changes between the scan and the subscription cannot be missed.
func TestRunLoopSubscribesBeforeEveryScan(t *testing.T) {
	f := newFake()
	stop := startLoop(t, f, testConfig())
	defer stop()

	waitFor(t, "first scan", func() bool { return countOf(f.Log(), "scan") == 1 })
	_, errs := f.conn(0)
	errs <- errors.New("stream broken")

	waitFor(t, "rescan after reconnect", func() bool { return countOf(f.Log(), "scan") == 2 })
	got := f.Log()
	want := []string{"subscribe", "scan", "subscribe", "scan"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("call order = %v, want prefix %v", got, want)
		}
	}
}

// A closed msgs channel (containerd style) also triggers a reconnect.
func TestRunLoopReconnectsOnClosedChannel(t *testing.T) {
	f := newFake()
	stop := startLoop(t, f, testConfig())
	defer stop()

	<-f.subscribedCh
	msgs, _ := f.conn(0)
	close(msgs)
	select {
	case <-f.subscribedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("no resubscribe after channel close")
	}
}

// Events sent while a scan is running are applied after it, not dropped,
// and never concurrently with it.
func TestRunLoopSerializesEventsAndScans(t *testing.T) {
	f := newFake()
	cfg := testConfig()
	cfg.resync = 3 * time.Millisecond // resync constantly to overlap with events
	stop := startLoop(t, f, cfg)

	<-f.subscribedCh
	msgs, _ := f.conn(0)
	for i := 0; i < 50; i++ {
		msgs <- i
		time.Sleep(time.Millisecond)
	}
	stop()

	if l := f.Log(); l[0] != "subscribe" || l[1] != "scan" {
		t.Fatalf("initial scan must run right after subscribe, before events: %v", l[:3])
	}
	if m := atomic.LoadInt32(&f.maxInFlight); m != 1 {
		t.Fatalf("max concurrent Scan/Handle = %d, want 1", m)
	}
	if n := countOf(f.Log(), "event"); n != 50 {
		t.Fatalf("handled %d events, want 50", n)
	}
	if countOf(f.Log(), "scan") < 2 {
		t.Fatalf("expected periodic resync scans, log=%v", f.Log())
	}
}

// A failed scan is retried on the same connection without waiting for a
// disconnect.
func TestRunLoopRetriesFailedScan(t *testing.T) {
	f := newFake()
	f.scanErrs = 2
	stop := startLoop(t, f, testConfig())
	defer stop()

	waitFor(t, "third scan", func() bool { return countOf(f.Log(), "scan") >= 3 })
	if n := countOf(f.Log(), "subscribe"); n != 1 {
		t.Fatalf("scan retry should not resubscribe, subscribes=%d", n)
	}
}

// Cancelling ctx stops the loop even while it is backing off.
func TestRunLoopStopsDuringBackoff(t *testing.T) {
	f := newFake()
	cfg := testConfig()
	cfg.minBackoff = time.Hour
	cfg.maxBackoff = time.Hour
	stop := startLoop(t, f, cfg)

	<-f.subscribedCh
	_, errs := f.conn(0)
	errs <- errors.New("broken")
	time.Sleep(20 * time.Millisecond)
	stop() // fails the test if runLoop does not return
}
