package controller

import (
	"context"
	"time"

	"github.com/zeromicro/go-zero/core/logc"
)

const (
	// rpcTimeout bounds every single call to the container runtime, so a
	// hung dockerd/containerd cannot stall the control loop forever.
	rpcTimeout = 10 * time.Second

	defaultResyncInterval = 5 * time.Minute
	scanRetryDelay        = 5 * time.Second
	minBackoff            = time.Second
	maxBackoff            = 30 * time.Second
)

// rpcCtx derives a per-call context with rpcTimeout.
func rpcCtx(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, rpcTimeout)
}

// watcher abstracts one container runtime for runLoop.
type watcher[E any] interface {
	// Subscribe opens an event stream bound to ctx. The stream ends when
	// msgs is closed or errs yields a value (nil included, e.g. closed chan).
	Subscribe(ctx context.Context) (msgs <-chan E, errs <-chan error)
	// Scan reconciles collect configs against all existing containers.
	Scan(ctx context.Context) error
	// Handle applies a single event.
	Handle(ctx context.Context, e E) error
}

type loopConfig struct {
	resync     time.Duration
	scanRetry  time.Duration
	minBackoff time.Duration
	maxBackoff time.Duration
}

func defaultLoopConfig() loopConfig {
	return loopConfig{
		resync:     defaultResyncInterval,
		scanRetry:  scanRetryDelay,
		minBackoff: minBackoff,
		maxBackoff: maxBackoff,
	}
}

// runLoop is the single control loop for a runtime. Events, the full scan
// after every (re)subscribe and the periodic resync all run on this one
// goroutine, so they never race on the config directory.
//
// Order per connection: subscribe first, then scan. Events that happen while
// the scan runs are buffered by the stream and applied after it, so there is
// no window in which a container change is missed.
//
// It returns when ctx is cancelled.
func runLoop[E any](ctx context.Context, name string, w watcher[E], cfg loopConfig) {
	backoff := cfg.minBackoff
	for ctx.Err() == nil {
		subCtx, cancel := context.WithCancel(ctx)
		msgs, errs := w.Subscribe(subCtx)
		logc.Infof(ctx, "%s: watching events", name)

		// Scan synchronously right after subscribing, before any event is
		// read: subscribe -> scan -> buffered events, in that order.
		healthy, next := scanOnce(ctx, name, w, cfg)
		timer := time.NewTimer(next)
		healthy = runConnection(ctx, name, w, cfg, msgs, errs, timer) || healthy
		timer.Stop()
		cancel()

		if ctx.Err() != nil {
			return
		}
		if healthy {
			backoff = cfg.minBackoff
		}
		logc.Errorf(ctx, "%s: event stream closed, reconnecting in %v", name, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > cfg.maxBackoff {
			backoff = cfg.maxBackoff
		}
	}
}

// runConnection serves one subscription until it breaks or ctx is done.
// It reports whether the runtime was reachable during this connection
// (an event arrived or a scan succeeded), which resets the backoff.
func runConnection[E any](ctx context.Context, name string, w watcher[E], cfg loopConfig,
	msgs <-chan E, errs <-chan error, timer *time.Timer) bool {
	healthy := false
	for {
		select {
		case <-ctx.Done():
			return healthy
		case e, ok := <-msgs:
			if !ok {
				return healthy
			}
			healthy = true
			if err := w.Handle(ctx, e); err != nil {
				logc.Errorf(ctx, "%s: handle event failed: %v", name, err)
			}
		case err := <-errs:
			if err != nil && ctx.Err() == nil {
				logc.Errorf(ctx, "%s: event stream error: %v", name, err)
			}
			return healthy
		case <-timer.C:
			ok, next := scanOnce(ctx, name, w, cfg)
			healthy = healthy || ok
			timer.Reset(next)
		}
	}
}

// scanOnce runs a full scan and returns whether it succeeded and when the
// next one is due: scanRetry after a failure, resync after a success.
func scanOnce[E any](ctx context.Context, name string, w watcher[E], cfg loopConfig) (bool, time.Duration) {
	if err := w.Scan(ctx); err != nil {
		if ctx.Err() == nil {
			logc.Errorf(ctx, "%s: scan failed, retry in %v: %v", name, cfg.scanRetry, err)
		}
		return false, cfg.scanRetry
	}
	return true, cfg.resync
}
