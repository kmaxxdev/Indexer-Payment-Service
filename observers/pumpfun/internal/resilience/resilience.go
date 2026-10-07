// Package resilience makes the service NONSTOP: it never lets a dependency
// failure, a bad/misconfigured URL, or a panic terminate the process. Coolify's
// restart policy is now a fixed retry COUNT (not time-based), so a crash-exit can
// permanently stop the container — instead we stay alive, log, and retry forever.
//
// Primitives:
//   - ConnectForever: block until a dependency connects, retrying every Interval.
//   - DoForever:      block until an idempotent startup step succeeds.
//   - Supervise:      run a long-lived loop, recovering panics and restarting it.
//   - SafeGo:         run a fire-and-forget goroutine with panic recovery.
//   - Recover:        deferred panic recovery for an inline goroutine/loop.
//
// Every helper honors ctx: a cancelled ctx (SIGTERM) ends the retry/restart loop
// so graceful shutdown still works.
package resilience

import (
	"context"
	"fmt"
	"runtime/debug"
	"time"

	"go.uber.org/zap"
)

// Interval is the fixed retry/reconnect/restart delay ("~10s" per the ops brief).
const Interval = 10 * time.Second

// ConnectForever calls connect until it returns a nil error or ctx is cancelled.
// On failure it logs and waits Interval, forever. Returns (result, true) once
// connected, or (zero, false) if ctx was cancelled first.
func ConnectForever[T any](ctx context.Context, log *zap.Logger, name string, connect func(context.Context) (T, error)) (T, bool) {
	var zero T
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return zero, false
		}
		res, err := connect(ctx)
		if err == nil {
			if attempt > 1 {
				log.Info("✅  Dependency connected after retries",
					zap.String("dependency", name), zap.Int("attempts", attempt))
			}
			return res, true
		}
		log.Error("Dependency unavailable — staying up and retrying",
			zap.String("dependency", name), zap.Int("attempt", attempt),
			zap.Duration("retry_in", Interval), zap.Error(err))
		if !Sleep(ctx, Interval) {
			return zero, false
		}
	}
}

// DoForever runs fn until it returns nil or ctx is cancelled, retrying every
// Interval on error. For idempotent startup steps (create consumer group, load a
// snapshot). Returns true on success, false if ctx was cancelled first.
func DoForever(ctx context.Context, log *zap.Logger, name string, fn func(context.Context) error) bool {
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		if err := fn(ctx); err == nil {
			if attempt > 1 {
				log.Info("✅  Startup step succeeded after retries",
					zap.String("step", name), zap.Int("attempts", attempt))
			}
			return true
		} else {
			log.Error("Startup step failed — staying up and retrying",
				zap.String("step", name), zap.Int("attempt", attempt),
				zap.Duration("retry_in", Interval), zap.Error(err))
		}
		if !Sleep(ctx, Interval) {
			return false
		}
	}
}

// Supervise runs fn in a background goroutine, recovering panics and restarting
// it every Interval until ctx is cancelled. Use for long-lived loops (servers,
// hubs, consumers, listeners) that must never take the process down. A clean
// return (fn exits without ctx cancellation) is also treated as restartable.
func Supervise(ctx context.Context, log *zap.Logger, name string, fn func(context.Context) error) {
	go func() {
		for {
			if ctx.Err() != nil {
				return
			}
			err := guard(log, name, ctx, fn)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				log.Error("Supervised task exited — restarting",
					zap.String("task", name), zap.Duration("restart_in", Interval), zap.Error(err))
			} else {
				log.Warn("Supervised task returned unexpectedly — restarting",
					zap.String("task", name), zap.Duration("restart_in", Interval))
			}
			if !Sleep(ctx, Interval) {
				return
			}
		}
	}()
}

// SafeGo runs fn once in a goroutine with panic recovery — for fire-and-forget
// work that must not crash the process if it panics (nil deref, index range).
func SafeGo(log *zap.Logger, name string, fn func()) {
	go func() {
		defer Recover(log, name)
		fn()
	}()
}

// Recover is a deferred panic guard for inline goroutines and per-message loop
// bodies: `defer resilience.Recover(log, "readLoop")`. It logs the panic + stack
// and swallows it so the surrounding goroutine (or, for a per-iteration defer,
// the loop) does not crash the process.
func Recover(log *zap.Logger, name string) {
	if r := recover(); r != nil {
		log.Error("Recovered from panic",
			zap.String("where", name), zap.Any("panic", r),
			zap.ByteString("stack", debug.Stack()))
	}
}

// guard runs fn and converts a panic into an error so Supervise can restart it.
func guard(log *zap.Logger, name string, ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Error("Recovered from panic in supervised task",
				zap.String("task", name), zap.Any("panic", r),
				zap.ByteString("stack", debug.Stack()))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return fn(ctx)
}

// Sleep waits for d or until ctx is cancelled. Returns false if ctx was
// cancelled (so callers can stop their retry loop), true if the timer elapsed.
func Sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
