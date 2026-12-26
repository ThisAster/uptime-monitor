package monitor

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// WorkStore leases due monitors and atomically persists results and events.
type WorkStore interface {
	ClaimMonitor(context.Context) (Monitor, bool, error)
	SaveResult(context.Context, Monitor, Result) error
}

// Probe performs one synchronous check.
type Probe interface {
	Check(context.Context, Monitor) (Result, error)
}

// Runner owns a fixed worker pool. All goroutines stop before Run returns.
type Runner struct {
	store        WorkStore
	probe        Probe
	workers      int
	logger       *slog.Logger
	Checks       atomic.Int64
	Failures     atomic.Int64
	LatencyNanos atomic.Int64
	LastPoll     atomic.Int64
}

// NewRunner creates a bounded check runner.
func NewRunner(store WorkStore, probe Probe, workers int, logger *slog.Logger) *Runner {
	return &Runner{store: store, probe: probe, workers: workers, logger: logger}
}

// Run blocks until cancellation and joins all workers.
func (r *Runner) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range r.workers {
		wg.Go(func() { r.work(ctx) })
	}
	wg.Wait()
}

func (r *Runner) work(ctx context.Context) {
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		m, found, err := r.store.ClaimMonitor(claimCtx)
		cancel()
		if err == nil {
			r.LastPoll.Store(time.Now().Unix())
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.logger.Error("claim monitor failed", "error", err)
		}
		if err != nil || !found {
			if !wait(ctx, time.Second) {
				return
			}
			continue
		}
		result, err := r.probe.Check(ctx, m)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.logger.Error("check failed internally", "monitor_id", m.ID, "error", err)
			continue // The lease expires; internal failures do not count as downtime.
		}
		r.Checks.Add(1)
		r.LatencyNanos.Add(int64(result.Latency))
		if !result.Success {
			r.Failures.Add(1)
		}
		writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = r.store.SaveResult(writeCtx, m, result)
		cancel()
		if err != nil && ctx.Err() == nil {
			r.logger.Error("save check failed", "monitor_id", m.ID, "error", err)
		}
	}
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
