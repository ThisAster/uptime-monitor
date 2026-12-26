package monitor

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

type runnerStore struct {
	claims atomic.Int64
	saves  atomic.Int64
}

func (s *runnerStore) ClaimMonitor(context.Context) (Monitor, bool, error) {
	return Monitor{ID: s.claims.Add(1)}, true, nil
}
func (s *runnerStore) SaveResult(context.Context, Monitor, Result) error { s.saves.Add(1); return nil }

type blockingProbe struct{ started chan struct{} }

func (p *blockingProbe) Check(ctx context.Context, _ Monitor) (Result, error) {
	p.started <- struct{}{}
	<-ctx.Done()
	return Result{}, ctx.Err()
}

func TestRunnerBoundsWorkersAndJoinsOnCancel(t *testing.T) {
	const workers = 3
	store := &runnerStore{}
	// Each worker reports exactly once before blocking on cancellation.
	probe := &blockingProbe{started: make(chan struct{}, workers)}
	runner := NewRunner(store, probe, workers, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); runner.Run(ctx) }()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for range workers {
		select {
		case <-probe.started:
		case <-deadline.C:
			t.Fatal("Run() did not start all workers")
		}
	}
	cancel()
	select {
	case <-done:
	case <-deadline.C:
		t.Fatal("Run() did not join workers after cancellation")
	}
	if store.claims.Load() != workers || store.saves.Load() != 0 {
		t.Errorf("Run(canceled) = (claims=%d,saves=%d), want (%d,0)", store.claims.Load(), store.saves.Load(), workers)
	}
}
