package application

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"uptime-monitor/internal/monitor"
	"uptime-monitor/internal/postgres"
)

type testHealthStore struct{ err error }

func (s testHealthStore) Ping(context.Context) error { return s.err }
func (s testHealthStore) Stats(context.Context) (postgres.Stats, error) {
	return postgres.Stats{Monitors: 2}, s.err
}

func TestReadinessRequiresDatabaseAndScheduler(t *testing.T) {
	for _, tt := range []struct {
		name string
		poll int64
		err  error
		want int
	}{
		{"starting", 0, nil, http.StatusServiceUnavailable},
		{"ready", time.Now().Unix(), nil, http.StatusOK},
		{"stuck scheduler", time.Now().Add(-time.Minute).Unix(), nil, http.StatusServiceUnavailable},
		{"database failed", time.Now().Unix(), errors.New("offline"), http.StatusServiceUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner := &monitor.Runner{}
			runner.LastPoll.Store(tt.poll)
			recorder := httptest.NewRecorder()
			healthHandler(testHealthStore{err: tt.err}, runner).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if recorder.Code != tt.want {
				t.Errorf("GET /readyz (%s) = %d, want %d", tt.name, recorder.Code, tt.want)
			}
		})
	}
}
