package application

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"uptime-monitor/internal/monitor"
	"uptime-monitor/internal/postgres"
)

type healthStore interface {
	Ping(context.Context) error
	Stats(context.Context) (postgres.Stats, error)
}

func healthHandler(store healthStore, runner *monitor.Runner) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if time.Now().Unix()-runner.LastPoll.Load() > 30 || store.Ping(ctx) != nil {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		stats, err := store.Stats(ctx)
		if err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		// A disconnected metrics client requires no retry.
		_, _ = fmt.Fprintf(w, `# TYPE uptime_checks_total counter
uptime_checks_total %d
# TYPE uptime_failed_checks_total counter
uptime_failed_checks_total %d
# TYPE uptime_check_duration_seconds summary
uptime_check_duration_seconds_sum %.6f
uptime_check_duration_seconds_count %d
# TYPE uptime_monitors gauge
uptime_monitors %d
# TYPE uptime_overdue_monitors gauge
uptime_overdue_monitors %d
# TYPE uptime_schedule_lag_seconds gauge
uptime_schedule_lag_seconds %.3f
# TYPE uptime_pending_notifications gauge
uptime_pending_notifications %d
# TYPE uptime_oldest_notification_seconds gauge
uptime_oldest_notification_seconds %.3f
# TYPE uptime_dead_notifications gauge
uptime_dead_notifications %d
`, runner.Checks.Load(), runner.Failures.Load(), float64(runner.LatencyNanos.Load())/float64(time.Second), runner.Checks.Load(), stats.Monitors, stats.Overdue, stats.ScheduleLag, stats.PendingNotifications, stats.OldestNotification, stats.DeadNotifications)
	})
	return mux
}

func checkHealth() error {
	host, port, err := net.SplitHostPort(healthAddress())
	if err != nil {
		return errors.New("invalid HTTP_ADDR")
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort(host, port) + "/readyz")
	if err != nil {
		return errors.New("readiness request failed")
	}
	// The readiness response has no useful body.
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New("application is not ready")
	}
	return nil
}
