package sqlite

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	telegram "uptime-monitor/internal/bot"
	"uptime-monitor/internal/monitor"
	"uptime-monitor/migrations"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "uptime.db"))
	if err != nil {
		t.Fatalf("Open(test SQLite): %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := migrations.Apply(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	if err := migrations.Apply(ctx, db); err != nil {
		t.Fatalf("repeat migrations: %v", err)
	}
	if err := migrations.Verify(ctx, db); err != nil {
		t.Fatalf("verify migrations: %v", err)
	}
	return New(db)
}

func addMonitor(t *testing.T, s *Store, userID int64, rawURL string) monitor.Monitor {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.CreateUser(ctx, userID); err != nil {
		t.Fatalf("CreateUser(%d): %v", userID, err)
	}
	m, err := monitor.NewService(s, 20).Add(ctx, userID, rawURL, time.Minute)
	if err != nil {
		t.Fatalf("Add(%q): %v", rawURL, err)
	}
	return m
}

func due(t *testing.T, s *Store, id int64) {
	t.Helper()
	if _, err := s.db.ExecContext(t.Context(), "UPDATE monitors SET next_check_at=? WHERE id=?", time.Now().Add(-time.Second), id); err != nil {
		t.Fatalf("make monitor due: %v", err)
	}
}

func record(t *testing.T, s *Store, id int64, success bool) (monitor.Monitor, monitor.Result) {
	t.Helper()
	due(t, s, id)
	job, found, err := s.ClaimMonitor(t.Context())
	if err != nil || !found || job.ID != id {
		t.Fatalf("ClaimMonitor() = (%d,%t,%v), want (%d,true,nil)", job.ID, found, err, id)
	}
	r := monitor.Result{CheckedAt: time.Now().UTC(), Latency: 10 * time.Millisecond, StatusCode: 200, Success: success}
	if !success {
		r.StatusCode = 503
		r.ErrorKind = "http_status"
	}
	if err := s.SaveResult(t.Context(), job, r); err != nil {
		t.Fatalf("SaveResult(%d,%t): %v", id, success, err)
	}
	return job, r
}

func countRows(t *testing.T, s *Store, table string) int {
	t.Helper()
	var count int
	if err := s.db.QueryRowContext(t.Context(), "SELECT count(*) FROM "+table).Scan(&count); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return count
}

func TestSQLiteFileSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "uptime.db")
	db, err := Open(t.Context(), path)
	if err != nil {
		t.Fatalf("Open(%q) = %v, want no error", path, err)
	}
	if err := migrations.Apply(t.Context(), db); err != nil {
		_ = db.Close()
		t.Fatalf("Apply(%q) = %v, want no error", path, err)
	}
	first := New(db)
	m := addMonitor(t, first, 101, "https://example.com")
	if err := db.Close(); err != nil {
		t.Fatalf("Close(%q) = %v, want no error", path, err)
	}
	db, err = Open(t.Context(), path)
	if err != nil {
		t.Fatalf("Open(existing %q) = %v, want no error", path, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := migrations.Apply(t.Context(), db); err != nil {
		t.Fatalf("Apply(existing %q) = %v, want no error", path, err)
	}
	got, err := New(db).Monitor(t.Context(), 101, m.ID)
	if err != nil || got.URL != m.URL {
		t.Errorf("Monitor(after reopen, %d) = (%+v,%v), want URL %q", m.ID, got, err, m.URL)
	}
	if _, err := db.ExecContext(t.Context(), "INSERT INTO monitors(user_id,url,host,interval_seconds,timeout_seconds) VALUES (999,'https://bad.example','bad.example',60,10)"); err == nil {
		t.Error("insert monitor with missing owner = nil error, want foreign-key rejection")
	}
}

func TestOwnershipRegistrationAndQuota(t *testing.T) {
	s := testStore(t)
	m := addMonitor(t, s, 101, "https://example.com")
	duplicate := addMonitor(t, s, 101, "https://EXAMPLE.com:443/")
	if duplicate.ID != m.ID || countRows(t, s, "users") != 1 {
		t.Errorf("duplicate registration/add = ID %d, want %d and one user", duplicate.ID, m.ID)
	}
	if _, err := s.Monitor(t.Context(), 202, m.ID); !errors.Is(err, monitor.ErrNotFound) {
		t.Errorf("Monitor(other owner) error = %v, want ErrNotFound", err)
	}
	if err := s.SetEnabled(t.Context(), 202, m.ID, false); !errors.Is(err, monitor.ErrNotFound) {
		t.Errorf("SetEnabled(other owner) error = %v, want ErrNotFound", err)
	}
	if err := s.DeleteMonitor(t.Context(), 202, m.ID); !errors.Is(err, monitor.ErrNotFound) {
		t.Errorf("Delete(other owner) error = %v, want ErrNotFound", err)
	}
	service := monitor.NewService(s, 2)
	var wg sync.WaitGroup
	results := make(chan error, 8) // Each of eight concurrent requests reports once.
	for i := range 8 {
		wg.Go(func() {
			_, err := service.Add(t.Context(), 101, fmt.Sprintf("https://site%d.example.com", i), time.Minute)
			results <- err
		})
	}
	wg.Wait()
	close(results)
	succeeded := 0
	for err := range results {
		if err == nil {
			succeeded++
			continue
		}
		if !errors.Is(err, monitor.ErrLimit) {
			t.Errorf("concurrent Add() error = %v, want ErrLimit", err)
		}
	}
	if succeeded != 1 || countRows(t, s, "monitors") != 2 {
		t.Errorf("concurrent Add(quota=2) successes = %d, want 1 and two monitors", succeeded)
	}
}

func TestHistoryOwnershipAndLatestFive(t *testing.T) {
	s := testStore(t)
	owned := addMonitor(t, s, 101, "https://example.com")
	other := addMonitor(t, s, 202, "https://other.example.com")

	empty, err := s.History(t.Context(), 101, owned.ID)
	if err != nil || len(empty) != 0 {
		t.Fatalf("History(empty monitor) = (%v, %v), want no records and no error", empty, err)
	}

	checkedAt := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 6; i++ {
		_, err := s.db.ExecContext(t.Context(), `INSERT INTO check_results
			(monitor_id, run_token, checked_at, latency_ms, status_code, success, error_kind)
			VALUES (?, ?, ?, ?, 200, true, '')`,
			owned.ID, i+1, checkedAt.Add(time.Duration(i/2)*time.Minute), (i+1)*25)
		if err != nil {
			t.Fatalf("insert check result %d: %v", i+1, err)
		}
	}
	if _, err := s.db.ExecContext(t.Context(), `INSERT INTO check_results
		(monitor_id, run_token, checked_at, latency_ms, status_code, success, error_kind)
		VALUES (?, 1, ?, 999, 503, false, 'http_status')`, other.ID, checkedAt.Add(time.Hour)); err != nil {
		t.Fatalf("insert other monitor result: %v", err)
	}

	for _, userID := range []int64{202, 303} {
		if _, err := s.History(t.Context(), userID, owned.ID); !errors.Is(err, monitor.ErrNotFound) {
			t.Errorf("History(user %d, another user's monitor) error = %v, want ErrNotFound", userID, err)
		}
	}
	if _, err := s.History(t.Context(), 101, other.ID); !errors.Is(err, monitor.ErrNotFound) {
		t.Errorf("History(other user's monitor) error = %v, want ErrNotFound", err)
	}
	if _, err := s.History(t.Context(), 101, 999999); !errors.Is(err, monitor.ErrNotFound) {
		t.Errorf("History(missing monitor) error = %v, want ErrNotFound", err)
	}
	h := telegram.NewHandler(monitor.NewUserService(s), monitor.NewService(s, 20), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if reply, err := h.Execute(t.Context(), 202, fmt.Sprintf("/history %d", owned.ID)); !errors.Is(err, monitor.ErrNotFound) || reply != "" {
		t.Errorf("/history for another user's monitor = (%q, %v), want empty reply and ErrNotFound", reply, err)
	}

	history, err := s.History(t.Context(), 101, owned.ID)
	if err != nil {
		t.Fatalf("History(owner): %v", err)
	}
	if len(history) != 5 {
		t.Fatalf("History(owner) returned %d records, want 5", len(history))
	}
	for position, record := range history {
		i := 5 - position
		wantTime := checkedAt.Add(time.Duration(i/2) * time.Minute)
		wantLatency := time.Duration((i+1)*25) * time.Millisecond
		if !record.CheckedAt.Equal(wantTime) || record.Latency != wantLatency || record.StatusCode != 200 || !record.Success || record.ErrorKind != "" {
			t.Errorf("History(owner)[%d] = %+v, want time %s, latency %s, HTTP 200 success", position, record, wantTime, wantLatency)
		}
	}
}

func TestIncidentLifecycleAndOrderedOutbox(t *testing.T) {
	s := testStore(t)
	m := addMonitor(t, s, 101, "https://example.com")
	for range 2 {
		record(t, s, m.ID, false)
	}
	job, result := record(t, s, m.ID, false)
	if err := s.SaveResult(t.Context(), job, result); err != nil {
		t.Fatalf("repeat SaveResult: %v", err)
	}
	if countRows(t, s, "check_results") != 3 || countRows(t, s, "notification_outbox") != 1 {
		t.Error("third failure and duplicate result must produce three results and one event")
	}
	for range 2 {
		record(t, s, m.ID, true)
	}
	current, err := s.Monitor(t.Context(), 101, m.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != monitor.Up || countRows(t, s, "incidents") != 1 || countRows(t, s, "notification_outbox") != 2 {
		t.Errorf("recovery = status %s, want UP, one incident and two events", current.Status)
	}
	var resolution string
	if err := s.db.QueryRowContext(t.Context(), "SELECT resolution FROM incidents").Scan(&resolution); err != nil || resolution != "recovered" {
		t.Errorf("incident resolution = (%q,%v), want recovered", resolution, err)
	}
	down, found, err := s.ClaimNotification(t.Context())
	if err != nil || !found {
		t.Fatalf("claim outage = (%t,%v), want true,nil", found, err)
	}
	if err := s.RetryNotification(t.Context(), down, time.Hour, "network", false); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.ClaimNotification(t.Context()); err != nil || found {
		t.Errorf("claim recovery before outage delivered = (%t,%v), want false,nil", found, err)
	}
	if _, err := s.db.ExecContext(t.Context(), "UPDATE notification_outbox SET next_attempt_at=? WHERE id=?", time.Now(), down.ID); err != nil {
		t.Fatal(err)
	}
	retry, found, err := s.ClaimNotification(t.Context())
	if err != nil || !found || retry.ID != down.ID {
		t.Fatalf("claim retry = (%+v,%t,%v), want outage", retry, found, err)
	}
	if err := s.MarkSent(t.Context(), down); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.ClaimNotification(t.Context()); err != nil || found {
		t.Errorf("stale delivery token released recovery = (%t,%v), want false,nil", found, err)
	}
	if err := s.MarkSent(t.Context(), retry); err != nil {
		t.Fatal(err)
	}
	up, found, err := s.ClaimNotification(t.Context())
	if err != nil || !found || up.ID <= down.ID {
		t.Errorf("claim recovery = (%+v,%t,%v), want later event", up, found, err)
	}
	stats, err := s.Stats(t.Context())
	if err != nil || stats.PendingNotifications != 1 {
		t.Errorf("Stats() = (%+v,%v), want one pending event", stats, err)
	}
}

func TestPauseAndExpiredLeaseFenceOldResults(t *testing.T) {
	s := testStore(t)
	m := addMonitor(t, s, 101, "https://example.com")
	old, found, err := s.ClaimMonitor(t.Context())
	if err != nil || !found {
		t.Fatalf("claim initial: %v, found=%t", err, found)
	}
	if err := s.SetEnabled(t.Context(), 101, m.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := s.SetEnabled(t.Context(), 101, m.ID, true); err != nil {
		t.Fatal(err)
	}
	result := monitor.Result{CheckedAt: time.Now(), Success: true, StatusCode: 200}
	if err := s.SaveResult(t.Context(), old, result); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, "check_results") != 0 {
		t.Error("paused job must not persist a result")
	}
	if _, err := s.db.ExecContext(t.Context(), "UPDATE monitors SET lease_until=? WHERE id=?", time.Now().Add(-time.Second), m.ID); err != nil {
		t.Fatal(err)
	}
	job, found, err := s.ClaimMonitor(t.Context())
	if err != nil || !found || job.Token <= old.Token {
		t.Fatalf("reclaim = (%+v,%t,%v), want newer token", job, found, err)
	}
	if err := s.SaveResult(t.Context(), old, result); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveResult(t.Context(), job, result); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, "check_results") != 1 {
		t.Error("only the current lease may persist a result")
	}
}

func TestIncidentTransactionRollsBackWhenOutboxFails(t *testing.T) {
	s := testStore(t)
	m := addMonitor(t, s, 101, "https://example.com")
	for range 2 {
		record(t, s, m.ID, false)
	}
	_, err := s.db.ExecContext(t.Context(), `CREATE TRIGGER reject_event BEFORE INSERT ON notification_outbox
		BEGIN SELECT RAISE(FAIL, 'test rejection'); END`)
	if err != nil {
		t.Fatal(err)
	}
	due(t, s, m.ID)
	job, found, err := s.ClaimMonitor(t.Context())
	if err != nil || !found {
		t.Fatalf("claim third check: %v", err)
	}
	r := monitor.Result{CheckedAt: time.Now(), StatusCode: 503, ErrorKind: "http_status"}
	if err := s.SaveResult(t.Context(), job, r); err == nil {
		t.Fatal("SaveResult(outbox failure) = nil, want error")
	}
	current, err := s.Monitor(t.Context(), 101, m.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Failures != 2 || current.Status != monitor.Unknown || countRows(t, s, "check_results") != 2 || countRows(t, s, "incidents") != 0 {
		t.Errorf("rolled back result left state %+v; want two failures, UNKNOWN, two checks, no incident", current)
	}
	if _, err := s.db.ExecContext(t.Context(), "DROP TRIGGER reject_event"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveResult(t.Context(), job, r); err != nil {
		t.Fatalf("retry rolled back result: %v", err)
	}
	if countRows(t, s, "notification_outbox") != 1 {
		t.Error("retry must commit one notification")
	}
}

func TestConcurrentClaimsLimitEachHost(t *testing.T) {
	s := testStore(t)
	addMonitor(t, s, 101, "https://example.com/one")
	addMonitor(t, s, 101, "https://example.com/two")
	var wg sync.WaitGroup
	claims := make(chan bool, 8) // Each claimant sends exactly one result.
	for range 8 {
		wg.Go(func() {
			_, found, err := s.ClaimMonitor(t.Context())
			if err != nil {
				t.Errorf("concurrent ClaimMonitor() error = %v", err)
			}
			claims <- found
		})
	}
	wg.Wait()
	close(claims)
	count := 0
	for found := range claims {
		if found {
			count++
		}
	}
	if count != 1 {
		t.Errorf("concurrent claims for same hostname = %d, want 1", count)
	}
}

func TestTelegramCommandsUsePersistentState(t *testing.T) {
	s := testStore(t)
	h := telegram.NewHandler(monitor.NewUserService(s), monitor.NewService(s, 20), slog.New(slog.NewTextHandler(io.Discard, nil)))
	commands := []struct {
		user           int64
		text, contains string
		wantErr        error
	}{
		{user: 101, text: "/start", contains: "/add"},
		{user: 101, text: "/add https://example.com", contains: "#1"},
		{user: 101, text: "/list", contains: "UNKNOWN"},
		{user: 202, text: "/status 1", wantErr: monitor.ErrNotFound},
		{user: 101, text: "/pause 1", contains: "приостановлен"},
		{user: 101, text: "/status 1", contains: "PAUSED"},
		{user: 101, text: "/resume 1", contains: "включён"},
		{user: 101, text: "/delete 1", contains: "удалён"},
		{user: 101, text: "/list", contains: "пока нет"},
	}
	for _, command := range commands {
		reply, err := h.Execute(t.Context(), command.user, command.text)
		if !errors.Is(err, command.wantErr) || !strings.Contains(reply, command.contains) {
			t.Errorf("Execute(%d,%q) = (%q,%v), want substring %q and error %v", command.user, command.text, reply, err, command.contains, command.wantErr)
		}
	}
}

func TestCleanupPreservesPendingEventsAndIncidents(t *testing.T) {
	s := testStore(t)
	m := addMonitor(t, s, 101, "https://example.com")
	for range 3 {
		record(t, s, m.ID, false)
	}
	if _, err := s.db.ExecContext(t.Context(), "UPDATE check_results SET checked_at=?", time.Now().Add(-40*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(t.Context(), "UPDATE notification_outbox SET created_at=?", time.Now().Add(-40*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.Cleanup(t.Context(), 30*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, "check_results") != 0 || countRows(t, s, "notification_outbox") != 1 || countRows(t, s, "incidents") != 1 {
		t.Error("Cleanup() must remove old results while preserving the incident and pending event")
	}
	if _, err := s.db.ExecContext(t.Context(), "UPDATE notification_outbox SET sent_at=?", time.Now().Add(-40*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.Cleanup(t.Context(), 30*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, "notification_outbox") != 0 {
		t.Error("Cleanup() must remove old delivered events")
	}
}
