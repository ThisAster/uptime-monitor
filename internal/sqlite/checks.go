package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"uptime-monitor/internal/monitor"
)

// ClaimMonitor leases one due job and limits each hostname to one active check.
// The immediate SQLite transaction serializes admission across workers.
func (s *Store) ClaimMonitor(ctx context.Context) (monitor.Monitor, bool, error) {
	var m monitor.Monitor
	found := false
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		now := time.Now().UTC()
		var id, timeoutSeconds int64
		err := tx.QueryRowContext(ctx, `SELECT m.id,m.timeout_seconds FROM monitors m
			WHERE m.enabled=1 AND m.next_check_at<=? AND (m.lease_until IS NULL OR m.lease_until<=?)
			AND NOT EXISTS (SELECT 1 FROM monitors active WHERE active.host=m.host AND active.lease_until>?)
			ORDER BY m.next_check_at,m.id LIMIT 1`, now, now, now).Scan(&id, &timeoutSeconds)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE monitors SET lease_token=lease_token+1,
			lease_until=? WHERE id=?`, now.Add(time.Duration(timeoutSeconds)*time.Second+15*time.Second), id)
		if err != nil {
			return err
		}
		m, err = scanMonitor(tx.QueryRowContext(ctx, "SELECT "+monitorColumns+" FROM monitors m WHERE m.id=?", id))
		if err != nil {
			return err
		}
		found = true
		return nil
	})
	return m, found, err
}

// SaveResult commits a check, state transition, incident, and outbox atomically.
// Duplicate or superseded tokens and paused/deleted monitors are ignored.
func (s *Store) SaveResult(ctx context.Context, job monitor.Monitor, r monitor.Result) error {
	return s.transaction(ctx, func(tx *sql.Tx) error {
		m, err := scanMonitor(tx.QueryRowContext(ctx, "SELECT "+monitorColumns+` FROM monitors m
			WHERE id=? AND lease_token=? AND enabled=1 AND lease_until IS NOT NULL`, job.ID, job.Token))
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO check_results(monitor_id,run_token,checked_at,latency_ms,status_code,success,error_kind)
			VALUES (?,?,?,?,?,?,?) ON CONFLICT (monitor_id,run_token) DO NOTHING`,
			m.ID, job.Token, r.CheckedAt, r.Latency.Milliseconds(), r.StatusCode, r.Success, r.ErrorKind)
		if err != nil {
			return err
		}
		rows, err := result.RowsAffected()
		if err != nil || rows == 0 {
			return err
		}
		updated, event := monitor.Transition(m, r)
		_, err = tx.ExecContext(ctx, `UPDATE monitors SET status=?,failures=?,successes=?,first_failure_at=?,
			last_checked_at=?,last_status_code=?,last_latency_ms=?,last_error=?,
			next_check_at=?,lease_until=NULL WHERE id=?`,
			updated.Status, updated.Failures, updated.Successes, updated.FirstFailureAt,
			r.CheckedAt, r.StatusCode, r.Latency.Milliseconds(), r.ErrorKind,
			time.Now().UTC().Add(m.Interval), m.ID)
		if err != nil || event == "" {
			return err
		}
		return saveEvent(ctx, tx, updated, r, event)
	})
}

func saveEvent(ctx context.Context, tx *sql.Tx, m monitor.Monitor, r monitor.Result, event string) error {
	var incidentID int64
	var started time.Time
	if event == "down" {
		result, err := tx.ExecContext(ctx, `INSERT INTO incidents(monitor_id,started_at,confirmed_at)
			VALUES (?,?,?)`, m.ID, m.FirstFailureAt, r.CheckedAt)
		if err != nil {
			return fmt.Errorf("record incident: %w", err)
		}
		incidentID, err = result.LastInsertId()
		if err != nil {
			return err
		}
		started = *m.FirstFailureAt
	} else {
		err := tx.QueryRowContext(ctx, `SELECT id,started_at FROM incidents
			WHERE monitor_id=? AND ended_at IS NULL`, m.ID).Scan(&incidentID, &started)
		if err != nil {
			return fmt.Errorf("record incident: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE incidents SET ended_at=?,resolution='recovered'
			WHERE id=?`, r.CheckedAt, incidentID); err != nil {
			return fmt.Errorf("record incident: %w", err)
		}
	}
	body := fmt.Sprintf("🔴 Сайт недоступен\n#%d %s\nПричина: %s (HTTP %d)\nНачало наблюдаемого сбоя: %s UTC", m.ID, m.URL, r.ErrorKind, r.StatusCode, started.UTC().Format("02.01.2006 15:04:05"))
	if event == "up" {
		body = fmt.Sprintf("🟢 Сайт снова доступен\n#%d %s\nНаблюдаемый сбой: %s\nHTTP %d · %d мс", m.ID, m.URL, r.CheckedAt.Sub(started).Round(time.Second), r.StatusCode, r.Latency.Milliseconds())
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO notification_outbox(monitor_id,incident_id,event,chat_id,body)
		SELECT ?,?,?,u.chat_id,? FROM users u WHERE u.id=?
		ON CONFLICT (incident_id,event,chat_id) DO NOTHING`, m.ID, incidentID, event, body, m.UserID)
	return err
}
