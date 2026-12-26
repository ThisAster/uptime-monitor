package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"uptime-monitor/internal/monitor"
)

// ClaimMonitor leases one due job and limits each hostname to one active check.
// The short advisory lock serializes host admission across worker processes.
func (s *Store) ClaimMonitor(ctx context.Context) (monitor.Monitor, bool, error) {
	var m monitor.Monitor
	found := false
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(73489501)"); err != nil {
			return err
		}
		var id int64
		err := tx.QueryRow(ctx, `SELECT m.id FROM monitors m
			WHERE m.enabled AND m.next_check_at<=now() AND (m.lease_until IS NULL OR m.lease_until<=now())
			AND NOT EXISTS (SELECT 1 FROM monitors active WHERE active.host=m.host AND active.lease_until>now())
			ORDER BY m.next_check_at,m.id LIMIT 1 FOR UPDATE OF m SKIP LOCKED`).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		m, err = scanMonitor(tx.QueryRow(ctx, `UPDATE monitors AS m SET lease_token=lease_token+1,
			lease_until=now()+make_interval(secs=>timeout_seconds+15) WHERE id=$1 RETURNING `+monitorColumns, id))
		found = err == nil
		return err
	})
	return m, found, err
}

// SaveResult commits a check, state transition, incident, and outbox atomically.
// Duplicate or superseded tokens and paused/deleted monitors are ignored.
func (s *Store) SaveResult(ctx context.Context, job monitor.Monitor, r monitor.Result) error {
	return s.transaction(ctx, func(tx pgx.Tx) error {
		m, err := scanMonitor(tx.QueryRow(ctx, "SELECT "+monitorColumns+` FROM monitors m
			WHERE id=$1 AND lease_token=$2 AND enabled AND lease_until IS NOT NULL FOR UPDATE`, job.ID, job.Token))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO check_results(monitor_id,run_token,checked_at,latency_ms,status_code,success,error_kind)
			VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (monitor_id,run_token) DO NOTHING`,
			m.ID, job.Token, r.CheckedAt, r.Latency.Milliseconds(), r.StatusCode, r.Success, r.ErrorKind)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		updated, event := monitor.Transition(m, r)
		_, err = tx.Exec(ctx, `UPDATE monitors SET status=$2,failures=$3,successes=$4,first_failure_at=$5,
			last_checked_at=$6,last_status_code=$7,last_latency_ms=$8,last_error=$9,
			next_check_at=now()+make_interval(secs=>interval_seconds),lease_until=NULL WHERE id=$1`,
			m.ID, updated.Status, updated.Failures, updated.Successes, updated.FirstFailureAt,
			r.CheckedAt, r.StatusCode, r.Latency.Milliseconds(), r.ErrorKind)
		if err != nil {
			return err
		}
		if event == "" {
			return nil
		}
		return saveEvent(ctx, tx, updated, r, event)
	})
}

func saveEvent(ctx context.Context, tx pgx.Tx, m monitor.Monitor, r monitor.Result, event string) error {
	var incidentID int64
	var started time.Time
	var err error
	if event == "down" {
		err = tx.QueryRow(ctx, `INSERT INTO incidents(monitor_id,started_at,confirmed_at) VALUES ($1,$2,$3)
			RETURNING id,started_at`, m.ID, m.FirstFailureAt, r.CheckedAt).Scan(&incidentID, &started)
	} else {
		err = tx.QueryRow(ctx, `UPDATE incidents SET ended_at=$2,resolution='recovered'
			WHERE monitor_id=$1 AND ended_at IS NULL RETURNING id,started_at`, m.ID, r.CheckedAt).Scan(&incidentID, &started)
	}
	if err != nil {
		return fmt.Errorf("record incident: %w", err)
	}
	body := fmt.Sprintf("🔴 Сайт недоступен\n#%d %s\nПричина: %s (HTTP %d)\nНачало наблюдаемого сбоя: %s UTC", m.ID, m.URL, r.ErrorKind, r.StatusCode, started.UTC().Format("02.01.2006 15:04:05"))
	if event == "up" {
		body = fmt.Sprintf("🟢 Сайт снова доступен\n#%d %s\nНаблюдаемый сбой: %s\nHTTP %d · %d мс", m.ID, m.URL, r.CheckedAt.Sub(started).Round(time.Second), r.StatusCode, r.Latency.Milliseconds())
	}
	_, err = tx.Exec(ctx, `INSERT INTO notification_outbox(monitor_id,incident_id,event,chat_id,body)
		SELECT $1,$2,$3,u.chat_id,$4 FROM users u WHERE u.id=$5
		ON CONFLICT (incident_id,event,chat_id) DO NOTHING`, m.ID, incidentID, event, body, m.UserID)
	return err
}
