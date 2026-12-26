// Package postgres implements transactional persistence for uptime-monitor.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"uptime-monitor/internal/monitor"
)

// Store shares a connection pool between commands, checks, and notifications.
type Store struct{ pool *pgxpool.Pool }

// New wraps an initialized pool. Its caller owns closing the pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Ping verifies database connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) transaction(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		// Rollback is a no-op after commit; pgx discards a broken connection.
		_ = tx.Rollback(cleanup)
	}()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// CreateUser registers a private-chat user idempotently.
func (s *Store) CreateUser(ctx context.Context, telegramID int64) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO users(telegram_id,chat_id) VALUES ($1,$1)
		ON CONFLICT (telegram_id) DO NOTHING`, telegramID)
	return err
}

const monitorColumns = `m.id,m.user_id,m.url,m.host,m.interval_seconds,m.timeout_seconds,
 m.enabled,m.status,m.failures,m.successes,m.first_failure_at,m.last_checked_at,m.next_check_at,
 m.last_status_code,m.last_latency_ms,m.last_error,m.expected_min,m.expected_max,m.lease_token`

func scanMonitor(row pgx.Row) (monitor.Monitor, error) {
	var m monitor.Monitor
	var interval, timeout, latency int64
	err := row.Scan(&m.ID, &m.UserID, &m.URL, &m.Host, &interval, &timeout, &m.Enabled, &m.Status,
		&m.Failures, &m.Successes, &m.FirstFailureAt, &m.LastCheckedAt, &m.NextCheckAt,
		&m.LastStatusCode, &latency, &m.LastError, &m.ExpectedMin, &m.ExpectedMax, &m.Token)
	m.Interval = time.Duration(interval) * time.Second
	m.Timeout = time.Duration(timeout) * time.Second
	m.LastLatency = time.Duration(latency) * time.Millisecond
	return m, err
}

// AddMonitor locks the owner row to enforce quotas under concurrent commands.
func (s *Store) AddMonitor(ctx context.Context, telegramID int64, m monitor.Monitor, limit int) (monitor.Monitor, error) {
	var created monitor.Monitor
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		var userID int64
		if err := tx.QueryRow(ctx, "SELECT id FROM users WHERE telegram_id=$1 FOR UPDATE", telegramID).Scan(&userID); err != nil {
			return err
		}
		existing, err := scanMonitor(tx.QueryRow(ctx, "SELECT "+monitorColumns+" FROM monitors m WHERE user_id=$1 AND url=$2", userID, m.URL))
		if err == nil {
			created = existing
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var count int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM monitors WHERE user_id=$1", userID).Scan(&count); err != nil {
			return err
		}
		if count >= limit {
			return monitor.ErrLimit
		}
		created, err = scanMonitor(tx.QueryRow(ctx, `INSERT INTO monitors AS m
			(user_id,url,host,interval_seconds,timeout_seconds,expected_min,expected_max)
			VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING `+monitorColumns,
			userID, m.URL, m.Host, int(m.Interval/time.Second), int(m.Timeout/time.Second), m.ExpectedMin, m.ExpectedMax))
		return err
	})
	return created, err
}

// ListMonitors returns only monitors owned by this Telegram user.
func (s *Store) ListMonitors(ctx context.Context, telegramID int64) ([]monitor.Monitor, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+monitorColumns+` FROM monitors m
		JOIN users u ON u.id=m.user_id WHERE u.telegram_id=$1 ORDER BY m.id`, telegramID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var monitors []monitor.Monitor
	for rows.Next() {
		m, err := scanMonitor(rows)
		if err != nil {
			return nil, err
		}
		monitors = append(monitors, m)
	}
	return monitors, rows.Err()
}

// Monitor looks up a monitor without revealing another user's resources.
func (s *Store) Monitor(ctx context.Context, telegramID, id int64) (monitor.Monitor, error) {
	m, err := scanMonitor(s.pool.QueryRow(ctx, "SELECT "+monitorColumns+` FROM monitors m
		JOIN users u ON u.id=m.user_id WHERE u.telegram_id=$1 AND m.id=$2`, telegramID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return monitor.Monitor{}, monitor.ErrNotFound
	}
	return m, err
}

// SetEnabled invalidates in-flight results and resets confirmation on resume.
// Pausing ends an open incident without emitting a recovery event.
func (s *Store) SetEnabled(ctx context.Context, telegramID, id int64, enabled bool) error {
	return s.transaction(ctx, func(tx pgx.Tx) error {
		var current bool
		err := tx.QueryRow(ctx, `SELECT m.enabled FROM monitors m JOIN users u ON u.id=m.user_id
			WHERE u.telegram_id=$1 AND m.id=$2 FOR UPDATE OF m`, telegramID, id).Scan(&current)
		if errors.Is(err, pgx.ErrNoRows) {
			return monitor.ErrNotFound
		}
		if err != nil {
			return err
		}
		if current == enabled {
			return nil
		}
		_, err = tx.Exec(ctx, `UPDATE monitors SET enabled=$2,status=CASE WHEN $2 THEN 'UNKNOWN' ELSE status END,
			failures=0,successes=0,first_failure_at=NULL,lease_token=lease_token+1,next_check_at=now()
			WHERE id=$1`, id, enabled)
		if err != nil {
			return err
		}
		if !enabled {
			_, err = tx.Exec(ctx, "UPDATE incidents SET ended_at=now(),resolution='paused' WHERE monitor_id=$1 AND ended_at IS NULL", id)
		}
		return err
	})
}

// DeleteMonitor removes the caller's monitor, its history, and pending events.
func (s *Store) DeleteMonitor(ctx context.Context, telegramID, id int64) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM monitors m USING users u
		WHERE u.id=m.user_id AND u.telegram_id=$1 AND m.id=$2`, telegramID, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return monitor.ErrNotFound
	}
	return nil
}

func (s *Store) History(ctx context.Context, telegramID, id int64) ([]monitor.CheckRecord, error) {
	if _, err := s.Monitor(ctx, telegramID, id); err != nil {
		return nil, err
	}

	rows, err := s.pool.Query(ctx, `SELECT checked_at, status_code, latency_ms, success, error_kind
			FROM check_results
			WHERE monitor_id = $1
			ORDER BY checked_at DESC, id DESC
			LIMIT 5`, id)

	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var history []monitor.CheckRecord

	for rows.Next() {
		var record monitor.CheckRecord
		var latencyMs int64

		if err := rows.Scan(
			&record.CheckedAt,
			&record.StatusCode,
			&latencyMs,
			&record.Success,
			&record.ErrorKind); err != nil {
			return nil, err
		}

		record.Latency = time.Duration(latencyMs) * time.Millisecond
		history = append(history, record)
	}

	return history, rows.Err()
}
