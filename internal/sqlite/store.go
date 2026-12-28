// Package sqlite implements transactional persistence for uptime-monitor.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"uptime-monitor/internal/monitor"
)

// Store shares one SQLite connection between commands, checks, and notifications.
type Store struct{ db *sql.DB }

// Open creates the database directory and opens a durable SQLite database.
func Open(ctx context.Context, path string) (*sql.DB, error) {
	if path == "" {
		return nil, errors.New("SQLITE_PATH is empty")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve SQLite path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0700); err != nil {
		return nil, fmt.Errorf("create SQLite directory: %w", err)
	}
	address := &url.URL{Scheme: "file", Path: absolute}
	query := url.Values{}
	query.Add("_pragma", "foreign_keys(ON)")
	query.Add("_pragma", "busy_timeout(5000)")
	query.Add("_pragma", "journal_mode(WAL)")
	query.Set("_time_integer_format", "unix_milli")
	query.Set("_inttotime", "1")
	query.Set("_txlock", "immediate")
	address.RawQuery = query.Encode()
	db, err := sql.Open("sqlite", address.String())
	if err != nil {
		return nil, fmt.Errorf("open SQLite: %w", err)
	}
	// Network checks do not hold this connection. A single connection also
	// makes PRAGMA settings and write transactions consistent.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open SQLite file %q: %w", absolute, err)
	}
	return db, nil
}

// New wraps an initialized database. Its caller owns closing it.
func New(db *sql.DB) *Store { return &Store{db: db} }

// Ping verifies database connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// CreateUser registers a private-chat user idempotently.
func (s *Store) CreateUser(ctx context.Context, telegramID int64) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO users(telegram_id,chat_id) VALUES (?,?)
		ON CONFLICT (telegram_id) DO NOTHING`, telegramID, telegramID)
	return err
}

const monitorColumns = `m.id,m.user_id,m.url,m.host,m.interval_seconds,m.timeout_seconds,
 m.enabled,m.status,m.failures,m.successes,m.first_failure_at,m.last_checked_at,m.next_check_at,
 m.last_status_code,m.last_latency_ms,m.last_error,m.expected_min,m.expected_max,m.lease_token`

type scanner interface{ Scan(...any) error }

func scanMonitor(row scanner) (monitor.Monitor, error) {
	var m monitor.Monitor
	var interval, timeout, latency int64
	err := row.Scan(&m.ID, &m.UserID, &m.URL, &m.Host, &interval, &timeout, &m.Enabled, &m.Status,
		&m.Failures, &m.Successes, &m.FirstFailureAt, &m.LastCheckedAt, &m.NextCheckAt,
		&m.LastStatusCode, &latency, &m.LastError, &m.ExpectedMin, &m.ExpectedMax, &m.Token)
	if err != nil {
		return monitor.Monitor{}, err
	}
	m.Interval = time.Duration(interval) * time.Second
	m.Timeout = time.Duration(timeout) * time.Second
	m.LastLatency = time.Duration(latency) * time.Millisecond
	return m, nil
}

// AddMonitor enforces the owner's quota inside a write transaction.
func (s *Store) AddMonitor(ctx context.Context, telegramID int64, m monitor.Monitor, limit int) (monitor.Monitor, error) {
	var created monitor.Monitor
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		var userID int64
		if err := tx.QueryRowContext(ctx, "SELECT id FROM users WHERE telegram_id=?", telegramID).Scan(&userID); err != nil {
			return err
		}
		existing, err := scanMonitor(tx.QueryRowContext(ctx, "SELECT "+monitorColumns+" FROM monitors m WHERE user_id=? AND url=?", userID, m.URL))
		if err == nil {
			created = existing
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM monitors WHERE user_id=?", userID).Scan(&count); err != nil {
			return err
		}
		if count >= limit {
			return monitor.ErrLimit
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO monitors
			(user_id,url,host,interval_seconds,timeout_seconds,expected_min,expected_max)
			VALUES (?,?,?,?,?,?,?)`, userID, m.URL, m.Host,
			int(m.Interval/time.Second), int(m.Timeout/time.Second), m.ExpectedMin, m.ExpectedMax)
		if err != nil {
			return err
		}
		id, err := result.LastInsertId()
		if err != nil {
			return err
		}
		created, err = scanMonitor(tx.QueryRowContext(ctx, "SELECT "+monitorColumns+" FROM monitors m WHERE m.id=?", id))
		return err
	})
	return created, err
}

// ListMonitors returns only monitors owned by this Telegram user.
func (s *Store) ListMonitors(ctx context.Context, telegramID int64) ([]monitor.Monitor, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT "+monitorColumns+` FROM monitors m
		JOIN users u ON u.id=m.user_id WHERE u.telegram_id=? ORDER BY m.id`, telegramID)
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
	m, err := scanMonitor(s.db.QueryRowContext(ctx, "SELECT "+monitorColumns+` FROM monitors m
		JOIN users u ON u.id=m.user_id WHERE u.telegram_id=? AND m.id=?`, telegramID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return monitor.Monitor{}, monitor.ErrNotFound
	}
	return m, err
}

// SetEnabled invalidates in-flight results and resets confirmation on resume.
// Pausing ends an open incident without emitting a recovery event.
func (s *Store) SetEnabled(ctx context.Context, telegramID, id int64, enabled bool) error {
	return s.transaction(ctx, func(tx *sql.Tx) error {
		var current bool
		err := tx.QueryRowContext(ctx, `SELECT m.enabled FROM monitors m JOIN users u ON u.id=m.user_id
			WHERE u.telegram_id=? AND m.id=?`, telegramID, id).Scan(&current)
		if errors.Is(err, sql.ErrNoRows) {
			return monitor.ErrNotFound
		}
		if err != nil || current == enabled {
			return err
		}
		now := time.Now().UTC()
		_, err = tx.ExecContext(ctx, `UPDATE monitors SET enabled=?,status=CASE WHEN ? THEN 'UNKNOWN' ELSE status END,
			failures=0,successes=0,first_failure_at=NULL,lease_token=lease_token+1,
			next_check_at=? WHERE id=?`, enabled, enabled, now, id)
		if err != nil {
			return err
		}
		if !enabled {
			_, err = tx.ExecContext(ctx, "UPDATE incidents SET ended_at=?,resolution='paused' WHERE monitor_id=? AND ended_at IS NULL", now, id)
		}
		return err
	})
}

// DeleteMonitor removes the caller's monitor, its history, and pending events.
func (s *Store) DeleteMonitor(ctx context.Context, telegramID, id int64) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM monitors WHERE id=? AND user_id IN
		(SELECT id FROM users WHERE telegram_id=?)`, id, telegramID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return monitor.ErrNotFound
	}
	return nil
}

// History returns up to five recent checks for the monitor's owner.
func (s *Store) History(ctx context.Context, telegramID, id int64) ([]monitor.CheckRecord, error) {
	if _, err := s.Monitor(ctx, telegramID, id); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT checked_at,status_code,latency_ms,success,error_kind
		FROM check_results WHERE monitor_id=? ORDER BY checked_at DESC,id DESC LIMIT 5`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var history []monitor.CheckRecord
	for rows.Next() {
		var record monitor.CheckRecord
		var latencyMS int64
		if err := rows.Scan(&record.CheckedAt, &record.StatusCode, &latencyMS, &record.Success, &record.ErrorKind); err != nil {
			return nil, err
		}
		record.Latency = time.Duration(latencyMS) * time.Millisecond
		history = append(history, record)
	}
	return history, rows.Err()
}
