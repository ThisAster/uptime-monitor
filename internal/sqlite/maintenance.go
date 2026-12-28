package sqlite

import (
	"context"
	"database/sql"
	"time"
)

// Stats is an operational snapshot without monitor URLs or user identifiers.
type Stats struct {
	Monitors             int64
	Overdue              int64
	ScheduleLag          float64
	PendingNotifications int64
	OldestNotification   float64
	DeadNotifications    int64
}

// Stats returns scheduling and delivery backlog measurements.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	var stats Stats
	var earliestDue, oldestPending sql.NullInt64
	now := time.Now().UTC()
	err := s.db.QueryRowContext(ctx, `SELECT count(*),
		COALESCE(sum(CASE WHEN enabled=1 AND next_check_at<? AND (lease_until IS NULL OR lease_until<?) THEN 1 ELSE 0 END),0),
		min(CASE WHEN enabled=1 AND next_check_at<? THEN next_check_at END)
		FROM monitors`, now, now, now).Scan(&stats.Monitors, &stats.Overdue, &earliestDue)
	if err != nil {
		return Stats{}, err
	}
	if earliestDue.Valid {
		stats.ScheduleLag = max(0, now.Sub(time.UnixMilli(earliestDue.Int64)).Seconds())
	}
	err = s.db.QueryRowContext(ctx, `SELECT
		COALESCE(sum(CASE WHEN sent_at IS NULL AND dead_at IS NULL THEN 1 ELSE 0 END),0),
		min(CASE WHEN sent_at IS NULL AND dead_at IS NULL THEN created_at END),
		COALESCE(sum(CASE WHEN dead_at IS NOT NULL THEN 1 ELSE 0 END),0)
		FROM notification_outbox`).Scan(&stats.PendingNotifications, &oldestPending, &stats.DeadNotifications)
	if err != nil {
		return Stats{}, err
	}
	if oldestPending.Valid {
		stats.OldestNotification = max(0, now.Sub(time.UnixMilli(oldestPending.Int64)).Seconds())
	}
	return stats, nil
}

// Cleanup removes bounded batches of expired history to avoid long transactions.
func (s *Store) Cleanup(ctx context.Context, retention time.Duration) error {
	cutoff := time.Now().Add(-retention)
	if _, err := s.db.ExecContext(ctx, `DELETE FROM check_results WHERE id IN
		(SELECT id FROM check_results WHERE checked_at<? ORDER BY checked_at LIMIT 10000)`, cutoff); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM notification_outbox WHERE id IN
		(SELECT id FROM notification_outbox WHERE COALESCE(sent_at,dead_at) IS NOT NULL
		AND COALESCE(sent_at,dead_at)<? ORDER BY id LIMIT 10000)`, cutoff)
	return err
}
