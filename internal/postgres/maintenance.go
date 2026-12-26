package postgres

import (
	"context"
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
	err := s.pool.QueryRow(ctx, `SELECT count(*),
		count(*) FILTER (WHERE enabled AND next_check_at<now() AND (lease_until IS NULL OR lease_until<now())),
		COALESCE(EXTRACT(EPOCH FROM now()-min(next_check_at) FILTER (WHERE enabled AND next_check_at<now())),0)
		FROM monitors`).Scan(&stats.Monitors, &stats.Overdue, &stats.ScheduleLag)
	if err != nil {
		return Stats{}, err
	}
	err = s.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE sent_at IS NULL AND dead_at IS NULL),
		COALESCE(EXTRACT(EPOCH FROM now()-min(created_at) FILTER (WHERE sent_at IS NULL AND dead_at IS NULL)),0),
		count(*) FILTER (WHERE dead_at IS NOT NULL) FROM notification_outbox`).Scan(
		&stats.PendingNotifications, &stats.OldestNotification, &stats.DeadNotifications)
	return stats, err
}

// Cleanup removes bounded batches of expired history to avoid long transactions.
func (s *Store) Cleanup(ctx context.Context, retention time.Duration) error {
	cutoff := time.Now().Add(-retention)
	if _, err := s.pool.Exec(ctx, `DELETE FROM check_results WHERE id IN
		(SELECT id FROM check_results WHERE checked_at<$1 ORDER BY checked_at LIMIT 10000)`, cutoff); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM notification_outbox WHERE id IN
		(SELECT id FROM notification_outbox WHERE COALESCE(sent_at,dead_at)> '-infinity'::timestamptz
		AND COALESCE(sent_at,dead_at)<$1 LIMIT 10000)`, cutoff)
	return err
}
