package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"uptime-monitor/internal/notification"
)

// ClaimNotification leases the earliest pending event of a monitor.
// A later recovery cannot overtake an outage that is waiting for retry.
func (s *Store) ClaimNotification(ctx context.Context) (notification.Message, bool, error) {
	var m notification.Message
	now := time.Now().UTC()
	err := s.db.QueryRowContext(ctx, `UPDATE notification_outbox SET
		lease_until=?,lease_token=lease_token+1,attempts=MIN(attempts+1,1000000)
		WHERE id=(SELECT n.id FROM notification_outbox n
			WHERE n.sent_at IS NULL AND n.dead_at IS NULL AND n.next_attempt_at<=?
			AND (n.lease_until IS NULL OR n.lease_until<=?)
			AND NOT EXISTS (SELECT 1 FROM notification_outbox earlier
				WHERE earlier.monitor_id=n.monitor_id AND earlier.id<n.id
				AND earlier.sent_at IS NULL AND earlier.dead_at IS NULL)
			ORDER BY n.id LIMIT 1)
		RETURNING id,chat_id,body,attempts,lease_token`, now.Add(30*time.Second), now, now).Scan(
		&m.ID, &m.ChatID, &m.Body, &m.Attempts, &m.Token)
	if errors.Is(err, sql.ErrNoRows) {
		return notification.Message{}, false, nil
	}
	return m, err == nil, err
}

// MarkSent acknowledges only the current delivery lease.
func (s *Store) MarkSent(ctx context.Context, m notification.Message) error {
	_, err := s.db.ExecContext(ctx, `UPDATE notification_outbox SET sent_at=?,lease_until=NULL,last_error=''
		WHERE id=? AND lease_token=? AND sent_at IS NULL AND dead_at IS NULL`, time.Now().UTC(), m.ID, m.Token)
	return err
}

// RetryNotification schedules another attempt or marks permanent failures dead.
func (s *Store) RetryNotification(ctx context.Context, m notification.Message, delay time.Duration, kind string, permanent bool) error {
	now := time.Now().UTC()
	var deadAt any
	if permanent {
		deadAt = now
	}
	_, err := s.db.ExecContext(ctx, `UPDATE notification_outbox SET lease_until=NULL,
		next_attempt_at=?,last_error=?,dead_at=?
		WHERE id=? AND lease_token=? AND sent_at IS NULL AND dead_at IS NULL`,
		now.Add(delay), kind, deadAt, m.ID, m.Token)
	return err
}
