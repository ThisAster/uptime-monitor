package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"uptime-monitor/internal/notification"
)

// ClaimNotification leases the earliest pending event of a monitor.
// A later recovery cannot overtake an outage that is waiting for retry.
func (s *Store) ClaimNotification(ctx context.Context) (notification.Message, bool, error) {
	var m notification.Message
	err := s.pool.QueryRow(ctx, `WITH candidate AS (
		SELECT n.id FROM notification_outbox n
		WHERE n.sent_at IS NULL AND n.dead_at IS NULL AND n.next_attempt_at<=now()
		AND (n.lease_until IS NULL OR n.lease_until<=now())
		AND NOT EXISTS (SELECT 1 FROM notification_outbox earlier
			WHERE earlier.monitor_id=n.monitor_id AND earlier.id<n.id AND earlier.sent_at IS NULL AND earlier.dead_at IS NULL)
		ORDER BY n.id LIMIT 1 FOR UPDATE OF n SKIP LOCKED
	) UPDATE notification_outbox n SET lease_until=now()+interval '30 seconds',
		lease_token=lease_token+1,attempts=least(attempts+1,1000000)
		FROM candidate c WHERE n.id=c.id RETURNING n.id,n.chat_id,n.body,n.attempts,n.lease_token`).Scan(
		&m.ID, &m.ChatID, &m.Body, &m.Attempts, &m.Token)
	if errors.Is(err, pgx.ErrNoRows) {
		return notification.Message{}, false, nil
	}
	return m, err == nil, err
}

// MarkSent acknowledges only the current delivery lease.
func (s *Store) MarkSent(ctx context.Context, m notification.Message) error {
	_, err := s.pool.Exec(ctx, `UPDATE notification_outbox SET sent_at=now(),lease_until=NULL,last_error=''
		WHERE id=$1 AND lease_token=$2 AND sent_at IS NULL AND dead_at IS NULL`, m.ID, m.Token)
	return err
}

// RetryNotification schedules another attempt or marks permanent failures dead.
func (s *Store) RetryNotification(ctx context.Context, m notification.Message, delay time.Duration, kind string, permanent bool) error {
	_, err := s.pool.Exec(ctx, `UPDATE notification_outbox SET lease_until=NULL,
		next_attempt_at=now()+make_interval(secs=>$3),last_error=$4,
		dead_at=CASE WHEN $5 THEN now() ELSE NULL END
		WHERE id=$1 AND lease_token=$2 AND sent_at IS NULL AND dead_at IS NULL`, m.ID, m.Token, delay.Seconds(), kind, permanent)
	return err
}
