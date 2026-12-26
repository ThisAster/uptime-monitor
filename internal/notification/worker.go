// Package notification delivers persistent outage events with retry handling.
package notification

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Message is an ordered, leased outbox entry.
type Message struct {
	ID       int64
	ChatID   int64
	Body     string
	Attempts int
	Token    int64
}

// Store persists delivery attempts and fencing tokens.
type Store interface {
	ClaimNotification(context.Context) (Message, bool, error)
	MarkSent(context.Context, Message) error
	RetryNotification(context.Context, Message, time.Duration, string, bool) error
}

// Sender sends a plain-text message. Implementations must respect cancellation.
type Sender interface {
	Send(context.Context, int64, string) error
}

// DeliveryError exposes safe retry metadata without credentials or message text.
type DeliveryError struct {
	Kind       string
	RetryAfter time.Duration
	Permanent  bool
}

func (e *DeliveryError) Error() string { return e.Kind }

// Worker serially sends at most one message per second.
type Worker struct {
	store  Store
	sender Sender
	logger *slog.Logger
}

// NewWorker creates a worker; Run owns its lifetime.
func NewWorker(store Store, sender Sender, logger *slog.Logger) *Worker {
	return &Worker{store: store, sender: sender, logger: logger}
}

// Run delivers pending events until canceled.
func (w *Worker) Run(ctx context.Context) {
	for ctx.Err() == nil {
		delay, err := w.DeliverOne(ctx)
		if err != nil && ctx.Err() == nil {
			w.logger.Error("notification delivery failed", "error", err)
		}
		timer := time.NewTimer(max(time.Second, delay))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// DeliverOne delivers one event and returns the global rate-limit delay.
func (w *Worker) DeliverOne(ctx context.Context) (time.Duration, error) {
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	m, found, err := w.store.ClaimNotification(claimCtx)
	cancel()
	if err != nil || !found {
		return time.Second, err
	}
	sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = w.sender.Send(sendCtx, m.ChatID, m.Body)
	cancel()
	if ctx.Err() != nil {
		return time.Second, ctx.Err()
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err == nil {
		return time.Second, w.store.MarkSent(writeCtx, m)
	}
	failure := &DeliveryError{Kind: "network"}
	var deliveryErr *DeliveryError
	if errors.As(err, &deliveryErr) {
		failure = deliveryErr
	}
	delay := max(retryDelay(m.Attempts), failure.RetryAfter)
	w.logger.Warn("notification deferred", "notification_id", m.ID, "kind", failure.Kind, "permanent", failure.Permanent)
	return max(time.Second, failure.RetryAfter), w.store.RetryNotification(writeCtx, m, delay, failure.Kind, failure.Permanent)
}

func retryDelay(attempts int) time.Duration {
	return min(time.Second*time.Duration(1<<min(max(attempts, 1), 12)), time.Hour)
}
