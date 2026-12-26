package notification

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

type deliveryStore struct {
	sent      bool
	delay     time.Duration
	permanent bool
	kind      string
}

func (s *deliveryStore) ClaimNotification(context.Context) (Message, bool, error) {
	return Message{ID: 1, ChatID: 2, Body: "test", Attempts: 3, Token: 1}, true, nil
}
func (s *deliveryStore) MarkSent(context.Context, Message) error { s.sent = true; return nil }
func (s *deliveryStore) RetryNotification(_ context.Context, _ Message, d time.Duration, kind string, permanent bool) error {
	s.delay = d
	s.kind = kind
	s.permanent = permanent
	return nil
}

type testSender struct{ err error }

func (s testSender) Send(context.Context, int64, string) error { return s.err }

func TestDeliveryOutcome(t *testing.T) {
	tests := []struct {
		name            string
		err             error
		sent, permanent bool
		delay, global   time.Duration
	}{
		{name: "success", sent: true, global: time.Second},
		{name: "rate limit", err: &DeliveryError{Kind: "rate_limit", RetryAfter: 90 * time.Second}, delay: 90 * time.Second, global: 90 * time.Second},
		{name: "blocked bot", err: &DeliveryError{Kind: "forbidden", Permanent: true}, permanent: true, delay: 8 * time.Second, global: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &deliveryStore{}
			worker := NewWorker(store, testSender{err: tt.err}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			delay, err := worker.DeliverOne(t.Context())
			if err != nil {
				t.Fatalf("DeliverOne(%s) error = %v", tt.name, err)
			}
			if store.sent != tt.sent || store.permanent != tt.permanent || store.delay != tt.delay || delay != tt.global {
				t.Errorf("DeliverOne(%s) = (%+v, global=%v), want sent=%t permanent=%t delay=%v global=%v", tt.name, store, delay, tt.sent, tt.permanent, tt.delay, tt.global)
			}
		})
	}
}

func TestRetryDelayIsBounded(t *testing.T) {
	if got := retryDelay(1000000); got != time.Hour {
		t.Errorf("retryDelay(1000000) = %v, want 1h", got)
	}
}
