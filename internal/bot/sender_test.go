package bot

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-telegram/bot"

	"uptime-monitor/internal/notification"
)

func TestSenderMapsTelegramRateLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, err := w.Write([]byte(`{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":42}}`))
		if err != nil {
			t.Errorf("write fake Telegram response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	client, err := bot.New("123:test-token", bot.WithSkipGetMe(), bot.WithServerURL(server.URL), bot.WithHTTPClient(time.Second, server.Client()))
	if err != nil {
		t.Fatalf("create fake Telegram client: %v", err)
	}
	err = NewSender(client).Send(t.Context(), 123, "outage")
	var failure *notification.DeliveryError
	if !errors.As(err, &failure) {
		t.Fatalf("Send(429) error = %v, want DeliveryError", err)
	}
	if failure.RetryAfter != 42*time.Second || failure.Permanent {
		t.Errorf("Send(429) = %+v, want retry after 42s and non-permanent", failure)
	}
}
