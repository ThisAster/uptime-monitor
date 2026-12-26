package bot

import (
	"context"
	"errors"
	"time"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"

	"uptime-monitor/internal/notification"
)

// Sender delivers outbox messages through Telegram.
type Sender struct{ client *bot.Bot }

// NewSender uses an initialized Telegram client.
func NewSender(client *bot.Bot) *Sender { return &Sender{client: client} }

// Send delivers plain text and maps API errors to safe retry information.
func (s *Sender) Send(ctx context.Context, chatID int64, text string) error {
	_, err := s.client.SendMessage(ctx, &bot.SendMessageParams{
		ChatID: chatID, Text: text, LinkPreviewOptions: &models.LinkPreviewOptions{IsDisabled: bot.True()},
	})
	if err == nil {
		return nil
	}
	return classify(err)
}

func classify(err error) *notification.DeliveryError {
	var rateLimit *bot.TooManyRequestsError
	switch {
	case errors.As(err, &rateLimit):
		return &notification.DeliveryError{Kind: "rate_limit", RetryAfter: time.Duration(rateLimit.RetryAfter) * time.Second}
	case errors.Is(err, bot.ErrorForbidden):
		return &notification.DeliveryError{Kind: "forbidden", Permanent: true}
	case errors.Is(err, bot.ErrorBadRequest), errors.Is(err, bot.ErrorNotFound):
		return &notification.DeliveryError{Kind: "invalid_destination", Permanent: true}
	case errors.Is(err, bot.ErrorUnauthorized):
		return &notification.DeliveryError{Kind: "unauthorized", RetryAfter: time.Minute}
	default:
		return &notification.DeliveryError{Kind: "network"}
	}
}
