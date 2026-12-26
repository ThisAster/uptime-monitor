package bot

import (
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/go-telegram/bot/models"
)

func TestHandlerIgnoresUnsupportedUpdates(t *testing.T) {
	h := &Handler{}
	for _, update := range []*models.Update{
		nil, {},
		{Message: &models.Message{}},
		{Message: &models.Message{Text: "/start", From: &models.User{ID: 1}, Chat: models.Chat{ID: -2, Type: models.ChatTypeGroup}}},
		{Message: &models.Message{Text: "/start", From: &models.User{ID: 1}, Chat: models.Chat{ID: 2, Type: models.ChatTypePrivate}}},
	} {
		// Nil services/client will panic if the transport dispatches these updates.
		h.Handle(t.Context(), nil, update)
	}
}

func TestSplitReplyKeepsUnicodeAndTelegramLimit(t *testing.T) {
	text := strings.Repeat("🔴", 5000)
	parts := splitReply(text)
	for _, part := range parts {
		if size := len(utf16.Encode([]rune(part))); size > 4096 {
			t.Errorf("splitReply(emoji) part size = %d, want <=4096", size)
		}
	}
	if strings.Join(parts, "") != text {
		t.Error("splitReply(emoji) did not preserve message text")
	}
}
