// Package bot adapts Telegram messages to application services.
package bot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"

	"uptime-monitor/internal/monitor"
)

const help = `Я слежу за доступностью сайтов и сообщаю о сбоях.

/add https://example.com [интервал_в_секундах]
/list [страница] — ваши мониторы
/status ID — состояние и последняя проверка
/pause ID — приостановить
/resume ID — возобновить
/delete ID — удалить
/history ID — последние пять проверок
/help — помощь

Интервал: 60–86400 секунд, по умолчанию 60. Таймаут: 10 секунд.
Успех: HTTP 200–299 после перенаправлений.
Сбой подтверждается после 3 ошибок, восстановление — после 2 успехов.`

// Handler translates private-chat commands into service calls.
type Handler struct {
	users    *monitor.UserService
	monitors *monitor.Service
	logger   *slog.Logger
}

// NewHandler creates command handlers sharing application services.
func NewHandler(users *monitor.UserService, monitors *monitor.Service, logger *slog.Logger) *Handler {
	return &Handler{users: users, monitors: monitors, logger: logger}
}

// Handle ignores non-message updates and refuses commands outside private chats.
func (h *Handler) Handle(ctx context.Context, b *bot.Bot, update *models.Update) {
	if update == nil || update.Message == nil || update.Message.From == nil || update.Message.Text == "" {
		return
	}
	m := update.Message
	if m.Chat.Type != models.ChatTypePrivate || m.Chat.ID != m.From.ID {
		return
	}
	commandCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	reply, err := h.Execute(commandCtx, m.From.ID, m.Text)
	cancel()
	if err != nil {
		reply = userError(err)
		if reply == "Не удалось выполнить команду. Попробуйте позже." {
			h.logger.Error("command failed", "error", err)
		}
	}
	sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for i, part := range splitReply(reply) {
		if i > 0 {
			timer := time.NewTimer(time.Second)
			select {
			case <-sendCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		_, err := b.SendMessage(sendCtx, &bot.SendMessageParams{
			ChatID: m.Chat.ID, Text: part, LinkPreviewOptions: &models.LinkPreviewOptions{IsDisabled: bot.True()},
		})
		if err != nil {
			h.logger.Warn("command reply failed", "kind", classify(err).Kind)
			return
		}
	}
}

// Execute handles a command for an authenticated private-chat sender.
func (h *Handler) Execute(ctx context.Context, telegramID int64, text string) (string, error) {
	parts := strings.Fields(text)
	if len(parts) == 0 {
		return help, nil
	}
	command, _, _ := strings.Cut(strings.ToLower(parts[0]), "@")
	if err := h.users.RegisterUser(ctx, telegramID); err != nil {
		return "", err
	}
	switch command {
	case "/start", "/help":
		return help, nil
	case "/add":
		if len(parts) < 2 || len(parts) > 3 {
			return "Формат: /add https://example.com [интервал_в_секундах]", nil
		}
		seconds := int64(60)
		if len(parts) == 3 {
			parsed, err := strconv.ParseInt(parts[2], 10, 32)
			if err != nil || parsed < 60 || parsed > 86400 {
				return "", monitor.ErrInvalidInterval
			}
			seconds = parsed
		}
		m, err := h.monitors.Add(ctx, telegramID, parts[1], time.Duration(seconds)*time.Second)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Монитор #%d: %s\nИнтервал: %s\n/status %d", m.ID, m.URL, m.Interval, m.ID), nil
	case "/list":
		page := 1
		if len(parts) > 2 {
			return "Формат: /list [страница]", nil
		}
		if len(parts) == 2 {
			parsed, err := strconv.Atoi(parts[1])
			if err != nil || parsed < 1 {
				return "Номер страницы должен быть положительным числом.", nil
			}
			page = parsed
		}
		monitors, err := h.monitors.List(ctx, telegramID)
		if err != nil {
			return "", err
		}
		if len(monitors) == 0 {
			return "Мониторов пока нет. Добавьте сайт: /add https://example.com", nil
		}
		pages := (len(monitors) + 9) / 10
		if page > pages {
			return fmt.Sprintf("Всего страниц: %d. Используйте /list 1.", pages), nil
		}
		lines := []string{fmt.Sprintf("Мониторы · страница %d/%d", page, pages)}
		for _, m := range monitors[(page-1)*10 : min(page*10, len(monitors))] {
			urlText := []rune(m.URL)
			if len(urlText) > 90 {
				urlText = append(urlText[:90], '…')
			}
			lines = append(lines, fmt.Sprintf("#%d · %s · %s\n%s", m.ID, displayStatus(m, time.Now()), string(urlText), lastChecked(m)))
		}
		if page < pages {
			lines = append(lines, fmt.Sprintf("Следующая страница: /list %d", page+1))
		}
		return strings.Join(lines, "\n\n"), nil
	case "/status", "/history", "/pause", "/resume", "/delete":
		if len(parts) != 2 {
			return "Укажите ID монитора: " + command + " 1", nil
		}
		id, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || id <= 0 {
			return "ID должен быть положительным числом.", nil
		}
		return h.monitorCommand(ctx, telegramID, id, command)
	default:
		return "Неизвестная команда.\n\n" + help, nil
	}
}

func (h *Handler) monitorCommand(ctx context.Context, userID, id int64, command string) (string, error) {
	switch command {
	case "/pause", "/resume":
		if err := h.monitors.SetEnabled(ctx, userID, id, command == "/resume"); err != nil {
			return "", err
		}
		if command == "/pause" {
			return "Монитор приостановлен.", nil
		}
		return "Монитор включён. Ожидается новая проверка.", nil
	case "/delete":
		if err := h.monitors.Delete(ctx, userID, id); err != nil {
			return "", err
		}
		return "Монитор удалён.", nil
	case "/history":
		records, err := h.monitors.History(ctx, userID, id)
		if err != nil {
			return "", err
		}
		if len(records) == 0 {
			return "Проверок не было", nil
		}

		lines := []string{fmt.Sprintf("Последние проверки монитора #%d:", id)}
		for _, record := range records {
			state := "Ошибка"
			if record.Success {
				state = "Успех"
			}

			lines = append(lines, fmt.Sprintf(
				"%s UTC · %s · HTTP %d · %d мс",
				record.CheckedAt.UTC().Format("02.01.2006 15:04:05"),
				state,
				record.StatusCode,
				record.Latency.Milliseconds(),
			))
		}
		return strings.Join(lines, "\n"), nil
	default:
		m, err := h.monitors.Find(ctx, userID, id)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("#%d %s\nСостояние: %s\n%s\nHTTP: %d · %d мс\nПоследняя ошибка: %s\nИнтервал: %s",
			m.ID, m.URL, displayStatus(m, time.Now()), lastChecked(m), m.LastStatusCode, m.LastLatency.Milliseconds(), m.LastError, m.Interval), nil
	}
}

func displayStatus(m monitor.Monitor, now time.Time) string {
	if !m.Enabled {
		return "PAUSED"
	}
	if m.LastCheckedAt != nil && now.Sub(*m.LastCheckedAt) > 2*m.Interval+m.Timeout {
		return string(m.Status) + " (данные устарели)"
	}
	return string(m.Status)
}

func lastChecked(m monitor.Monitor) string {
	if m.LastCheckedAt == nil {
		return "Проверок пока не было"
	}
	return "Проверено: " + m.LastCheckedAt.UTC().Format("02.01.2006 15:04:05") + " UTC"
}

func userError(err error) string {
	switch {
	case errors.Is(err, monitor.ErrNotFound):
		return "Монитор не найден. Проверьте /list."
	case errors.Is(err, monitor.ErrLimit):
		return "Достигнут лимит мониторов. Удалите один через /delete ID."
	case errors.Is(err, monitor.ErrInvalidURL):
		return "Нужен публичный HTTP/HTTPS-адрес без логина, пароля и фрагмента (#)."
	case errors.Is(err, monitor.ErrInvalidInterval):
		return "Интервал должен быть целым числом от 60 до 86400 секунд."
	default:
		return "Не удалось выполнить команду. Попробуйте позже."
	}
}

func splitReply(text string) []string {
	// Leave room below Telegram's limit and never split a Unicode code point.
	runes := []rune(text)
	var parts []string
	start, units := 0, 0
	for i, r := range runes {
		size := 1
		if r > 0xffff {
			size = 2
		}
		if units+size > 3900 {
			parts = append(parts, string(runes[start:i]))
			start = i
			units = 0
		}
		units += size
	}
	if start < len(runes) {
		parts = append(parts, string(runes[start:]))
	}
	return parts
}
