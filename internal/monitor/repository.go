package monitor

import "context"

// Repository provides idempotent registration for private Telegram chats.
type Repository interface {
	CreateUser(ctx context.Context, telegramID int64) error
}

// Store scopes every user operation to the Telegram owner ID.
type Store interface {
	AddMonitor(ctx context.Context, telegramID int64, m Monitor, limit int) (Monitor, error)
	ListMonitors(ctx context.Context, telegramID int64) ([]Monitor, error)
	Monitor(ctx context.Context, telegramID, id int64) (Monitor, error)
	SetEnabled(ctx context.Context, telegramID, id int64, enabled bool) error
	DeleteMonitor(ctx context.Context, telegramID, id int64) error
	History(ctx context.Context, telegramID, id int64) ([]CheckRecord, error)
}
