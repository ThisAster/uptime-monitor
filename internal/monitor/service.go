package monitor

import (
	"context"
	"errors"
	"time"
)

// UserService registers Telegram users.
type UserService struct {
	repo Repository
}

// NewUserService creates a registration service.
func NewUserService(repo Repository) *UserService {
	return &UserService{repo: repo}
}

// RegisterUser creates a user if they have not registered yet.
func (s *UserService) RegisterUser(ctx context.Context, telegramID int64) error {
	return s.repo.CreateUser(ctx, telegramID)
}

var (
	ErrNotFound        = errors.New("monitor not found")
	ErrLimit           = errors.New("monitor limit reached")
	ErrInvalidURL      = errors.New("invalid or unsafe URL")
	ErrInvalidInterval = errors.New("interval must be between 60 and 86400 seconds")
)

// Service validates monitor configuration before accessing the store.
type Service struct {
	store Store
	limit int
}

// NewService creates a monitor service with a per-user limit.
func NewService(store Store, limit int) *Service {
	return &Service{store: store, limit: limit}
}

// Add creates an HTTP monitor. Adding the same URL again returns its existing ID.
func (s *Service) Add(ctx context.Context, telegramID int64, rawURL string, interval time.Duration) (Monitor, error) {
	u, err := ParseURL(rawURL)
	if err != nil {
		return Monitor{}, err
	}
	if interval < time.Minute || interval > 24*time.Hour || interval%time.Second != 0 {
		return Monitor{}, ErrInvalidInterval
	}
	return s.store.AddMonitor(ctx, telegramID, Monitor{
		URL: u.String(), Host: u.Hostname(), Interval: interval,
		Timeout: 10 * time.Second, ExpectedMin: 200, ExpectedMax: 299,
	}, s.limit)
}

// List returns the caller's monitors.
func (s *Service) List(ctx context.Context, telegramID int64) ([]Monitor, error) {
	return s.store.ListMonitors(ctx, telegramID)
}

// Find returns a monitor owned by the caller.
func (s *Service) Find(ctx context.Context, telegramID, id int64) (Monitor, error) {
	return s.store.Monitor(ctx, telegramID, id)
}

// SetEnabled pauses or resumes a monitor owned by the caller.
func (s *Service) SetEnabled(ctx context.Context, telegramID, id int64, enabled bool) error {
	return s.store.SetEnabled(ctx, telegramID, id, enabled)
}

// Delete removes a monitor owned by the caller.
func (s *Service) Delete(ctx context.Context, telegramID, id int64) error {
	return s.store.DeleteMonitor(ctx, telegramID, id)
}

func (s *Service) History(ctx context.Context, telegramID, id int64) ([]CheckRecord, error) {
	return s.store.History(ctx, telegramID, id)
}
