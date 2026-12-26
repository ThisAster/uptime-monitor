// Package monitor manages website checks and availability transitions.
package monitor

import "time"

// User is the owner of monitors in a private Telegram chat.
type User struct {
	ID         int64 `json:"id"`
	TelegramID int64 `json:"telegram_id"`
	ChatID     int64 `json:"chat_id"`
}

// CheckRecord is record for last history
type CheckRecord struct {
	CheckedAt  time.Time
	StatusCode int
	Latency    time.Duration
	Success    bool
	ErrorKind  string
}

// Status is the last confirmed availability state.
type Status string

const (
	Unknown Status = "UNKNOWN"
	Up      Status = "UP"
	Down    Status = "DOWN"
)

// Monitor contains persisted configuration, state, and a fencing token for checks.
type Monitor struct {
	ID             int64
	UserID         int64
	URL            string
	Host           string
	Interval       time.Duration
	Timeout        time.Duration
	Enabled        bool
	Status         Status
	Failures       int
	Successes      int
	FirstFailureAt *time.Time
	LastCheckedAt  *time.Time
	NextCheckAt    time.Time
	LastStatusCode int
	LastLatency    time.Duration
	LastError      string
	ExpectedMin    int
	ExpectedMax    int
	Token          int64
}

// Result describes one check. Latency measures time to response headers.
type Result struct {
	CheckedAt  time.Time
	Latency    time.Duration
	StatusCode int
	Success    bool
	ErrorKind  string
}

// Transition applies the three-failure/two-success policy without doing I/O.
// The returned event is empty unless an incident starts or recovers.
func Transition(m Monitor, r Result) (Monitor, string) {
	previous := m.Status
	if r.Success {
		m.Failures = 0
		m.FirstFailureAt = nil
		m.Successes = min(m.Successes+1, 2)
		if m.Status == Unknown || m.Successes >= 2 {
			m.Status = Up
		}
	} else {
		m.Successes = 0
		if m.Failures == 0 {
			m.FirstFailureAt = &r.CheckedAt
		}
		m.Failures = min(m.Failures+1, 3)
		if m.Failures >= 3 {
			m.Status = Down
		}
	}
	if previous != Down && m.Status == Down {
		return m, "down"
	}
	if previous == Down && m.Status == Up {
		return m, "up"
	}
	return m, ""
}
