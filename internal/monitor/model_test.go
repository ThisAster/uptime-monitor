package monitor

import (
	"testing"
	"time"
)

func TestTransitionOutageAndRecovery(t *testing.T) {
	m := Monitor{Status: Unknown}
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		success bool
		status  Status
		event   string
	}{
		{true, Up, ""}, {false, Up, ""}, {true, Up, ""},
		{false, Up, ""}, {false, Up, ""}, {false, Down, "down"}, {false, Down, ""},
		{true, Down, ""}, {false, Down, ""}, {true, Down, ""}, {true, Up, "up"}, {true, Up, ""},
	}
	for i, tt := range tests {
		var event string
		m, event = Transition(m, Result{CheckedAt: started.Add(time.Duration(i) * time.Minute), Success: tt.success})
		if m.Status != tt.status || event != tt.event {
			t.Errorf("Transition(step=%d, success=%t) = (%s,%q), want (%s,%q)", i, tt.success, m.Status, event, tt.status, tt.event)
		}
		if i == 5 && (m.FirstFailureAt == nil || !m.FirstFailureAt.Equal(started.Add(3*time.Minute))) {
			t.Errorf("Transition(third failure).FirstFailureAt = %v, want %v", m.FirstFailureAt, started.Add(3*time.Minute))
		}
	}
}

func TestTransitionInitiallyDown(t *testing.T) {
	m := Monitor{Status: Unknown}
	for i := range 3 {
		var event string
		m, event = Transition(m, Result{CheckedAt: time.Now()})
		if i < 2 && (m.Status != Unknown || event != "") {
			t.Errorf("Transition(initial failure %d) = (%s,%q), want (UNKNOWN,empty)", i, m.Status, event)
		}
		if i == 2 && (m.Status != Down || event != "down") {
			t.Errorf("Transition(initial third failure) = (%s,%q), want (DOWN,down)", m.Status, event)
		}
	}
}
