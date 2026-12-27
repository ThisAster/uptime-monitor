package application

import "testing"

func TestConfigRequiresTokenOnlyForBot(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/uptime")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	t.Setenv("CHECK_WORKERS", "")
	t.Setenv("MAX_MONITORS_PER_USER", "")
	t.Setenv("HISTORY_RETENTION_DAYS", "")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("PORT", "")
	if _, err := loadConfig(false); err == nil {
		t.Error("loadConfig(bot) = nil error without token, want error")
	}
	cfg, err := loadConfig(true)
	if err != nil || cfg.workers != 20 {
		t.Errorf("loadConfig(migrate) = (%+v,%v), want default workers and no error", cfg, err)
	}
	t.Setenv("CHECK_WORKERS", "0")
	if _, err := loadConfig(true); err == nil {
		t.Error("loadConfig(workers=0) = nil error, want error")
	}
}

func TestHealthAddressUsesPlatformPort(t *testing.T) {
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("PORT", "3000")
	if got := healthAddress(); got != "0.0.0.0:3000" {
		t.Errorf("healthAddress() = %q, want 0.0.0.0:3000", got)
	}
}
