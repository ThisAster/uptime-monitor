package application

import "testing"

func TestConfigRequiresTokenOnlyForBot(t *testing.T) {
	t.Setenv("SQLITE_PATH", "")
	t.Setenv("DATA_DIR", "")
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
	if err != nil || cfg.workers != 20 || cfg.sqlitePath != "data/uptime.db" {
		t.Errorf("loadConfig(migrate) = (%+v,%v), want default workers, SQLite path, and no error", cfg, err)
	}
	t.Setenv("CHECK_WORKERS", "0")
	if _, err := loadConfig(true); err == nil {
		t.Error("loadConfig(workers=0) = nil error, want error")
	}
}

func TestSQLitePathUsesPersistentDataDirectory(t *testing.T) {
	t.Setenv("SQLITE_PATH", "")
	t.Setenv("DATA_DIR", "/app/data")
	if got := sqlitePath(); got != "/app/data/uptime.db" {
		t.Errorf("sqlitePath(DATA_DIR=/app/data) = %q, want /app/data/uptime.db", got)
	}
	custom := t.TempDir() + "/custom.db"
	t.Setenv("SQLITE_PATH", custom)
	if got := sqlitePath(); got != custom {
		t.Errorf("sqlitePath(SQLITE_PATH=%q) = %q, want %q", custom, got, custom)
	}
}

func TestHealthAddressUsesPlatformPort(t *testing.T) {
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("PORT", "3000")
	if got := healthAddress(); got != "0.0.0.0:3000" {
		t.Errorf("healthAddress() = %q, want 0.0.0.0:3000", got)
	}
}
