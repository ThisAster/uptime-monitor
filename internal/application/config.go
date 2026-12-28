package application

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type config struct {
	token       string
	sqlitePath  string
	httpAddr    string
	workers     int
	maxMonitors int
	retention   time.Duration
}

func loadConfig(migrate bool) (config, error) {
	cfg := config{token: strings.TrimSpace(os.Getenv("TELEGRAM_BOT_TOKEN")), sqlitePath: sqlitePath(), httpAddr: healthAddress()}
	if !migrate && cfg.token == "" {
		return config{}, errors.New("TELEGRAM_BOT_TOKEN is required")
	}
	if _, _, err := net.SplitHostPort(cfg.httpAddr); err != nil {
		return config{}, errors.New("HTTP_ADDR must be host:port")
	}
	var err error
	if cfg.workers, err = envInt("CHECK_WORKERS", 20, 1, 100); err != nil {
		return config{}, err
	}
	if cfg.maxMonitors, err = envInt("MAX_MONITORS_PER_USER", 20, 1, 100); err != nil {
		return config{}, err
	}
	days, err := envInt("HISTORY_RETENTION_DAYS", 30, 1, 365)
	if err != nil {
		return config{}, err
	}
	cfg.retention = time.Duration(days) * 24 * time.Hour
	return cfg, nil
}

func sqlitePath() string {
	if path := os.Getenv("SQLITE_PATH"); path != "" {
		return path
	}
	if dir := os.Getenv("DATA_DIR"); dir != "" {
		return filepath.Join(dir, "uptime.db")
	}
	return filepath.Join("data", "uptime.db")
}

func healthAddress() string {
	if value := os.Getenv("HTTP_ADDR"); value != "" {
		return value
	}
	if port := os.Getenv("PORT"); port != "" {
		return net.JoinHostPort("0.0.0.0", port)
	}
	return "127.0.0.1:8080"
}

func envInt(name string, fallback, minValue, maxValue int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < minValue || n > maxValue {
		return 0, fmt.Errorf("%s must be between %d and %d", name, minValue, maxValue)
	}
	return n, nil
}
