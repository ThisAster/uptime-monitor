package main

import (
	"flag"
	"log/slog"
	"os"

	"uptime-monitor/internal/application"
)

func main() {
	migrate := flag.Bool("migrate", false, "apply database migrations and exit")
	healthcheck := flag.Bool("healthcheck", false, "check the local readiness endpoint and exit")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := application.Run(logger, *migrate, *healthcheck); err != nil {
		logger.Error("application stopped", "error", err)
		os.Exit(1)
	}
}
