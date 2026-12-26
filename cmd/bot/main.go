package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-telegram/bot"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	telegram "uptime-monitor/internal/bot"
	"uptime-monitor/internal/monitor"
	"uptime-monitor/internal/notification"
	"uptime-monitor/internal/postgres"
	"uptime-monitor/migrations"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("application stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	migrate := flag.Bool("migrate", false, "apply database migrations and exit")
	healthcheck := flag.Bool("healthcheck", false, "check the local readiness endpoint and exit")
	flag.Parse()
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}
	if *healthcheck {
		return checkHealth()
	}
	cfg, err := loadConfig(*migrate)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	poolConfig, err := pgxpool.ParseConfig(cfg.databaseURL)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	// Network checks do not hold database connections; keep the pool bounded
	// independently of the worker count and leave capacity for administration.
	poolConfig.MaxConns = int32(min(cfg.workers+5, 30))
	poolConfig.ConnConfig.ConnectTimeout = 5 * time.Second
	poolConfig.ConnConfig.RuntimeParams["application_name"] = "uptime-monitor"
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return fmt.Errorf("create database pool: %w", err)
	}
	defer pool.Close()
	startupCtx, stopStartup := context.WithTimeout(ctx, 2*time.Minute)
	defer stopStartup()
	if err := pool.Ping(startupCtx); err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	if *migrate {
		if err := migrations.Apply(startupCtx, pool); err != nil {
			return err
		}
		logger.Info("migrations applied")
		return nil
	}
	if err := migrations.Verify(startupCtx, pool); err != nil {
		return err
	}
	stopStartup()
	store := postgres.New(pool)
	checker := monitor.NewChecker()
	defer checker.Close()
	runner := monitor.NewRunner(store, checker, cfg.workers, logger)
	handler := telegram.NewHandler(monitor.NewUserService(store), monitor.NewService(store, cfg.maxMonitors), logger)
	b, err := bot.New(cfg.token,
		bot.WithDefaultHandler(handler.Handle), bot.WithNotAsyncHandlers(), bot.WithWorkers(4),
		bot.WithUpdatesChannelCap(0), bot.WithAllowedUpdates(bot.AllowedUpdates{"message"}),
		bot.WithHTTPClient(30*time.Second, &http.Client{Timeout: 35 * time.Second}),
		bot.WithCheckInitTimeout(10*time.Second), bot.WithErrorsHandler(func(err error) {
			// Library errors may contain the token-bearing request URL or update text.
			logger.Warn("telegram polling error", "error_type", fmt.Sprintf("%T", err))
		}))
	if err != nil {
		return errors.New("initialize Telegram: verify TELEGRAM_BOT_TOKEN and connectivity")
	}
	notifier := notification.NewWorker(store, telegram.NewSender(b), logger)
	listener, err := net.Listen("tcp", cfg.httpAddr)
	if err != nil {
		return fmt.Errorf("listen health endpoint: %w", err)
	}
	server := &http.Server{
		Handler: healthHandler(store, runner), ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
	}
	var wg sync.WaitGroup
	wg.Go(func() { runner.Run(ctx) })
	wg.Go(func() { notifier.Run(ctx) })
	wg.Go(func() { maintenance(ctx, store, cfg.retention, logger) })
	wg.Go(func() { b.Start(ctx); cancel() })
	serverErrors := make(chan error, 1) // One server exit is reported exactly once.
	wg.Go(func() {
		err := server.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- err
		}
		cancel()
	})
	logger.Info("uptime monitor started", "workers", cfg.workers, "http_addr", cfg.httpAddr)
	<-ctx.Done()
	shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Warn("health server shutdown failed", "error", err)
		if closeErr := server.Close(); closeErr != nil {
			logger.Warn("health server close failed", "error", closeErr)
		}
	}
	wg.Wait() // HTTP, Telegram and database calls all have cancellation and deadlines.
	select {
	case err := <-serverErrors:
		return err
	default:
	}
	logger.Info("uptime monitor stopped")
	return nil
}

func maintenance(ctx context.Context, store *postgres.Store, retention time.Duration, logger *slog.Logger) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		cleanupCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := store.Cleanup(cleanupCtx, retention)
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Error("history cleanup failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
