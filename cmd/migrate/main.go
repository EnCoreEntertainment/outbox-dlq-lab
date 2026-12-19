package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"outbox-dlq-lab/internal/config"
	"outbox-dlq-lab/internal/logging"
	"outbox-dlq-lab/internal/migrate"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		logging.New("info").Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	logger := logging.New(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	applied, err := migrate.Run(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("migration failed", "error", err)
		os.Exit(1)
	}
	logger.Info("migrations complete", "newly_applied", applied)
}
