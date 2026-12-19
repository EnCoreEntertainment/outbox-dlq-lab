package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"outbox-dlq-lab/internal/config"
	"outbox-dlq-lab/internal/logging"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/mocktarget"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		logging.New("info").Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	logger := logging.New(cfg.LogLevel)
	reg := metrics.New("mock-target")
	target := mocktarget.New(cfg.WebhookSecret, int64(cfg.FailFirstN), logger, reg)

	srv := &http.Server{
		Addr:              cfg.MockTargetAddr,
		Handler:           target.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("mock-target listening", "addr", cfg.MockTargetAddr, "fail_first_n", cfg.FailFirstN)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down mock-target")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("mock-target shutdown failed", "error", err)
			os.Exit(1)
		}
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("mock-target server error", "error", err)
			os.Exit(1)
		}
	}
}
