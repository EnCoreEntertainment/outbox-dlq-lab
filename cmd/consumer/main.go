package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/config"
	"outbox-dlq-lab/internal/consumer"
	"outbox-dlq-lab/internal/logging"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/store"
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

	st, err := store.ConnectWithRetry(ctx, cfg.DatabaseURL, 30*time.Second)
	if err != nil {
		logger.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer st.Close()

	reg := metrics.New("consumer")
	topo := broker.Topology{Prefix: cfg.TopologyPrefix}
	cons := consumer.New(st, consumer.Options{
		Name:          cfg.ConsumerName,
		Topology:      topo,
		MaxAttempts:   cfg.ConsumerMaxAttempts,
		Prefetch:      cfg.ConsumerPrefetch,
		TargetURL:     cfg.MockTargetURL,
		WebhookSecret: cfg.WebhookSecret,
		TargetTimeout: cfg.MockTargetTimeout,
		FailFirstN:    int64(cfg.FailFirstN),
	}, logger, reg)

	adminSrv := &http.Server{
		Addr:              cfg.ConsumerAdminAddr,
		Handler:           cons.HTTPHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("consumer admin listening", "addr", cfg.ConsumerAdminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("consumer admin server failed", "error", err)
		}
	}()

	for ctx.Err() == nil {
		conn, dialErr := broker.Connect(cfg.RabbitMQURL)
		if dialErr != nil {
			logger.Warn("consumer: rabbitmq unavailable; retrying", "error", dialErr)
			sleepCtx(ctx, cfg.RelayReconnectInterval)
			continue
		}
		ch, chErr := conn.Channel()
		if chErr != nil {
			logger.Warn("consumer: cannot open channel", "error", chErr)
			_ = conn.Close()
			sleepCtx(ctx, cfg.RelayReconnectInterval)
			continue
		}
		if declErr := broker.DeclareTopology(ch, topo, cfg.RetryTTLs); declErr != nil {
			logger.Warn("consumer: cannot declare topology", "error", declErr)
			_ = ch.Close()
			_ = conn.Close()
			sleepCtx(ctx, cfg.RelayReconnectInterval)
			continue
		}
		dlqPub, pubErr := broker.NewPublisher(conn, "", cfg.OutboxPublishTimeout)
		if pubErr != nil {
			logger.Warn("consumer: cannot create DLQ publisher", "error", pubErr)
			_ = ch.Close()
			_ = conn.Close()
			sleepCtx(ctx, cfg.RelayReconnectInterval)
			continue
		}

		logger.Info("consumer connected to rabbitmq", "queue", topo.EventsQueue())
		consumeErr := cons.Consume(ctx, ch, dlqPub)
		dlqPub.Close()
		_ = ch.Close()
		_ = conn.Close()

		if ctx.Err() != nil {
			break
		}
		logger.Warn("consumer: connection lost; reconnecting", "error", consumeErr)
		sleepCtx(ctx, cfg.RelayReconnectInterval)
	}

	logger.Info("consumer stopping")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := adminSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("consumer admin shutdown failed", "error", err)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
