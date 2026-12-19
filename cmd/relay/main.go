package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/config"
	"outbox-dlq-lab/internal/logging"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/relay"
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

	reg := metrics.New("relay")
	r := relay.New(st.Pool(), relay.Options{
		BatchSize:   cfg.OutboxBatchSize,
		MaxAttempts: cfg.OutboxMaxAttempts,
		BackoffBase: cfg.OutboxBackoffBase,
	}, logger, reg)

	admin := startAdmin(cfg.RelayMetricsAddr, "relay", st, reg, logger, cfg.ShutdownTimeout)
	defer admin.shutdown()

	topo := broker.Topology{Prefix: cfg.TopologyPrefix}
	var conn *amqp.Connection
	var pub *broker.Publisher

	closeBroker := func() {
		if pub != nil {
			pub.Close()
			pub = nil
		}
		if conn != nil {
			_ = conn.Close()
			conn = nil
		}
	}
	defer closeBroker()

	for ctx.Err() == nil {
		if pub == nil || pub.Closed() {
			closeBroker()
			conn, err = broker.Connect(cfg.RabbitMQURL)
			if err != nil {
				logger.Warn("relay: rabbitmq unavailable; retrying", "error", err)
				sleepCtx(ctx, cfg.RelayReconnectInterval)
				continue
			}
			ch, chErr := conn.Channel()
			if chErr != nil {
				logger.Warn("relay: cannot open declare channel", "error", chErr)
				closeBroker()
				sleepCtx(ctx, cfg.RelayReconnectInterval)
				continue
			}
			declErr := broker.DeclareTopology(ch, topo, cfg.RetryTTLs)
			_ = ch.Close()
			if declErr != nil {
				logger.Warn("relay: cannot declare topology", "error", declErr)
				closeBroker()
				sleepCtx(ctx, cfg.RelayReconnectInterval)
				continue
			}
			pub, err = broker.NewPublisher(conn, topo.EventsExchange(), cfg.OutboxPublishTimeout)
			if err != nil {
				logger.Warn("relay: cannot create publisher", "error", err)
				closeBroker()
				sleepCtx(ctx, cfg.RelayReconnectInterval)
				continue
			}
			logger.Info("relay connected to rabbitmq", "exchange", topo.EventsExchange())
		}

		processed, runErr := r.RunOnce(ctx, pub)
		if runErr != nil {
			if ctx.Err() != nil {
				break
			}
			if errors.Is(runErr, broker.ErrUnavailable) {
				logger.Warn("relay: broker unavailable during publish; reconnecting",
					"published_before_failure", processed, "error", runErr)
				closeBroker()
				sleepCtx(ctx, cfg.RelayReconnectInterval)
				continue
			}
			logger.Error("relay batch failed", "processed", processed, "error", runErr)
			sleepCtx(ctx, cfg.OutboxPollInterval)
			continue
		}
		if processed > 0 {
			// There may be more rows waiting: continue draining immediately.
			continue
		}
		sleepCtx(ctx, cfg.OutboxPollInterval)
	}
	logger.Info("relay stopped")
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

type adminServer struct {
	srv     *http.Server
	logger  *slog.Logger
	timeout time.Duration
	once    sync.Once
}

func (a *adminServer) shutdown() {
	if a == nil || a.srv == nil {
		return
	}
	a.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), a.timeout)
		defer cancel()
		if err := a.srv.Shutdown(ctx); err != nil {
			a.logger.Warn("admin server shutdown failed", "error", err)
		}
	})
}

func startAdmin(addr, service string, st *store.Store, reg *metrics.Registry, logger *slog.Logger, timeout time.Duration) *adminServer {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","service":"` + service + `"}` + "\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := st.Ping(ctx); err != nil {
			http.Error(w, `{"error":"database unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ready"}` + "\n"))
	})
	mux.Handle("GET /metrics", reg.Handler())
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	a := &adminServer{srv: srv, logger: logger, timeout: timeout}
	go func() {
		logger.Info("admin server listening", "service", service, "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("admin server failed", "service", service, "error", err)
		}
	}()
	return a
}
