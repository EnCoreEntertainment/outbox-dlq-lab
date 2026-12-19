package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry holds process-local Prometheus metrics for one binary.
type Registry struct {
	Reg *prometheus.Registry

	HTTPRequests *prometheus.CounterVec
	HTTPDuration *prometheus.HistogramVec

	OrdersCreated prometheus.Counter

	OutboxPublished     prometheus.Counter
	OutboxPublishFailed prometheus.Counter
	OutboxDead          prometheus.Counter
	OutboxBatchSeconds  prometheus.Histogram
	OutboxBatchSize     prometheus.Histogram

	ConsumerProcessed  prometheus.Counter
	ConsumerDuplicates prometheus.Counter
	ConsumerFailures   prometheus.Counter
	ConsumerRetries    prometheus.Counter
	ConsumerDead       prometheus.Counter
	ConsumerDuration   prometheus.Histogram

	MockTargetRequests prometheus.Counter
	MockTargetReceived prometheus.Counter
	MockTargetRejected prometheus.Counter
	MockTargetInjected prometheus.Counter
}

// New builds a registry with Go/process collectors and service metrics.
func New(service string) *Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m := &Registry{
		Reg: reg,
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        "outbox_lab_http_requests_total",
			Help:        "HTTP requests by service, route and status code.",
			ConstLabels: prometheus.Labels{"service": service},
		}, []string{"route", "status"}),
		HTTPDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:        "outbox_lab_http_request_duration_seconds",
			Help:        "HTTP request latency by service and route.",
			ConstLabels: prometheus.Labels{"service": service},
			Buckets:     prometheus.DefBuckets,
		}, []string{"route"}),
		OrdersCreated: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_orders_created_total",
			Help: "Orders created together with an outbox event.",
		}),
		OutboxPublished: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_outbox_published_total",
			Help: "Outbox events published and confirmed by RabbitMQ.",
		}),
		OutboxPublishFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_outbox_publish_failures_total",
			Help: "Outbox publication failures.",
		}),
		OutboxDead: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_outbox_relay_dead_total",
			Help: "Outbox events marked dead by the relay.",
		}),
		OutboxBatchSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "outbox_lab_outbox_relay_batch_duration_seconds",
			Help:    "Duration of one relay batch transaction.",
			Buckets: prometheus.DefBuckets,
		}),
		OutboxBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "outbox_lab_outbox_relay_batch_size",
			Help:    "Number of rows claimed per relay batch.",
			Buckets: []float64{0, 1, 5, 10, 25, 50, 100, 250, 500, 1000},
		}),
		ConsumerProcessed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_consumer_processed_total",
			Help: "Events processed successfully (first time).",
		}),
		ConsumerDuplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_consumer_duplicates_total",
			Help: "Duplicate deliveries skipped via processed_events.",
		}),
		ConsumerFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_consumer_failures_total",
			Help: "Consumer processing failures.",
		}),
		ConsumerRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_consumer_retries_total",
			Help: "Events sent to a retry queue.",
		}),
		ConsumerDead: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_consumer_dead_total",
			Help: "Events moved to the dead-letter queue.",
		}),
		ConsumerDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "outbox_lab_consumer_processing_duration_seconds",
			Help:    "Time spent handling one delivery.",
			Buckets: prometheus.DefBuckets,
		}),
		MockTargetRequests: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_mock_target_requests_total",
			Help: "HTTP requests received by mock-target.",
		}),
		MockTargetReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_mock_target_received_total",
			Help: "Signed events accepted by mock-target.",
		}),
		MockTargetRejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_mock_target_rejected_total",
			Help: "Events rejected by mock-target (bad signature or body).",
		}),
		MockTargetInjected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_lab_mock_target_injected_failures_total",
			Help: "Failures injected by mock-target fail-next mode.",
		}),
	}
	reg.MustRegister(
		m.HTTPRequests, m.HTTPDuration, m.OrdersCreated,
		m.OutboxPublished, m.OutboxPublishFailed, m.OutboxDead,
		m.OutboxBatchSeconds, m.OutboxBatchSize,
		m.ConsumerProcessed, m.ConsumerDuplicates, m.ConsumerFailures,
		m.ConsumerRetries, m.ConsumerDead, m.ConsumerDuration,
		m.MockTargetRequests, m.MockTargetReceived, m.MockTargetRejected, m.MockTargetInjected,
	)
	return m
}

// Handler returns the Prometheus scrape handler.
func (m *Registry) Handler() http.Handler {
	return promhttp.HandlerFor(m.Reg, promhttp.HandlerOpts{})
}

// Instrument wraps a handler with request count and duration metrics.
func (m *Registry) Instrument(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		m.HTTPRequests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
		m.HTTPDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	return r.ResponseWriter.Write(p)
}
