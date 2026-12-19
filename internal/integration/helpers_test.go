package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"outbox-dlq-lab/internal/broker"
	"outbox-dlq-lab/internal/consumer"
	"outbox-dlq-lab/internal/domain"
	"outbox-dlq-lab/internal/httpapi"
	"outbox-dlq-lab/internal/metrics"
	"outbox-dlq-lab/internal/migrate"
	"outbox-dlq-lab/internal/mocktarget"
	"outbox-dlq-lab/internal/relay"
	"outbox-dlq-lab/internal/store"
)

var (
	testDatabaseURL string
	testRabbitMQURL string
	sharedStore     *store.Store
)

func TestMain(m *testing.M) {
	testDatabaseURL = envOr("TEST_DATABASE_URL", "postgres://outbox:outbox@localhost:5432/outbox_lab?sslmode=disable")
	testRabbitMQURL = envOr("TEST_RABBITMQ_URL", "amqp://outbox:outbox@localhost:5672/")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := migrate.Run(ctx, testDatabaseURL); err != nil {
		fmt.Fprintf(os.Stderr, "integration tests require PostgreSQL at %s: %v\n", testDatabaseURL, err)
		os.Exit(1)
	}
	st, err := store.Connect(ctx, testDatabaseURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration tests require PostgreSQL at %s: %v\n", testDatabaseURL, err)
		os.Exit(1)
	}
	if conn, err := broker.Connect(testRabbitMQURL); err != nil {
		fmt.Fprintf(os.Stderr, "integration tests require RabbitMQ at %s: %v\n", testRabbitMQURL, err)
		st.Close()
		os.Exit(1)
	} else {
		_ = conn.Close()
	}
	sharedStore = st
	code := m.Run()
	st.Close()
	os.Exit(code)
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func bufferLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func truncateAll(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := sharedStore.Pool().Exec(ctx, `
		TRUNCATE TABLE processed_events, outbox, orders RESTART IDENTITY CASCADE`)
	require.NoError(t, err)
}

func countRows(t *testing.T, sql string, args ...any) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var n int
	require.NoError(t, sharedStore.Pool().QueryRow(ctx, sql, args...).Scan(&n))
	return n
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := cond()
		if err == nil && ok {
			return
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s (last error: %v)", desc, lastErr)
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

type brokerEnv struct {
	t    *testing.T
	conn *amqp.Connection
	ch   *amqp.Channel
	topo broker.Topology
	ttls []time.Duration
}

func newBrokerEnv(t *testing.T, ttls []time.Duration, declareTopology bool) *brokerEnv {
	t.Helper()
	if len(ttls) == 0 {
		ttls = []time.Duration{120 * time.Millisecond, 240 * time.Millisecond, 360 * time.Millisecond}
	}
	conn, err := broker.Connect(testRabbitMQURL)
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	topo := broker.Topology{Prefix: "test" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12] + "."}
	if declareTopology {
		require.NoError(t, broker.DeclareTopology(ch, topo, ttls))
	}
	env := &brokerEnv{t: t, conn: conn, ch: ch, topo: topo, ttls: ttls}
	t.Cleanup(func() {
		if declareTopology {
			broker.DeleteTopology(ch, topo, len(ttls))
		}
		_ = ch.Close()
		_ = conn.Close()
	})
	return env
}

func relayOptions(ttls []time.Duration) relay.Options {
	return relay.Options{
		BatchSize:   20,
		MaxAttempts: 5,
		BackoffBase: 50 * time.Millisecond,
	}
}

func runRelayOnce(t *testing.T, topo broker.Topology, opts relay.Options) int {
	t.Helper()
	conn, err := broker.Connect(testRabbitMQURL)
	require.NoError(t, err)
	defer conn.Close()
	pub, err := broker.NewPublisher(conn, topo.EventsExchange(), 5*time.Second)
	require.NoError(t, err)
	defer pub.Close()
	r := relay.New(sharedStore.Pool(), opts, quietLogger(), metrics.New("relay-test"))
	n, err := r.RunOnce(context.Background(), pub)
	require.NoError(t, err)
	return n
}

func createOrder(t *testing.T, customer string, amount int64) (domain.Order, uuid.UUID) {
	t.Helper()
	order, eventID, err := sharedStore.CreateOrder(context.Background(), customer, amount)
	require.NoError(t, err)
	return order, eventID
}

func newAPIServer(t *testing.T, apiKey string) *httptest.Server {
	t.Helper()
	api := httpapi.New(sharedStore, httpapi.Options{
		APIKeys: []string{apiKey},
		Logger:  quietLogger(),
		Metrics: metrics.New("api-test"),
	})
	srv := httptest.NewServer(api.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func httpJSON(t *testing.T, method, url string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case []byte:
			reader = bytes.NewReader(v)
		case string:
			reader = strings.NewReader(v)
		default:
			buf, err := json.Marshal(v)
			require.NoError(t, err)
			reader = bytes.NewReader(buf)
		}
	}
	req, err := http.NewRequest(method, url, reader)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, out
}

func authHeaders(apiKey string) map[string]string {
	return map[string]string{"X-Api-Key": apiKey}
}

func newTargetServer(t *testing.T, secret string, failFirstN int64) (*mocktarget.Server, *httptest.Server, string) {
	t.Helper()
	srv := mocktarget.New(secret, failFirstN, quietLogger(), metrics.New("mock-target-test"))
	httpSrv := httptest.NewServer(srv.Handler())
	t.Cleanup(httpSrv.Close)
	return srv, httpSrv, httpSrv.URL + "/events"
}

func targetDeliveryCount(t *testing.T, targetBaseURL, eventID string) int {
	t.Helper()
	resp, err := http.Get(targetBaseURL + "/events/" + eventID)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return 0
	}
	var rec mocktarget.Record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		return 0
	}
	return rec.DeliveryCount
}

func targetStatus(t *testing.T, targetBaseURL string) (events, deliveries, duplicates int) {
	t.Helper()
	resp, err := http.Get(targetBaseURL + "/admin/status")
	if err != nil {
		return 0, 0, 0
	}
	defer resp.Body.Close()
	var st struct {
		TotalEvents      int `json:"total_events"`
		TotalDeliveries  int `json:"total_deliveries"`
		DuplicatedEvents int `json:"duplicated_events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return 0, 0, 0
	}
	return st.TotalEvents, st.TotalDeliveries, st.DuplicatedEvents
}

// startDirectConsumer runs a consumer against its own RabbitMQ connection.
// The returned stop function is idempotent and also called via t.Cleanup.
func startDirectConsumer(t *testing.T, opts consumer.Options, logger *slog.Logger) (*consumer.Consumer, func()) {
	t.Helper()
	if opts.Name == "" {
		opts.Name = "test-consumer"
	}
	if opts.Prefetch == 0 {
		opts.Prefetch = 10
	}
	if opts.TargetTimeout == 0 {
		opts.TargetTimeout = 2 * time.Second
	}
	c := consumer.New(sharedStore, opts, logger, metrics.New("consumer-test"))
	conn, err := broker.Connect(testRabbitMQURL)
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	dlqPub, err := broker.NewPublisher(conn, "", 5*time.Second)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Consume(ctx, ch, dlqPub)
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Errorf("consumer did not stop in time")
			}
			dlqPub.Close()
			_ = ch.Close()
			_ = conn.Close()
		})
	}
	t.Cleanup(stop)
	return c, stop
}

// dispatch marshals and publishes an envelope directly to RabbitMQ (used to
// simulate redelivery/duplicates when needed).

type tcpProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	up     bool
	conns  map[net.Conn]struct{}
}

func newTCPProxy(t *testing.T, target string) *tcpProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &tcpProxy{ln: ln, target: target, up: true, conns: make(map[net.Conn]struct{})}
	go p.acceptLoop()
	t.Cleanup(func() { p.SetUp(false); _ = ln.Close() })
	return p
}

func (p *tcpProxy) acceptLoop() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		up := p.up
		if up {
			p.conns[c] = struct{}{}
		}
		p.mu.Unlock()
		if !up {
			_ = c.Close()
			continue
		}
		go p.handle(c)
	}
}

func (p *tcpProxy) handle(client net.Conn) {
	server, err := net.DialTimeout("tcp", p.target, 2*time.Second)
	if err != nil {
		p.remove(client)
		_ = client.Close()
		return
	}
	p.mu.Lock()
	up := p.up
	if up {
		p.conns[server] = struct{}{}
	}
	p.mu.Unlock()
	if !up {
		_ = server.Close()
		p.remove(client)
		_ = client.Close()
		return
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _, _ = io.Copy(server, client); _ = server.Close(); _ = client.Close() }()
	go func() { defer wg.Done(); _, _ = io.Copy(client, server); _ = server.Close(); _ = client.Close() }()
	wg.Wait()
	p.remove(client)
	p.remove(server)
}

func (p *tcpProxy) remove(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *tcpProxy) SetUp(up bool) {
	p.mu.Lock()
	p.up = up
	if !up {
		for c := range p.conns {
			_ = c.Close()
			delete(p.conns, c)
		}
	}
	p.mu.Unlock()
}

func (p *tcpProxy) Addr() string { return p.ln.Addr().String() }

func proxiedRabbitURL(t *testing.T, proxyAddr string) string {
	t.Helper()
	u, err := url.Parse(testRabbitMQURL)
	require.NoError(t, err)
	u.Host = proxyAddr
	u.Scheme = "amqp"
	return u.String()
}

// startRelayWorker mirrors cmd/relay's reconnect loop for outage tests.
func startRelayWorker(ctx context.Context, rabbitURL string, topo broker.Topology, ttls []time.Duration, opts relay.Options) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		logger := quietLogger()
		reg := metrics.New("relay-worker-test")
		r := relay.New(sharedStore.Pool(), opts, logger, reg)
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
				var err error
				conn, err = broker.Connect(rabbitURL)
				if err != nil {
					sleepCtx(ctx, 50*time.Millisecond)
					continue
				}
				ch, err := conn.Channel()
				if err != nil {
					closeBroker()
					sleepCtx(ctx, 50*time.Millisecond)
					continue
				}
				err = broker.DeclareTopology(ch, topo, ttls)
				_ = ch.Close()
				if err != nil {
					closeBroker()
					sleepCtx(ctx, 50*time.Millisecond)
					continue
				}
				pub, err = broker.NewPublisher(conn, topo.EventsExchange(), 2*time.Second)
				if err != nil {
					closeBroker()
					sleepCtx(ctx, 50*time.Millisecond)
					continue
				}
			}
			processed, err := r.RunOnce(ctx, pub)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				closeBroker()
				sleepCtx(ctx, 50*time.Millisecond)
				continue
			}
			if processed == 0 {
				sleepCtx(ctx, 20*time.Millisecond)
			}
		}
	}()
	return done
}

// startConsumerWorker mirrors cmd/consumer's reconnect loop for outage tests.
func startConsumerWorker(ctx context.Context, rabbitURL string, topo broker.Topology, ttls []time.Duration, opts consumer.Options) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		logger := quietLogger()
		reg := metrics.New("consumer-worker-test")
		c := consumer.New(sharedStore, opts, logger, reg)
		for ctx.Err() == nil {
			conn, err := broker.Connect(rabbitURL)
			if err != nil {
				sleepCtx(ctx, 50*time.Millisecond)
				continue
			}
			ch, err := conn.Channel()
			if err != nil {
				_ = conn.Close()
				sleepCtx(ctx, 50*time.Millisecond)
				continue
			}
			if err := broker.DeclareTopology(ch, topo, ttls); err != nil {
				_ = ch.Close()
				_ = conn.Close()
				sleepCtx(ctx, 50*time.Millisecond)
				continue
			}
			dlqPub, err := broker.NewPublisher(conn, "", 2*time.Second)
			if err != nil {
				_ = ch.Close()
				_ = conn.Close()
				sleepCtx(ctx, 50*time.Millisecond)
				continue
			}
			err = c.Consume(ctx, ch, dlqPub)
			dlqPub.Close()
			_ = ch.Close()
			_ = conn.Close()
			if ctx.Err() != nil {
				return
			}
			_ = err
			sleepCtx(ctx, 50*time.Millisecond)
		}
	}()
	return done
}

func queueMessageCount(t *testing.T, ch *amqp.Channel, queue string) int {
	t.Helper()
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	require.NoError(t, err)
	return q.Messages
}
