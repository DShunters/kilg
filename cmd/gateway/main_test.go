package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/kafka-llm-gateway/gateway/internal/api"
	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/providermetrics"
	"github.com/kafka-llm-gateway/gateway/internal/router"
	"github.com/kafka-llm-gateway/gateway/internal/streaming"
	"github.com/kafka-llm-gateway/gateway/internal/ui"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fakeCloser — счётчик вызовов Close для проверок
// graceful-остановки без живого брокера.
type fakeCloser struct {
	mu     sync.Mutex
	closed int
}

func (f *fakeCloser) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.closed++

	return nil
}

func (f *fakeCloser) closedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.closed
}

func newTestServer(t *testing.T) *api.Server {
	t.Helper()

	cfg := config.Default()
	topics := kafka.Topics{
		Requests:  topicRequests,
		Events:    topicEvents,
		Completed: topicCompleted,
		Failed:    topicFailed,
		DLQ:       topicDLQ,
	}
	reg := prometheus.NewRegistry()
	metrics := observability.NewMetrics(reg)
	jm := jobs.NewManager(jobs.NewMemoryStore(0))
	dispatch := streaming.NewDispatcher(16)
	rt := router.New(cfg)

	return api.NewServer(
		cfg, kafka.NewFakeProducer(), topics, rt, jm, dispatch,
		kafka.NewFakeReader(), metrics, testLogger(), nil,
	)
}

// readyConsumerDone — канал consumer с уже доставленным
// результатом: gracefulStop не должен блокироваться.
func readyConsumerDone() chan error {
	ch := make(chan error, 1)
	ch <- nil

	return ch
}

func TestAwaitShutdown(t *testing.T) {
	t.Run("ctx done", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		httpSrv := &http.Server{
			Handler: http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) {},
			),
		}

		srv := httptest.NewUnstartedServer(httpSrv.Handler)
		srv.Config = httpSrv
		srv.Start()

		defer srv.Close()

		prod := &fakeCloser{}
		stopCalled := false

		got := awaitShutdown(
			ctx, nil, nil, func() { stopCalled = true },
			httpSrv, readyConsumerDone(), prod, testLogger(),
		)

		if got {
			t.Fatal("restart not requested")
		}

		if stopCalled {
			t.Fatal("stop must not be called on ctx.Done")
		}

		if prod.closedCount() != 1 {
			t.Fatalf("producer closes = %d, want 1",
				prod.closedCount())
		}
	})

	t.Run("restart signal", func(t *testing.T) {
		restartCh := make(chan struct{}, 1)
		restartCh <- struct{}{}

		httpSrv := &http.Server{
			Handler: http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) {},
			),
		}

		srv := httptest.NewUnstartedServer(httpSrv.Handler)
		srv.Config = httpSrv
		srv.Start()

		defer srv.Close()

		prod := &fakeCloser{}
		stopCalled := false

		got := awaitShutdown(
			context.Background(), restartCh, nil,
			func() { stopCalled = true },
			httpSrv, readyConsumerDone(), prod, testLogger(),
		)

		if !got {
			t.Fatal("restart requested")
		}

		if !stopCalled {
			t.Fatal("stop must be called on restart signal")
		}

		if prod.closedCount() != 1 {
			t.Fatalf("producer closes = %d, want 1",
				prod.closedCount())
		}
	})

	t.Run("server error", func(t *testing.T) {
		errCh := make(chan error, 1)
		errCh <- errors.New("listen boom")

		httpSrv := &http.Server{
			Handler: http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) {},
			),
		}

		srv := httptest.NewUnstartedServer(httpSrv.Handler)
		srv.Config = httpSrv
		srv.Start()

		defer srv.Close()

		prod := &fakeCloser{}
		stopCalled := false

		got := awaitShutdown(
			context.Background(), nil, errCh,
			func() { stopCalled = true },
			httpSrv, readyConsumerDone(), prod, testLogger(),
		)

		if got {
			t.Fatal("restart not requested on server error")
		}

		if stopCalled {
			t.Fatal("stop must not be called on server error")
		}

		if prod.closedCount() != 1 {
			t.Fatalf("producer closes = %d, want 1",
				prod.closedCount())
		}
	})
}

func TestGracefulStopDrainsActiveRequests(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	httpSrv := &http.Server{
		Handler: http.HandlerFunc(
			func(w http.ResponseWriter, _ *http.Request) {
				close(started)
				<-release
				w.WriteHeader(http.StatusOK)
			}),
	}

	srv := httptest.NewUnstartedServer(httpSrv.Handler)
	srv.Config = httpSrv
	srv.Start()

	defer srv.Close()

	respCh := make(chan *http.Response, 1)

	go func() {
		resp, err := http.Get(srv.URL)
		if err != nil {
			t.Errorf("get: %v", err)
		}

		respCh <- resp
	}()

	<-started

	// Запрос уже в полёте: Shutdown должен дождаться его
	// завершения (drain), а не обрывать.
	close(release)

	prod := &fakeCloser{}

	gracefulStop(
		httpSrv, readyConsumerDone(), prod, testLogger(),
	)

	resp := <-respCh
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	if prod.closedCount() != 1 {
		t.Fatalf("producer closes = %d, want 1",
			prod.closedCount())
	}
}

func TestApplyMaxRequestBytes(t *testing.T) {
	t.Run("parse error", func(t *testing.T) {
		var srv *api.Server

		err := applyMaxRequestBytes("not-a-number", &srv)
		if err == nil {
			t.Fatal("want error for invalid value")
		}

		if !strings.Contains(err.Error(), "MAX_REQUEST_BYTES") {
			t.Fatalf("err = %v, want MAX_REQUEST_BYTES", err)
		}
	})

	t.Run("nil holder is a no-op", func(t *testing.T) {
		var srv *api.Server

		if err := applyMaxRequestBytes("1024", &srv); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if srv != nil {
			t.Fatal("holder must stay nil")
		}
	})

	t.Run("applies to server (413 on overflow)", func(t *testing.T) {
		srv := newTestServer(t)
		holder := &srv

		if err := applyMaxRequestBytes("64", holder); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		httpSrv := httptest.NewServer(srv.Handler())

		defer httpSrv.Close()

		big := strings.Repeat("x", 256)

		resp, err := http.Post(
			httpSrv.URL+"/v1/chat/completions",
			"application/json",
			strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"`+big+`"}]}`),
		)
		if err != nil {
			t.Fatalf("post: %v", err)
		}

		defer resp.Body.Close()

		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", resp.StatusCode)
		}

		resp2, err := http.Post(
			httpSrv.URL+"/v1/chat/completions",
			"application/json",
			strings.NewReader(`{"model":"m","messages":[]}`),
		)
		if err != nil {
			t.Fatalf("post: %v", err)
		}

		defer resp2.Body.Close()

		if resp2.StatusCode == http.StatusRequestEntityTooLarge {
			t.Fatal("small body must not hit 413")
		}
	})
}

const embedProvidersOne = `[{"name":"a","url":"http://a.llm.net:11434","type":"ollama","models":["m1"]}]`

// Имена топиков проекта (общие для тестов пакета).
const (
	topicRequests  = "llm.requests"
	topicEvents    = "llm.events"
	topicCompleted = "llm.completed"
	topicFailed    = "llm.failed"
	topicDLQ       = "llm.dlq"
)

// Ключи env для повторяющихся строк тестов.
const (
	envKeyMaxRequestBytes    = "MAX_REQUEST_BYTES"
	envKeyEmbeddingMode      = "EMBEDDING_MODE"
	envKeyEmbeddingProviders = "EMBEDDING_PROVIDERS"
	envKeyEmbeddingTimeout   = "EMBEDDING_TIMEOUT"
)

type hotCase struct {
	name    string
	key     string
	value   string
	wantErr bool
	errSub  string
	check   func(t *testing.T, apply func(string, string) error)
}

func newTestScraper() *providermetrics.Scraper {
	return providermetrics.New(
		providermetrics.Config{Log: testLogger()},
		prometheus.NewRegistry(),
	)
}

// runHotCases прогоняет кейсы hot-apply: success обязан
// обновить env процесса, ошибка — оставить его нетронутым.
func runHotCases(t *testing.T, cases []hotCase) {
	t.Helper()

	for _, tc := range cases {
		tc := tc

		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, "orig")

			lv := &slog.LevelVar{}
			lv.Set(slog.LevelInfo)

			embed := &embedHotState{
				mode:    config.EmbeddingModeReliability,
				timeout: 30 * time.Second,
			}

			srv := newTestServer(t)
			scraper := newTestScraper()

			apply := makeApplyHot(lv, embed, &srv, &scraper)

			err := apply(tc.key, tc.value)

			if tc.wantErr {
				if err == nil {
					t.Fatal("want error")
				}

				if !strings.Contains(err.Error(), tc.errSub) {
					t.Fatalf("err = %v, want substring %q", err, tc.errSub)
				}

				// Ошибка — env процесса не трогаем.
				if got := os.Getenv(tc.key); got != "orig" {
					t.Fatalf("env changed on error: %q", got)
				}

				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.check != nil {
				tc.check(t, apply)
			}
		})
	}
}

var hotScalarCases = []hotCase{
	{
		name:  "LOG_LEVEL debug",
		key:   "LOG_LEVEL",
		value: "debug",
		check: func(t *testing.T, _ func(string, string) error) {
			if got := os.Getenv("LOG_LEVEL"); got != "debug" {
				t.Fatalf("env LOG_LEVEL = %q", got)
			}
		},
	},
	{
		name:  "LOG_LEVEL unknown falls back to info",
		key:   "LOG_LEVEL",
		value: "trace",
	},
	{
		name:  "MAX_REQUEST_BYTES valid",
		key:   envKeyMaxRequestBytes,
		value: "4096",
	},
	{
		name:    "MAX_REQUEST_BYTES invalid",
		key:     envKeyMaxRequestBytes,
		value:   "abc",
		wantErr: true,
		errSub:  envKeyMaxRequestBytes,
	},
	{
		name:  "PROVIDER_METRICS_TARGETS valid",
		key:   "PROVIDER_METRICS_TARGETS",
		value: "heavy|http://heavy.llm.net:8080",
	},
	{
		name:    "unknown key",
		key:     "SOMETHING_ELSE",
		value:   "1",
		wantErr: true,
		errSub:  "hot apply не поддерживается",
	},
}

var hotEmbeddingCases = []hotCase{
	{
		name:  "EMBEDDING_MODE valid",
		key:   envKeyEmbeddingMode,
		value: "parallel",
	},
	{
		name:    "EMBEDDING_MODE invalid",
		key:     envKeyEmbeddingMode,
		value:   "bogus",
		wantErr: true,
		errSub:  envKeyEmbeddingMode,
	},
	{
		name:  "EMBEDDING_PROVIDERS valid",
		key:   envKeyEmbeddingProviders,
		value: embedProvidersOne,
		check: func(t *testing.T, _ func(string, string) error) {
			if got := os.Getenv(envKeyEmbeddingProviders); got != embedProvidersOne {
				t.Fatalf("env not updated: %q", got)
			}
		},
	},
	{
		name:    "EMBEDDING_PROVIDERS broken json",
		key:     envKeyEmbeddingProviders,
		value:   "{",
		wantErr: true,
		errSub:  envKeyEmbeddingProviders,
	},
	{
		name:    "EMBEDDING_PROVIDERS empty array",
		key:     envKeyEmbeddingProviders,
		value:   "[]",
		wantErr: true,
		errSub:  "пустой массив",
	},
	{
		name:  "EMBEDDING_TIMEOUT valid",
		key:   envKeyEmbeddingTimeout,
		value: "5s",
	},
	{
		name:    "EMBEDDING_TIMEOUT broken",
		key:     envKeyEmbeddingTimeout,
		value:   "abc",
		wantErr: true,
		errSub:  envKeyEmbeddingTimeout,
	},
	{
		name:    "EMBEDDING_TIMEOUT non-positive",
		key:     envKeyEmbeddingTimeout,
		value:   "0s",
		wantErr: true,
		errSub:  envKeyEmbeddingTimeout,
	},
}

func TestMakeApplyHotScalars(t *testing.T) {
	runHotCases(t, hotScalarCases)
}

func TestMakeApplyHotEmbeddingKeys(t *testing.T) {
	runHotCases(t, hotEmbeddingCases)
}

func TestMakeApplyHotNilHolders(t *testing.T) {
	t.Setenv(envKeyMaxRequestBytes, "orig")
	t.Setenv("PROVIDER_METRICS_TARGETS", "orig")

	lv := &slog.LevelVar{}
	embed := &embedHotState{mode: config.EmbeddingModeReliability}

	// production всегда передаёт адрес держателя; сам
	// держатель может быть nil (сервер ещё не создан).
	var (
		srv     *api.Server
		scraper *providermetrics.Scraper
	)

	apply := makeApplyHot(lv, embed, &srv, &scraper)

	if err := apply(envKeyMaxRequestBytes, "1024"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := apply("PROVIDER_METRICS_TARGETS", "heavy|http://heavy.llm.net:8080"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMakeApplyHotLogLevelVar(t *testing.T) {
	t.Setenv("LOG_LEVEL", "orig")

	lv := &slog.LevelVar{}

	var (
		srv     *api.Server
		scraper *providermetrics.Scraper
	)

	apply := makeApplyHot(
		lv, &embedHotState{}, &srv, &scraper,
	)

	if err := apply("LOG_LEVEL", "warn"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if lv.Level() != slog.LevelWarn {
		t.Fatalf("level = %v, want warn", lv.Level())
	}
}

func TestMakeApplyHotEmbeddingState(t *testing.T) {
	t.Setenv(envKeyEmbeddingProviders, "orig")
	t.Setenv(envKeyEmbeddingTimeout, "orig")

	embed := &embedHotState{mode: config.EmbeddingModeReliability}

	var (
		srv     *api.Server
		scraper *providermetrics.Scraper
	)

	apply := makeApplyHot(
		&slog.LevelVar{}, embed, &srv, &scraper,
	)

	if err := apply(envKeyEmbeddingProviders, embedProvidersOne); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(embed.specs) != 1 {
		t.Fatalf("specs = %d, want 1", len(embed.specs))
	}

	if err := apply(envKeyEmbeddingTimeout, "9s"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if embed.timeout != 9*time.Second {
		t.Fatalf("timeout = %v, want 9s", embed.timeout)
	}
}

func TestEmbedHotStateApply(t *testing.T) {
	st := &embedHotState{mode: config.EmbeddingModeReliability}

	cluster, err := st.apply("EMBEDDING_PROVIDERS", embedProvidersOne)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cluster == nil {
		t.Fatal("want cluster for valid spec")
	}

	if _, err := st.apply("UNKNOWN_KEY", "1"); err == nil {
		t.Fatal("want error for unknown key")
	}
}

func TestSetupEmbedCluster(t *testing.T) {
	t.Run("broken providers disables cluster", func(t *testing.T) {
		var buf strings.Builder

		log := slog.New(slog.NewTextHandler(&buf, nil))
		srv := newTestServer(t)
		embed := &embedHotState{mode: config.EmbeddingModeReliability}

		setupEmbedCluster(
			srv, embed,
			config.Config{EmbeddingProviders: "{"}, log,
		)

		if !strings.Contains(buf.String(), "embedding cluster disabled") {
			t.Fatalf("log = %q, want warn", buf.String())
		}
	})

	t.Run("empty providers keeps legacy path", func(t *testing.T) {
		var buf strings.Builder

		log := slog.New(slog.NewTextHandler(&buf, nil))
		srv := newTestServer(t)
		embed := &embedHotState{mode: config.EmbeddingModeReliability}

		setupEmbedCluster(srv, embed, config.Config{}, log)

		if strings.Contains(buf.String(), "embedding cluster disabled") {
			t.Fatalf("unexpected warn: %q", buf.String())
		}
	})

	t.Run("valid providers install cluster", func(t *testing.T) {
		var buf strings.Builder

		log := slog.New(slog.NewTextHandler(&buf, nil))
		srv := newTestServer(t)
		embed := &embedHotState{mode: config.EmbeddingModeReliability}

		cfg := config.Config{EmbeddingProviders: embedProvidersOne}

		setupEmbedCluster(srv, embed, cfg, log)

		if buf.String() != "" {
			t.Fatalf("unexpected log: %q", buf.String())
		}
	})
}

func TestKafkaTLS(t *testing.T) {
	cfg := config.Config{
		KafkaTLS:           true,
		KafkaTLSInsecure:   true,
		KafkaTLSCAFile:     "ca.pem",
		KafkaTLSServerName: "kafka.llm.net",
	}

	got := kafkaTLS(cfg)

	if !got.Enabled || !got.InsecureSkipVerify {
		t.Fatalf("tls = %+v", got)
	}

	if got.CAFile != "ca.pem" || got.ServerName != "kafka.llm.net" {
		t.Fatalf("tls = %+v", got)
	}
}

func TestSelectHandler(t *testing.T) {
	srv := newTestServer(t)

	t.Run("nil ui returns api handler", func(t *testing.T) {
		h := selectHandler(srv, nil)

		httpSrv := httptest.NewServer(h)

		defer httpSrv.Close()

		resp, err := http.Get(httpSrv.URL + "/health")
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	})

	t.Run("ui mounted", func(t *testing.T) {
		uiSrv, err := ui.New(ui.Config{
			Enabled:  true,
			User:     "admin",
			Password: "secret",
			Secret:   []byte("0123456789abcdef0123456789abcdef"),
			TTL:      time.Hour,
			Log:      testLogger(),
		})
		if err != nil {
			t.Fatalf("ui.New: %v", err)
		}

		h := selectHandler(srv, uiSrv)

		httpSrv := httptest.NewServer(h)

		defer httpSrv.Close()

		resp, err := http.Get(httpSrv.URL + "/health")
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	})
}

func TestNewMetricsHandler(t *testing.T) {
	h := newMetricsHandler(prometheus.NewRegistry())

	httpSrv := httptest.NewServer(h)

	defer httpSrv.Close()

	resp, err := http.Get(httpSrv.URL + "/metrics")
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}

func TestInitUIServer(t *testing.T) {
	t.Run("disabled returns nil", func(t *testing.T) {
		cfg := config.Default()
		cfg.UIEnabled = false

		got := initUIServer(
			cfg, testLogger(), &slog.LevelVar{},
			&embedHotState{}, nil, nil, func() {},
		)

		if got != nil {
			t.Fatal("want nil for disabled UI")
		}
	})

	t.Run("default credentials warn", func(t *testing.T) {
		var buf strings.Builder

		log := slog.New(slog.NewTextHandler(&buf, nil))

		cfg := config.Default()

		got := initUIServer(
			cfg, log, &slog.LevelVar{},
			&embedHotState{}, nil, nil, func() {},
		)

		if got == nil {
			t.Fatal("want ui server")
		}

		if !strings.Contains(buf.String(), "default credentials") {
			t.Fatalf("log = %q, want warn", buf.String())
		}
	})

	t.Run("custom credentials no warn", func(t *testing.T) {
		var buf strings.Builder

		log := slog.New(slog.NewTextHandler(&buf, nil))

		cfg := config.Default()
		cfg.UIAdminUser = "operator"
		cfg.UIAdminPassword = "s3cret"

		got := initUIServer(
			cfg, log, &slog.LevelVar{},
			&embedHotState{}, nil, nil, func() {},
		)

		if got == nil {
			t.Fatal("want ui server")
		}

		if strings.Contains(buf.String(), "default credentials") {
			t.Fatalf("unexpected warn: %q", buf.String())
		}
	})
}

func TestEnsureTopicsUnreachableBroker(t *testing.T) {
	cfg := config.Default()
	cfg.KafkaBrokers = []string{"127.0.0.1:1"}

	topics := kafka.Topics{
		Requests:  topicRequests,
		Events:    topicEvents,
		Completed: topicCompleted,
		Failed:    topicFailed,
		DLQ:       topicDLQ,
	}

	if err := ensureTopics(cfg, topics); err == nil {
		t.Fatal("want error for unreachable broker")
	}
}

// freePort резервирует и освобождает TCP-порт для HTTP-сервера.
func freePort(t *testing.T) int {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	defer ln.Close()

	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split addr: %v", err)
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}

	return port
}

// TestMainEndToEnd прогоняет main() целиком на fake broker'е:
// producer init, HTTP-сервер, consumer, скрейпер и graceful
// остановка по SIGINT (единственная недетерминированная ветка —
// syscall.Exec перезапуска — здесь не достигается).
func TestMainEndToEnd(t *testing.T) {
	broker := newFakeBroker(t)

	httpPort := freePort(t)

	httpAddr := "127.0.0.1:" + strconv.Itoa(httpPort)

	t.Setenv("KAFKA_BROKERS", broker.Addr())
	t.Setenv("HTTP_ADDR", httpAddr)

	// AUTO_CREATE=true: ensureTopics падает на fake broker'е
	// (нет CreateTopics) — main логирует warn и продолжает.
	t.Setenv("KAFKA_AUTO_CREATE", "true")
	t.Setenv("UI_ENABLED", "false")
	t.Setenv("LOG_LEVEL", "error")

	// AUD-40: скрейпер с целью — недостижимый URL, ошибка
	// скрейпа не роняет gateway.
	t.Setenv("PROVIDER_METRICS_TARGETS", "heavy|http://127.0.0.1:1")

	done := make(chan struct{})

	go func() {
		main()
		close(done)
	}()

	// Ждём запуска HTTP-сервера main'а.
	deadline := time.Now().Add(20 * time.Second)
	listening := false

	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", httpAddr, 300*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			listening = true

			break
		}

		time.Sleep(50 * time.Millisecond)
	}

	if !listening {
		t.Fatal("gateway HTTP server did not start")
	}

	syscall.Kill(os.Getpid(), syscall.SIGINT)

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("main did not return after SIGINT")
	}
}
