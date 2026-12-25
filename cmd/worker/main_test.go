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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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

// newTestHTTPServer запускает HTTP-сервер на случайном порту.
func newTestHTTPServer(t *testing.T, handler http.Handler) (*http.Server, string) {
	t.Helper()

	mux := http.NewServeMux()
	mux.Handle("/", handler)

	httpSrv := &http.Server{Handler: mux}

	srv := httptest.NewUnstartedServer(httpSrv.Handler)
	srv.Config = httpSrv
	srv.Start()

	t.Cleanup(srv.Close)

	return httpSrv, srv.URL
}

func TestAwaitWorkerStopFatalError(t *testing.T) {
	httpSrv, _ := newTestHTTPServer(t,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))

	runErrCh := make(chan error, 1)
	runErrCh <- errors.New("consumer boom")

	prod := &fakeCloser{}
	lag := &fakeCloser{}

	restart, fatal := awaitWorkerStop(
		context.Background(), nil, runErrCh,
		func() {}, httpSrv, lag, prod, testLogger(),
	)

	if restart {
		t.Fatal("restart not requested")
	}

	if fatal == nil || fatal.Error() != "consumer boom" {
		t.Fatalf("fatal = %v, want consumer boom", fatal)
	}

	if prod.closedCount() != 1 || lag.closedCount() != 1 {
		t.Fatal("producer and lag exporter must be closed")
	}
}

func TestAwaitWorkerStopCleanFinish(t *testing.T) {
	httpSrv, _ := newTestHTTPServer(t,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))

	runErrCh := make(chan error, 1)
	runErrCh <- nil

	prod := &fakeCloser{}

	restart, fatal := awaitWorkerStop(
		context.Background(), nil, runErrCh,
		func() {}, httpSrv, nil, prod, testLogger(),
	)

	if restart || fatal != nil {
		t.Fatalf("restart=%v fatal=%v, want false/nil", restart, fatal)
	}

	if prod.closedCount() != 1 {
		t.Fatal("producer must be closed")
	}
}

func TestAwaitWorkerStopCtxCancelNotFatal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	httpSrv, _ := newTestHTTPServer(t,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))

	runErrCh := make(chan error, 1)
	runErrCh <- errors.New("late error")

	prod := &fakeCloser{}

	restart, fatal := awaitWorkerStop(
		ctx, nil, runErrCh, func() {}, httpSrv, nil, prod,
		testLogger(),
	)

	if restart {
		t.Fatal("restart not requested")
	}

	if fatal != nil {
		t.Fatalf("fatal = %v, want nil (ctx already done)", fatal)
	}

	if prod.closedCount() != 1 {
		t.Fatal("producer must be closed")
	}
}

func TestAwaitWorkerStopRestartSignal(t *testing.T) {
	restartCh := make(chan struct{}, 1)
	restartCh <- struct{}{}

	httpSrv, _ := newTestHTTPServer(t,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))

	runErrCh := make(chan error, 1)

	stopCalled := false

	prod := &fakeCloser{}

	// restart-ветка ждёт <-runErrCh: consumer завершится
	// после stop().
	go func() {
		time.Sleep(20 * time.Millisecond)

		runErrCh <- nil
	}()

	restart, fatal := awaitWorkerStop(
		context.Background(), restartCh, runErrCh,
		func() { stopCalled = true }, httpSrv, nil, prod,
		testLogger(),
	)

	if !restart {
		t.Fatal("restart requested")
	}

	if fatal != nil {
		t.Fatalf("fatal = %v, want nil", fatal)
	}

	if !stopCalled {
		t.Fatal("stop must be called on restart signal")
	}

	if prod.closedCount() != 1 {
		t.Fatal("producer must be closed")
	}
}

func TestWorkerShutdown(t *testing.T) {
	requests := make(chan struct{}, 1)

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests <- struct{}{}

		w.WriteHeader(http.StatusOK)
	})

	httpSrv, url := newTestHTTPServer(t, handler)

	// Сервер живой до shutdown.
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	_ = resp.Body.Close()

	select {
	case <-requests:
	default:
		t.Fatal("request not served")
	}

	lag := &fakeCloser{}
	prod := &fakeCloser{}

	workerShutdown(httpSrv, lag, prod, testLogger())

	if lag.closedCount() != 1 {
		t.Fatal("lag exporter must be closed")
	}

	if prod.closedCount() != 1 {
		t.Fatal("producer must be closed")
	}

	// После shutdown сервер не отвечает.
	if _, err := http.Get(url); err == nil {
		t.Fatal("server must be closed after shutdown")
	}
}

func TestWorkerShutdownNilLag(t *testing.T) {
	httpSrv, _ := newTestHTTPServer(t,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))

	prod := &fakeCloser{}

	// lagExp=nil — legacy-конфигурация без экспортера.
	workerShutdown(httpSrv, nil, prod, testLogger())

	if prod.closedCount() != 1 {
		t.Fatal("producer must be closed")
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

// TestMainEndToEnd прогоняет main() worker'а целиком на fake
// broker'е: producer, lag exporter, HTTP-сервер, consumer и
// graceful-остановка по SIGINT. Ветки syscall.Exec (перезапуск
// из UI) и os.Exit (фатальная ошибка producer'а) здесь не
// достигаются.
func TestMainEndToEnd(t *testing.T) {
	broker := newFakeBroker(t)

	httpPort := freePort(t)

	httpAddr := "127.0.0.1:" + strconv.Itoa(httpPort)

	t.Setenv("KAFKA_BROKERS", broker.Addr())
	t.Setenv("WORKER_HTTP_ADDR", httpAddr)

	// AUTO_CREATE=true: ensureTopics падает на fake broker'е
	// (нет CreateTopics) — worker логирует warn и продолжает.
	t.Setenv("KAFKA_AUTO_CREATE", "true")
	t.Setenv("LOG_LEVEL", "error")

	// Lag exporter включён: NewLagExporter на fake broker'е
	// успешен, фоновый scrape идёт до остановки.
	t.Setenv("KAFKA_LAG_INTERVAL", "1s")

	done := make(chan struct{})

	go func() {
		main()
		close(done)
	}()

	// Ждём запуска HTTP-сервера worker'а.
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
		t.Fatal("worker HTTP server did not start")
	}

	// /health открыт без авторизации.
	resp, err := http.Get("http://" + httpAddr + "/health")
	if err != nil {
		t.Fatalf("health: %v", err)
	}

	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("health = %d %q, want 200 ok", resp.StatusCode, body)
	}

	syscall.Kill(os.Getpid(), syscall.SIGINT)

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("main did not return after SIGINT")
	}
}

func TestHTTPMuxHealth(t *testing.T) {
	srv := httptest.NewServer(
		newHTTPMux(make(chan struct{}, 1), prometheus.NewRegistry()),
	)

	defer srv.Close()

	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("health = %d %q", resp.StatusCode, body)
	}
}

func TestHTTPMuxMetrics(t *testing.T) {
	srv := httptest.NewServer(
		newHTTPMux(make(chan struct{}, 1), prometheus.NewRegistry()),
	)

	defer srv.Close()

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics = %d, want 200", resp.StatusCode)
	}
}

func TestHTTPMuxRestart(t *testing.T) {
	restartCh := make(chan struct{}, 1)

	srv := httptest.NewServer(
		newHTTPMux(restartCh, prometheus.NewRegistry()),
	)

	defer srv.Close()

	t.Run("first wins, second conflicts", func(t *testing.T) {
		resp, err := http.Post(
			srv.URL+"/admin/restart", "application/json", nil,
		)
		if err != nil {
			t.Fatalf("post: %v", err)
		}

		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("restart = %d %q, want 200",
				resp.StatusCode, body)
		}

		select {
		case <-restartCh:
		default:
			t.Fatal("restart signal not delivered")
		}

		resp2, err := http.Post(
			srv.URL+"/admin/restart", "application/json", nil,
		)
		if err != nil {
			t.Fatalf("post: %v", err)
		}

		body2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()

		if resp2.StatusCode != http.StatusConflict {
			t.Fatalf("second restart = %d %q, want 409",
				resp2.StatusCode, body2)
		}
	})

	t.Run("rejects GET", func(t *testing.T) {
		resp, err := http.Get(srv.URL + "/admin/restart")
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		defer resp.Body.Close()

		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("GET restart = %d, want 405", resp.StatusCode)
		}
	})
}

// TestMainHTTPServerBindFail: занятый порт — ListenAndServe
// завершается ошибкой, main вызывает stop() и корректно
// заканчивает работу сам (без сигнала).
func TestMainHTTPServerBindFail(t *testing.T) {
	broker := newFakeBroker(t)

	// Занимаем порт до запуска main.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	defer occupied.Close()

	t.Setenv("KAFKA_BROKERS", broker.Addr())
	t.Setenv("WORKER_HTTP_ADDR", occupied.Addr().String())
	t.Setenv("KAFKA_AUTO_CREATE", "false")
	t.Setenv("LOG_LEVEL", "error")

	done := make(chan struct{})

	go func() {
		main()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("main did not return after bind failure")
	}
}
