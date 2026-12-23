// SPDX-License-Identifier: Apache-2.0

package ui

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// AUD-41: endpoint'ы перезапуска gateway/worker и proxy
// worker /health.

// doPath выполняет запрос к произвольному UI-пути с сессией.
func doPath(
	t *testing.T,
	st *settingsTestServer,
	method string,
	path string,
) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, path, nil)

	for _, c := range loginCookies(t, st.server.Mount(nextHandler())) {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	st.server.Mount(nextHandler()).ServeHTTP(rec, req)

	return rec
}

// TestRestartGatewayEndpoint — hook вызывается, повтор — 409,
// без сессии — 401.
func TestRestartGatewayEndpoint(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	var calls int

	st.server.cfg.Restart = func() { calls++ }

	rec := doPath(t, st, http.MethodPost, "/ui/api/restart")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	if calls != 1 {
		t.Fatalf("restart hook calls = %d, want 1", calls)
	}

	if !strings.Contains(rec.Body.String(), `"component":"gateway"`) {
		t.Errorf("body = %s", rec.Body.String())
	}

	rec = doPath(t, st, http.MethodPost, "/ui/api/restart")
	if rec.Code != http.StatusConflict {
		t.Errorf("second call status = %d, want 409", rec.Code)
	}

	if st.server.restarting.Load() != true {
		t.Error("restarting flag not set")
	}
}

// TestRestartGatewayNoSession — без сессии 401.
func TestRestartGatewayNoSession(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")
	st.server.cfg.Restart = func() {}

	req := httptest.NewRequest(http.MethodPost, "/ui/api/restart", nil)
	rec := httptest.NewRecorder()
	st.server.Mount(nextHandler()).ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", rec.Code)
	}
}

// TestRestartWorkerProxy — proxy в worker /admin/restart,
// повтор — 409, мёртвый worker — 502 со сбросом флага.
func TestRestartWorkerProxy(t *testing.T) {
	var gotPath string

	worker := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path

			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"restarting":true}`))
		},
	))
	defer worker.Close()

	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")
	st.server.cfg.WorkerMetricsURL = worker.URL + "/metrics"

	rec := doPath(t, st, http.MethodPost, "/ui/api/restart/worker")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	if gotPath != "/admin/restart" {
		t.Errorf("worker path = %s", gotPath)
	}

	if !strings.Contains(rec.Body.String(), `"component":"worker"`) {
		t.Errorf("body = %s", rec.Body.String())
	}

	rec = doPath(t, st, http.MethodPost, "/ui/api/restart/worker")
	if rec.Code != http.StatusConflict {
		t.Errorf("second call status = %d, want 409", rec.Code)
	}
}

// TestRestartWorkerUnreachable — worker недоступен: 502 и
// флаг сброшен (повтор возможен).
func TestRestartWorkerUnreachable(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {},
	))
	url := dead.URL
	dead.Close()

	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")
	st.server.cfg.WorkerMetricsURL = url + "/metrics"

	rec := doPath(t, st, http.MethodPost, "/ui/api/restart/worker")
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}

	if st.server.workerRestarting.Load() {
		t.Error("workerRestarting not reset after 502")
	}
}

// TestWorkerHealthProxy — proxy worker /health.
func TestWorkerHealthProxy(t *testing.T) {
	worker := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		},
	))
	defer worker.Close()

	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")
	st.server.cfg.WorkerMetricsURL = worker.URL + "/metrics"

	req := httptest.NewRequest(
		http.MethodGet, "/ui/api/worker/health", nil,
	)

	for _, c := range loginCookies(t, st.server.Mount(nextHandler())) {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	st.server.Mount(nextHandler()).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Errorf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

// TestSettingsPutSyncsProcessEnv — AUD-41: сохранение
// обновляет env процесса, иначе syscall.Exec перезапуска
// поднял бы старые значения.
func TestSettingsPutSyncsProcessEnv(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	old, had := os.LookupEnv("OPENAI_KEY")

	t.Cleanup(func() {
		if had {
			_ = os.Setenv("OPENAI_KEY", old)
		} else {
			_ = os.Unsetenv("OPENAI_KEY")
		}
	})

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"OPENAI_KEY":"rotatedkey42"}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	if v := os.Getenv("OPENAI_KEY"); v != "rotatedkey42" {
		t.Errorf("process env OPENAI_KEY = %q", v)
	}
}
