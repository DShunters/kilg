// coverage_test.go — тесты непокрытых веток UI: session-token'ы,
// worker-прокси endpoints, restart hooks, статика и краевые случаи
// settings (невалидный .env, пустые составные секреты, hot-apply
// без hook'а).

package ui

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/kafka"
)

const (
	// badWorkerURL — URL, который падает ещё на NewRequest.
	badWorkerURL = "://bad"
	// unreachableWorker — порт 1 гарантированно закрыт.
	unreachableWorker = "http://127.0.0.1:1/metrics"

	// covDeadBroker — брокер, который зонд не может опросить.
	covDeadBroker = "127.0.0.1:1"
	// covDegraded — HA-вердикт при нехватке брокеров.
	covDegraded = "degraded"
)

// discardLogger — логгер в никуда (для веток cfg.Log != nil).
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// snapshotEnv сохраняет и восстанавливает переменные процесса —
// handleSettingsPut пишет в os.Setenv.
func snapshotEnv(t *testing.T, keys ...string) {
	t.Helper()

	for _, key := range keys {
		old, ok := os.LookupEnv(key)

		t.Cleanup(func() {
			if ok {
				_ = os.Setenv(key, old)

				return
			}

			_ = os.Unsetenv(key)
		})
	}
}

// errRoundTripper — кастомный транспорт для worker-прокси тестов.
type errRoundTripper struct {
	resp *http.Response
	err  error
}

func (rt errRoundTripper) RoundTrip(
	req *http.Request,
) (*http.Response, error) {
	if rt.resp != nil {
		rt.resp.Request = req
	}

	return rt.resp, rt.err
}

func workerResponse(status int, ctype string, body string) *http.Response {
	header := http.Header{}

	if ctype != "" {
		header.Set("Content-Type", ctype)
	}

	return &http.Response{
		StatusCode: status,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// TestValidateRequest — интеграционный hook авторизации API:
// валидная сессия, отсутствие cookie и мусорная cookie.
func TestValidateRequest(t *testing.T) {
	s := newTestServer(t, time.Hour)

	h := s.Mount(nextHandler())

	// Без cookie — false.
	req := httptest.NewRequest(http.MethodGet, "/v1/chat", nil)

	if s.ValidateRequest(req) {
		t.Error("no cookie: ValidateRequest = true, want false")
	}

	// Валидная сессия — true.
	for _, c := range loginCookies(t, h) {
		req.AddCookie(c)
	}

	if !s.ValidateRequest(req) {
		t.Error("valid session: ValidateRequest = false, want true")
	}

	// Мусорная cookie — false (parseToken ошибка).
	req2 := httptest.NewRequest(http.MethodGet, "/v1/chat", nil)
	req2.AddCookie(&http.Cookie{Name: CookieName, Value: "garbage"})

	if s.ValidateRequest(req2) {
		t.Error("garbage cookie: ValidateRequest = true, want false")
	}
}

// TestParseTokenMalformed — ветки разбора token: нет точки,
// битый base64 payload/signature, payload без «|», не-число в
// времени истечения.
func TestParseTokenMalformed(t *testing.T) {
	s := newTestServer(t, time.Hour)

	cases := []struct {
		name  string
		token string
	}{
		{name: "no dot", token: "no-dot-token"},
		{name: "bad payload b64", token: "!!!.c2ln"},
		{name: "bad sig b64", token: "dXNlcnwxMjM0.###"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := s.parseToken(tc.token); err == nil {
				t.Errorf("parseToken(%q) must fail", tc.token)
			}
		})
	}

	// Payload без разделителя «|».
	payload := "nodelim"
	token := b64(payload) + "." + b64string(hmacSHA256(s.secret, payload))

	if _, _, err := s.parseToken(token); err == nil {
		t.Error("payload without separator must fail")
	}

	// Нечисловое время истечения.
	payload = "user|notanumber"
	token = b64(payload) + "." + b64string(hmacSHA256(s.secret, payload))

	if _, _, err := s.parseToken(token); err == nil {
		t.Error("non-numeric expiry must fail")
	}
}

// TestNewRandomSecretAndTTLPDefault — пустой Secret генерируется
// случайно (с warn-логом), нулевой TTL заменяется дефолтом; сервер
// после этого рабочий.
func TestNewRandomSecretAndTTLPDefault(t *testing.T) {
	s, err := New(Config{
		Enabled:  true,
		User:     testAdmin,
		Password: "secret-pass",
		TTL:      0,
		Log:      discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if len(s.secret) != 32 {
		t.Errorf("secret length = %d, want 32", len(s.secret))
	}

	if s.cfg.TTL != DefaultSessionTTL {
		t.Errorf("TTL = %v, want default", s.cfg.TTL)
	}

	// Логин на сгенерированном секрете работает.
	h := s.Mount(nextHandler())

	body := `{"username":"` + testAdmin + `","password":"secret-pass"}`
	lreq := httptest.NewRequest(
		http.MethodPost, "/ui/api/login", strings.NewReader(body),
	)
	lrec := httptest.NewRecorder()
	h.ServeHTTP(lrec, lreq)

	if lrec.Code != http.StatusOK {
		t.Errorf("login status = %d, want 200", lrec.Code)
	}
}

// TestServeStaticCustomFSErrors — ветки serveStatic: невалидный
// путь, отсутствующий файл, неизвестное расширение (octet-stream),
// HEAD без тела.
func TestServeStaticCustomFSErrors(t *testing.T) {
	s := newTestServer(t, time.Hour)
	s.static = fstest.MapFS{
		"index.html":      &fstest.MapFile{Data: []byte("<html></html>")},
		"app.css":         &fstest.MapFile{Data: []byte("body{}")},
		"file.unknownext": &fstest.MapFile{Data: []byte("x")},
	}

	// Путь вне fs.ValidPath («..»).
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	s.serveStatic(rec, req, "../bad.js")

	if rec.Code != http.StatusNotFound {
		t.Errorf("invalid path: status = %d, want 404", rec.Code)
	}

	// Файл отсутствует (не index.html).
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	rec = httptest.NewRecorder()
	s.serveStatic(rec, req, "missing.css")

	if rec.Code != http.StatusNotFound {
		t.Errorf("missing file: status = %d, want 404", rec.Code)
	}

	// Неизвестное расширение — application/octet-stream.
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	rec = httptest.NewRecorder()
	s.serveStatic(rec, req, "file.unknownext")

	if rec.Code != http.StatusOK {
		t.Fatalf("unknown ext: status = %d, want 200", rec.Code)
	}

	if ct := rec.Header().Get("Content-Type"); ct != "application/octet-stream" {
		t.Errorf("content-type = %q, want octet-stream", ct)
	}

	// HEAD — заголовки есть, тело пустое.
	req = httptest.NewRequest(http.MethodHead, "/", nil)
	rec = httptest.NewRecorder()
	s.serveStatic(rec, req, "app.css")

	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Errorf("HEAD: status = %d, body len = %d",
			rec.Code, rec.Body.Len())
	}
}

// TestHandleKafkaUsesCache — второй запрос в пределах TTL отдаёт
// кэшированный зонд (тот же ответ, без повторного опроса).
func TestHandleKafkaUsesCache(t *testing.T) {
	s := newTestServer(t, time.Hour)
	s.cfg.Kafka = KafkaSettings{Brokers: []string{covDeadBroker}}

	h := s.Mount(nextHandler())

	cookies := loginCookies(t, h)

	doGet := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/ui/api/kafka", nil)

		for _, c := range cookies {
			req.AddCookie(c)
		}

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		return rec
	}

	first := doGet()
	second := doGet()

	if first.Code != http.StatusOK || second.Code != http.StatusOK {
		t.Fatalf("status = %d/%d, want 200/200",
			first.Code, second.Code)
	}

	if first.Body.String() != second.Body.String() {
		t.Error("cached kafka response differs from fresh one")
	}
}

// TestBuildClusterInfoZeroBrokers — зонд удался, но брокеров в
// метаданных нет: degraded с явной причиной.
func TestBuildClusterInfoZeroBrokers(t *testing.T) {
	info := buildClusterInfo(kafka.ClusterSnapshot{}, nil, time.Now())

	if info.HAStatus != covDegraded {
		t.Errorf("ha_status = %q, want degraded", info.HAStatus)
	}

	if info.BrokerCount != 0 {
		t.Errorf("broker_count = %d, want 0", info.BrokerCount)
	}

	if !strings.Contains(info.HAReason, "не обнаружены") {
		t.Errorf("reason = %q, want no-brokers message", info.HAReason)
	}
}

// TestRestartGatewayNoHook — restart hook не настроен: 503.
func TestRestartGatewayNoHook(t *testing.T) {
	s := newTestServer(t, time.Hour)

	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodPost, "/ui/api/restart", nil)

	for _, c := range loginCookies(t, h) {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
}

// TestWorkerHealthEndpointErrors — worker/health: без сессии 401,
// без URL 503, невалидный URL и недостижимый worker — 502.
func TestWorkerHealthEndpointErrors(t *testing.T) {
	newSrv := func(url string) (*Server, http.Handler) {
		s := newTestServer(t, time.Hour)
		s.cfg.WorkerMetricsURL = url

		return s, s.Mount(nextHandler())
	}

	get := func(h http.Handler, withSession bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/ui/api/worker/health", nil)

		if withSession {
			for _, c := range loginCookies(t, h) {
				req.AddCookie(c)
			}
		}

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		return rec
	}

	// Без сессии — 401.
	_, h := newSrv(unreachableWorker)

	if rec := get(h, false); rec.Code != http.StatusUnauthorized {
		t.Errorf("no session: status = %d, want 401", rec.Code)
	}

	// Без URL — 503.
	_, h = newSrv("")

	if rec := get(h, true); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("no url: status = %d, want 503", rec.Code)
	}

	// Невалидный URL — 502.
	_, h = newSrv(badWorkerURL + "/metrics")

	if rec := get(h, true); rec.Code != http.StatusBadGateway {
		t.Errorf("bad url: status = %d, want 502", rec.Code)
	}

	// Недостижимый worker — 502.
	_, h = newSrv(unreachableWorker)

	if rec := get(h, true); rec.Code != http.StatusBadGateway {
		t.Errorf("unreachable: status = %d, want 502", rec.Code)
	}
}

// TestWorkerMetricsEndpointErrors — worker-metrics: невалидный URL
// и HTTP-ошибка upstream — 502; пустой Content-Type upstream
// заменяется дефолтным.
func TestWorkerMetricsEndpointErrors(t *testing.T) {
	newSrv := func(url string, rt errRoundTripper) *Server {
		s := newTestServer(t, time.Hour)
		s.cfg.WorkerMetricsURL = url
		s.workerClient = &http.Client{Transport: rt}

		return s
	}

	get := func(s *Server) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/ui/api/worker-metrics", nil)

		for _, c := range loginCookies(t, s.Mount(nextHandler())) {
			req.AddCookie(c)
		}

		rec := httptest.NewRecorder()
		s.Mount(nextHandler()).ServeHTTP(rec, req)

		return rec
	}

	// Невалидный URL — 502.
	s := newSrv(badWorkerURL, errRoundTripper{})

	if rec := get(s); rec.Code != http.StatusBadGateway {
		t.Errorf("bad url: status = %d, want 502", rec.Code)
	}

	// HTTP-ошибка upstream — 502 с кодом в сообщении.
	s = newSrv(unreachableWorker, errRoundTripper{
		resp: workerResponse(http.StatusInternalServerError, "", ""),
	})

	rec := get(s)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("upstream 500: status = %d, want 502", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), "HTTP 500") {
		t.Errorf("body = %q, want HTTP 500", rec.Body.String())
	}

	// Пустой Content-Type — дефолтный prometheus-тип.
	s = newSrv(unreachableWorker, errRoundTripper{
		resp: workerResponse(http.StatusOK, "", "kafka_consumer_lag 1\n"),
	})

	rec = get(s)

	if rec.Code != http.StatusOK {
		t.Fatalf("empty ctype: status = %d, want 200", rec.Code)
	}

	want := "text/plain; version=0.0.4; charset=utf-8"

	if ct := rec.Header().Get("Content-Type"); ct != want {
		t.Errorf("content-type = %q, want %q", ct, want)
	}
}

// TestRestartWorkerEndpointErrors — restart/worker: без сессии 401,
// без URL 503; невалидный URL и отказ worker'а — 502 со сбросом
// флага (повтор доступен, не 409).
func TestRestartWorkerEndpointErrors(t *testing.T) {
	post := func(s *Server) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/ui/api/restart/worker", nil)

		for _, c := range loginCookies(t, s.Mount(nextHandler())) {
			req.AddCookie(c)
		}

		rec := httptest.NewRecorder()
		s.Mount(nextHandler()).ServeHTTP(rec, req)

		return rec
	}

	// Без сессии — 401.
	s := newTestServer(t, time.Hour)
	s.cfg.WorkerMetricsURL = unreachableWorker

	req := httptest.NewRequest(http.MethodPost, "/ui/api/restart/worker", nil)
	rec := httptest.NewRecorder()
	s.Mount(nextHandler()).ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("no session: status = %d, want 401", rec.Code)
	}

	// Без URL — 503.
	s = newTestServer(t, time.Hour)

	if rec := post(s); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("no url: status = %d, want 503", rec.Code)
	}

	// Невалидный URL — 502; флаг сброшен, повтор снова 502.
	s = newTestServer(t, time.Hour)
	s.cfg.WorkerMetricsURL = badWorkerURL

	for range 2 {
		if rec := post(s); rec.Code != http.StatusBadGateway {
			t.Fatalf("bad url: status = %d, want 502", rec.Code)
		}
	}

	// Отказ worker'а (не 200) — 502; флаг сброшен.
	s = newTestServer(t, time.Hour)
	s.cfg.WorkerMetricsURL = unreachableWorker
	s.workerClient = &http.Client{Transport: errRoundTripper{
		resp: workerResponse(http.StatusConflict, "", "busy"),
	}}

	rec = post(s)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("rejected: status = %d, want 502", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), "worker restart rejected") {
		t.Errorf("body = %q, want rejected message", rec.Body.String())
	}

	if rec := post(s); rec.Code != http.StatusBadGateway {
		t.Errorf("retry after reject: status = %d, want 502 (not 409)",
			rec.Code)
	}
}

// TestSettingsMethodNotAllowed — settings принимает только GET/PUT;
// прочий метод — 405 с Allow: GET.
func TestSettingsMethodNotAllowed(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	req := httptest.NewRequest(http.MethodDelete, "/ui/api/settings", nil)

	for _, c := range loginCookies(t, st.server.Mount(nextHandler())) {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	st.server.Mount(nextHandler()).ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}

	if allow := rec.Header().Get("Allow"); allow != http.MethodGet {
		t.Errorf("Allow = %q, want GET", allow)
	}
}

// TestSettingsEnvFileIsDirectory — EnvFile указывает на каталог:
// ParseEnvFile и UpdateEnvFile падают → GET и PUT отвечают 500.
func TestSettingsEnvFileIsDirectory(t *testing.T) {
	snapshotEnv(t, "LOG_LEVEL")

	s := newTestServer(t, time.Hour)
	s.cfg.EnvFile = t.TempDir() // каталог — ReadFile вернёт ошибку

	h := s.Mount(nextHandler())

	cookies := loginCookies(t, h)

	req := httptest.NewRequest(http.MethodGet, "/ui/api/settings", nil)

	for _, c := range cookies {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("GET: status = %d, want 500", rec.Code)
	}

	body := `{"values":{"LOG_LEVEL":"info"}}`
	prec := httptest.NewRequest(
		http.MethodPut, "/ui/api/settings", strings.NewReader(body),
	)

	for _, c := range cookies {
		prec.AddCookie(c)
	}

	precm := httptest.NewRecorder()
	h.ServeHTTP(precm, prec)

	if precm.Code != http.StatusInternalServerError {
		t.Errorf("PUT: status = %d, want 500", precm.Code)
	}
}

// TestSettingsPutInvalidJSON — битое тело PUT — 400.
func TestSettingsPutInvalidJSON(t *testing.T) {
	st := newSettingsTestServer(t, "LOG_LEVEL=info\n")

	rec := st.doJSON(t, http.MethodPut, `{"values":`)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

// TestSettingsPutEmbedProvidersInvalid — невалидный JSON
// EMBEDDING_PROVIDERS: inherit возвращает as-is, валидация
// сообщает ошибку → 422, файл не изменён.
func TestSettingsPutEmbedProvidersInvalid(t *testing.T) {
	snapshotEnv(t, "EMBEDDING_PROVIDERS")

	st := newSettingsTestServer(t, "")

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"EMBEDDING_PROVIDERS":"notjson"}}`)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", rec.Code)
	}

	var resp SettingsSaveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if _, ok := resp.Errors["EMBEDDING_PROVIDERS"]; !ok {
		t.Errorf("errors = %v, want EMBEDDING_PROVIDERS key", resp.Errors)
	}
}

// TestSettingsPutEmbedProvidersEmpty — пустое значение составного
// секрета валидно (legacy-поведение) и сохраняется.
func TestSettingsPutEmbedProvidersEmpty(t *testing.T) {
	snapshotEnv(t, "EMBEDDING_PROVIDERS")

	st := newSettingsTestServer(t, "")

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"EMBEDDING_PROVIDERS":""}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var resp SettingsSaveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if len(resp.Saved) != 1 || resp.Saved[0] != "EMBEDDING_PROVIDERS" {
		t.Errorf("saved = %v, want [EMBEDDING_PROVIDERS]", resp.Saved)
	}
}

// TestSettingsPutTargetsEmpty — пустые цели скрапа валидны
// (скрапер выключен).
func TestSettingsPutTargetsEmpty(t *testing.T) {
	snapshotEnv(t, "PROVIDER_METRICS_TARGETS")

	st := newSettingsTestServer(t, "")

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"PROVIDER_METRICS_TARGETS":""}}`)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

// TestSettingsPutEmbedInheritCurrentInvalid — текущее значение
// EMBEDDING_PROVIDERS в .env битое: наследование ключей
// отключается, новое значение сохраняется как есть.
func TestSettingsPutEmbedInheritCurrentInvalid(t *testing.T) {
	snapshotEnv(t, "EMBEDDING_PROVIDERS")

	st := newSettingsTestServer(t, "EMBEDDING_PROVIDERS=notjson\n")

	newValue := `[{"name":"emb","url":"http://127.0.0.1:11434",` +
		`"type":"ollama","models":["nomic-embed-text"]}]`

	rec := st.doJSON(t, http.MethodPut,
		`{"values":{"EMBEDDING_PROVIDERS":`+jsonString(newValue)+`}}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

// TestSettingsHotApplyUnsupported — сервер без ApplyHot: hot-поле
// не применяется, ключ честно уходит в restart_required; пустой
// секрет попадает в skipped и не ломает отчёт.
func TestSettingsHotApplyUnsupported(t *testing.T) {
	snapshotEnv(t, "LOG_LEVEL", "OPENAI_KEY")

	s := newTestServer(t, time.Hour)
	s.cfg.Log = discardLogger()
	s.cfg.EnvFile = filepath.Join(t.TempDir(), ".env")

	if err := os.WriteFile(s.cfg.EnvFile, []byte("LOG_LEVEL=info\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	h := s.Mount(nextHandler())

	body := `{"values":{"LOG_LEVEL":"debug","OPENAI_KEY":""}}`
	req := httptest.NewRequest(
		http.MethodPut, "/ui/api/settings", strings.NewReader(body),
	)

	for _, c := range loginCookies(t, h) {
		req.AddCookie(c)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	var resp SettingsSaveResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if len(resp.HotApplied) != 0 {
		t.Errorf("hot_applied = %v, want empty", resp.HotApplied)
	}

	if len(resp.RestartRequired) != 1 || resp.RestartRequired[0] != "LOG_LEVEL" {
		t.Errorf("restart_required = %v, want [LOG_LEVEL]",
			resp.RestartRequired)
	}

	if len(resp.Skipped) != 1 || resp.Skipped[0] != "OPENAI_KEY" {
		t.Errorf("skipped = %v, want [OPENAI_KEY]", resp.Skipped)
	}
}

// TestApplyHotSessionTTL — ветки UI_SESSION_TTL в applyHot:
// невалидная длительность — ошибка, валидная — обновляет hotTTL.
func TestApplyHotSessionTTL(t *testing.T) {
	s := newTestServer(t, time.Hour)

	if err := s.applyHot("UI_SESSION_TTL", "notaduration"); err == nil {
		t.Error("invalid duration: applyHot = nil, want error")
	}

	if err := s.applyHot("UI_SESSION_TTL", "2h"); err != nil {
		t.Fatalf("valid duration: applyHot = %v", err)
	}

	if s.hotTTL != 2*time.Hour {
		t.Errorf("hotTTL = %v, want 2h", s.hotTTL)
	}
}

// TestCurrentValueUnknownKey — неизвестный ключ реестра — пустая
// строка (наследование ключей его не касается).
func TestCurrentValueUnknownKey(t *testing.T) {
	s := newTestServer(t, time.Hour)

	if v := s.currentValue("NO_SUCH_KEY", nil); v != "" {
		t.Errorf("currentValue = %q, want empty", v)
	}
}

// TestClientIPFallback — невалидный RemoteAddr используется как
// есть (лимит по строке, а не паника).
func TestClientIPFallback(t *testing.T) {
	if got := clientIP("not-an-address"); got != "not-an-address" {
		t.Errorf("clientIP = %q, want fallback to input", got)
	}
}

// jsonString кодирует строку как JSON-литерал (для вставки в тело
// запроса).
func jsonString(s string) string {
	data, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}

	return string(data)
}
