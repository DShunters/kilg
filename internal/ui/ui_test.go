package ui

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/kafka"
)

// testAdmin — логин тестового сервера (goconst).
const testAdmin = "admin"

// newTestServer — сервер с фиксированным секретом для тестов.
func newTestServer(t *testing.T, ttl time.Duration) *Server {
	t.Helper()

	s, err := New(Config{
		Enabled:  true,
		User:     testAdmin,
		Password: "secret-pass",
		Secret:   []byte("test-secret"),
		TTL:      ttl,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	return s
}

// nextHandler — заглушка API gateway.
func nextHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("api"))
	})
}

func TestLoginOK(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	body := `{"username":"` + testAdmin + `","password":"secret-pass"}`

	req := httptest.NewRequest(http.MethodPost, "/ui/api/login",
		strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body)
	}

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("json: %v", err)
	}

	if resp["ok"] != true || resp["user"] != "admin" {
		t.Errorf("resp = %v", resp)
	}

	assertSessionCookie(t, rec.Result().Cookies())
}

// assertSessionCookie проверяет attributes session-cookie.
func assertSessionCookie(t *testing.T, cookies []*http.Cookie) {
	t.Helper()

	if len(cookies) != 1 || cookies[0].Name != CookieName {
		t.Fatalf("cookies = %v", cookies)
	}

	c := cookies[0]
	if !c.HttpOnly || c.SameSite != http.SameSiteLaxMode ||
		c.Path != "/" || c.MaxAge <= 0 {
		t.Errorf("cookie attrs wrong: %+v", c)
	}
}

func TestLoginBadCredentials(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodPost, "/ui/api/login",
		strings.NewReader(`{"username":"admin","password":"wrong"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), "invalid credentials") {
		t.Errorf("body = %s", rec.Body)
	}
}

func TestLoginMissingFields(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	for _, body := range []string{
		`{"username":"admin"}`,
		`{"password":"x"}`,
		`{}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/ui/api/login",
			strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: status = %d, want 400", body, rec.Code)
		}
	}
}

func TestLoginInvalidJSON(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodPost, "/ui/api/login",
		strings.NewReader(`{not json`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestLoginBodyLimit(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	big := `{"username":"` + strings.Repeat("a", maxLoginBody+10) +
		`","password":"x"}`

	req := httptest.NewRequest(http.MethodPost, "/ui/api/login",
		strings.NewReader(big))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestLoginMethodNotAllowed(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodGet, "/ui/api/login", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}

	if rec.Header().Get("Allow") != http.MethodPost {
		t.Errorf("Allow = %q", rec.Header().Get("Allow"))
	}
}

func TestSessionEndpoint(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	// Без cookie — authenticated=false (всегда 200).
	req := httptest.NewRequest(http.MethodGet, "/ui/api/session", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	var anon map[string]any

	_ = json.Unmarshal(rec.Body.Bytes(), &anon)
	if anon["authenticated"] != false {
		t.Errorf("anon = %v", anon)
	}

	// С cookie — authenticated=true + user.
	token, _, err := s.issueToken("admin")
	if err != nil {
		t.Fatalf("issueToken: %v", err)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/ui/api/session", nil)
	req2.AddCookie(&http.Cookie{Name: CookieName, Value: token})

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)

	var auth map[string]any

	_ = json.Unmarshal(rec2.Body.Bytes(), &auth)
	if auth["authenticated"] != true || auth["user"] != "admin" {
		t.Errorf("auth = %v", auth)
	}
}

func TestLogoutClearsCookie(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodPost, "/ui/api/logout", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || cookies[0].MaxAge != -1 {
		t.Errorf("cookies = %v", cookies)
	}
}

func TestAPIUnknownRoute(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodGet, "/ui/api/nope", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestMountDelegatesAPI(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	for _, p := range []string{"/v1/models", "/health", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusTeapot {
			t.Errorf("path %s: status = %d, want 418 (delegated)",
				p, rec.Code)
		}
	}
}

func TestStaticServing(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	// "/" — индекс SPA (после `make frontend` он существует).
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), `id="app"`) &&
		!strings.Contains(rec.Body.String(), "frontend not built") {
		t.Errorf("unexpected index body: %s", rec.Body.String()[:80])
	}
}

func TestStaticFallbackNotBuilt(t *testing.T) {
	s := newTestServer(t, time.Hour)
	// Подменяем FS на пустой — index.html отсутствует.
	s.static = fstest.MapFS{".gitkeep": &fstest.MapFile{Data: []byte("")}}

	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	if !strings.Contains(rec.Body.String(), "frontend not built") {
		t.Errorf("fallback missing: %s", rec.Body.String()[:80])
	}
}

func TestStaticAssetTraversal(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	// path traversal через %%2e%2e не проходит валидацию имени.
	req := httptest.NewRequest(http.MethodGet, "/..%2f..%2fetc", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	// "/..%2f.." не asset-путь (нет расширения) → делегирование
	// в next (418) либо 404 — главное, неутечки файлов системы.
	if rec.Code == http.StatusOK &&
		strings.Contains(rec.Body.String(), "root:") {
		t.Error("file leak via traversal")
	}
}

func TestSecurityHeaders(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	req := httptest.NewRequest(http.MethodGet, "/ui/api/session", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	hh := rec.Header()
	if !strings.Contains(hh.Get("Content-Security-Policy"), "default-src 'self'") {
		t.Errorf("CSP = %q", hh.Get("Content-Security-Policy"))
	}

	if hh.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("nosniff = %q", hh.Get("X-Content-Type-Options"))
	}

	if hh.Get("X-Frame-Options") != "DENY" {
		t.Errorf("XFO = %q", hh.Get("X-Frame-Options"))
	}
}

func TestTokenTampered(t *testing.T) {
	s := newTestServer(t, time.Hour)

	token, _, err := s.issueToken("admin")
	if err != nil {
		t.Fatalf("issueToken: %v", err)
	}

	parts := strings.Split(token, ".")
	// Инвертируем символ в подписи.
	sig := []byte(parts[1])
	if sig[0] == 'A' {
		sig[0] = 'B'
	} else {
		sig[0] = 'A'
	}

	parts[1] = string(sig)

	if _, _, err := s.parseToken(strings.Join(parts, ".")); err == nil {
		t.Error("tampered token accepted")
	}
}

func TestTokenExpired(t *testing.T) {
	s := newTestServer(t, time.Hour)

	// Токен с уже истёкшим сроком.
	payload := "admin|" + base64int(time.Now().Add(-time.Hour).Unix())
	mac := hmacSHA256(s.secret, payload)
	token := b64(payload) + "." + b64string(mac)

	if _, _, err := s.parseToken(token); err == nil {
		t.Error("expired token accepted")
	}
}

func TestTokenWrongUserPayload(t *testing.T) {
	s := newTestServer(t, time.Hour)

	// Payload без «|».
	payload := base64int(123) // просто другие байты
	mac := hmacSHA256(s.secret, payload)
	token := b64(payload) + "." + b64string(mac)

	if _, _, err := s.parseToken(token); err == nil {
		t.Error("payload without separator accepted")
	}
}

// hmacSHA256 — хелпер для ручного подписывания в тестах.
func hmacSHA256(secret []byte, payload string) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(payload))

	return mac.Sum(nil)
}

// base64int — кодирование unix-timestamp в base64 (для тестовых
// payload).
func base64int(ts int64) string {
	return base64.RawURLEncoding.EncodeToString(
		[]byte(strconv.FormatInt(ts, 10)),
	)
}

// TestWorkerMetrics — AUD-37: proxy worker /metrics.
func TestWorkerMetrics(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("kafka_consumer_lag 5\n"))
		},
	))
	defer upstream.Close()

	// Без worker URL — 503.
	sNoURL := newTestServer(t, time.Hour)
	hNoURL := sNoURL.Mount(nextHandler())

	// С worker URL.
	s := newTestServer(t, time.Hour)
	s.cfg.WorkerMetricsURL = upstream.URL
	h := s.Mount(nextHandler())

	// 401 без сессии.
	req := httptest.NewRequest(http.MethodGet, "/ui/api/worker-metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("no session: status = %d, want 401", rec.Code)
	}

	// С сессией — 200 + тело upstream.
	body := `{"username":"` + testAdmin + `","password":"secret-pass"}`
	lreq := httptest.NewRequest(http.MethodPost, "/ui/api/login", strings.NewReader(body))
	lrec := httptest.NewRecorder()
	h.ServeHTTP(lrec, lreq)
	cookies := lrec.Result().Cookies()

	req2 := httptest.NewRequest(http.MethodGet, "/ui/api/worker-metrics", nil)
	for _, c := range cookies {
		req2.AddCookie(c)
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("session: status = %d, want 200", rec2.Code)
	}

	if !strings.Contains(rec2.Body.String(), "kafka_consumer_lag 5") {
		t.Errorf("body = %q", rec2.Body.String())
	}

	// Пустой URL — 503.
	req3 := httptest.NewRequest(http.MethodGet, "/ui/api/worker-metrics", nil)
	for _, c := range cookies {
		req3.AddCookie(c)
	}

	rec3 := httptest.NewRecorder()
	hNoURL.ServeHTTP(rec3, req3)

	if rec3.Code != http.StatusServiceUnavailable {
		t.Fatalf("no worker url: status = %d, want 503", rec3.Code)
	}

	// Недостижимый worker — 502.
	sBad := newTestServer(t, time.Hour)
	sBad.cfg.WorkerMetricsURL = "http://127.0.0.1:1/metrics"
	hBad := sBad.Mount(nextHandler())

	req4 := httptest.NewRequest(http.MethodGet, "/ui/api/worker-metrics", nil)
	for _, c := range cookies {
		req4.AddCookie(c)
	}

	rec4 := httptest.NewRecorder()
	hBad.ServeHTTP(rec4, req4)

	if rec4.Code != http.StatusBadGateway {
		t.Fatalf("bad worker: status = %d, want 502", rec4.Code)
	}
}

// TestKafkaEndpoint — AUD-37: /ui/api/kafka — настройки + статус
// кластера. Недостижимые брокеры → ha_status=unavailable (живой
// зонд 127.0.0.1:1).
func TestKafkaEndpoint(t *testing.T) {
	s := newTestServer(t, time.Hour)
	s.cfg.Kafka = KafkaSettings{
		Brokers: []string{"127.0.0.1:1"},
		Topics:  []string{"llm.requests"},
		TLS:     KafkaTLSSettings{Enabled: true, ServerName: "kafka.example"},
		SASL:    KafkaSASLSettings{Enabled: false, Note: "plan"},
	}
	h := s.Mount(nextHandler())

	// 401 без сессии.
	req := httptest.NewRequest(http.MethodGet, "/ui/api/kafka", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("no session: status = %d, want 401", rec.Code)
	}

	// С сессией — 200 + settings + cluster unavailable.
	req2 := httptest.NewRequest(http.MethodGet, "/ui/api/kafka", nil)
	for _, c := range loginCookies(t, h) {
		req2.AddCookie(c)
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec2.Code, rec2.Body.String())
	}

	var resp struct {
		Settings KafkaSettings    `json:"settings"`
		Cluster  KafkaClusterInfo `json:"cluster"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	assertKafkaResponse(t, resp.Settings, resp.Cluster)
}

// assertKafkaResponse — проверки settings/cluster (cyclop-хелпер).
func assertKafkaResponse(
	t *testing.T,
	settings KafkaSettings,
	cluster KafkaClusterInfo,
) {
	t.Helper()

	if len(settings.Brokers) != 1 || settings.Brokers[0] != "127.0.0.1:1" {
		t.Errorf("settings brokers = %v", settings.Brokers)
	}

	if !settings.TLS.Enabled || settings.TLS.ServerName != "kafka.example" {
		t.Errorf("settings tls = %+v", settings.TLS)
	}

	if cluster.HAStatus != "unavailable" {
		t.Errorf("ha_status = %q, want unavailable", cluster.HAStatus)
	}

	if cluster.Error == "" {
		t.Error("cluster error empty for unreachable brokers")
	}
}

// loginCookies — логин и cookie сессии (cyclop-хелпер).
func loginCookies(t *testing.T, h http.Handler) []*http.Cookie {
	t.Helper()

	body := `{"username":"` + testAdmin + `","password":"secret-pass"}`
	lreq := httptest.NewRequest(
		http.MethodPost, "/ui/api/login", strings.NewReader(body),
	)
	lrec := httptest.NewRecorder()
	h.ServeHTTP(lrec, lreq)

	return lrec.Result().Cookies()
}

// TestBuildClusterInfoHA — HA-вердикты: ok/degraded/unavailable.
func TestBuildClusterInfoHA(t *testing.T) {
	now := time.Now()

	// 3 брокера — ok.
	info := buildClusterInfo(
		kafka.ClusterSnapshot{Brokers: []kafka.BrokerStatus{
			{ID: 1}, {ID: 2}, {ID: 3},
		}}, nil, now,
	)
	if info.HAStatus != "ok" || info.BrokerCount != 3 {
		t.Errorf("3 brokers: status=%q count=%d, want ok/3", info.HAStatus, info.BrokerCount)
	}

	// 2 брокера — degraded (предупреждение).
	info = buildClusterInfo(
		kafka.ClusterSnapshot{Brokers: []kafka.BrokerStatus{{ID: 1}, {ID: 2}}},
		nil, now,
	)
	if info.HAStatus != "degraded" {
		t.Errorf("2 brokers: status=%q, want degraded", info.HAStatus)
	}

	if !strings.Contains(info.HAReason, "3") {
		t.Errorf("reason should mention 3: %q", info.HAReason)
	}

	// 1 брокер — degraded.
	info = buildClusterInfo(
		kafka.ClusterSnapshot{Brokers: []kafka.BrokerStatus{{ID: 1}}}, nil, now,
	)
	if info.HAStatus != "degraded" {
		t.Errorf("1 broker: status=%q, want degraded", info.HAStatus)
	}

	// Ошибка зонда — unavailable.
	info = buildClusterInfo(
		kafka.ClusterSnapshot{}, errors.New("connect refused"), now,
	)
	if info.HAStatus != "unavailable" {
		t.Errorf("probe error: status=%q, want unavailable", info.HAStatus)
	}
}

// TestStaticPrefixContract — ассеты SPA отдаются только под
// /static/; корневые пути ассетов делегируются API gateway.
func TestStaticPrefixContract(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	for _, asset := range []string{
		"/static/styles.css",
		"/static/KiLG.png",
		"/static/main.js",
	} {
		req := httptest.NewRequest(http.MethodGet, asset, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Errorf("%s: status = %d", asset, rec.Code)
		}
	}

	for _, root := range []string{"/styles.css", "/KiLG.png"} {
		req := httptest.NewRequest(http.MethodGet, root, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusTeapot {
			t.Errorf("%s: status = %d, want 418 (delegate to API)",
				root, rec.Code)
		}
	}

	req := httptest.NewRequest(
		http.MethodGet, "/static/styles.css", nil,
	)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if !strings.Contains(rec.Body.String(), `url("/static/KiLG.png")`) {
		t.Error("css must reference /static/KiLG.png")
	}
}

// TestStaticHardening — регрессии security-ревью статического
// роутинга: traversal (включая encoded), whitelist расширений,
// HEAD и кэш-заголовки.
func TestStaticHardening(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	// Traversal и encoded-варианты не должны пробивать корень FS.
	for _, p := range []string{
		"/static/../etc/passwd",
		"/static/..%2fstyles.css",
		"/static/%2e%2e/KiLG.png",
		"/static/./styles.css",
	} {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusTeapot {
			t.Errorf("%s: status = %d, want 418 (delegate)",
				p, rec.Code)
		}
	}

	// .html под /static/ не раздаётся: index только через «/».
	req := httptest.NewRequest(http.MethodGet, "/static/index.html", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTeapot {
		t.Errorf("/static/index.html: status = %d", rec.Code)
	}

	// Кэш-политика: оболочка no-cache, ассеты max-age=300.
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
		t.Errorf("index cache = %q", got)
	}

	req = httptest.NewRequest(
		http.MethodGet, "/static/KiLG.png", nil,
	)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if got := rec.Header().Get(
		"Cache-Control",
	); got != "public, max-age=300" {
		t.Errorf("asset cache = %q", got)
	}

	// HEAD — заголовки без тела.
	req = httptest.NewRequest(http.MethodHead, "/static/KiLG.png", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Errorf("HEAD: code = %d, body = %d",
			rec.Code, rec.Body.Len())
	}
}
