// Package ui обслуживает административный веб-интерфейс KILG
// (AUD-37): встроенный статический SPA, сессионная авторизация
// (HMAC-cookie) и небольшой JSON API для login/logout/session.
//
// UI — аддитивный слой: существующее API и авторизация API_KEYS
// не затрагиваются. Маршруты /ui/api/* и статические файлы
// обслуживаются здесь, остальные пути делегируются нижележащему
// handler'у gateway.
package ui

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/kafka"
)

const (
	// CookieName — имя session-cookie.
	CookieName = "kilg_session"

	// DefaultSessionTTL — срок жизни сессии по умолчанию.
	DefaultSessionTTL = 12 * time.Hour

	// maxLoginBody — ограничение тела login-запроса (защита от
	// абьювно больших payload).
	maxLoginBody = 4 << 10

	// apiPrefix — префикс UI API.
	apiPrefix = "/ui/api/"

	// staticPrefix — префикс статических ассетов SPA
	// (css/js/png/...); вынесен отдельно, чтобы внешний
	// веб-сервер мог гибко кэшировать/раздавать /static/*.
	staticPrefix = "/static/"
)

// Config — конфигурация UI.
// KafkaTLSSettings — отображение TLS-настроек Kafka.
type KafkaTLSSettings struct {
	Enabled    bool   `json:"enabled"`
	Insecure   bool   `json:"insecure"`
	CAFile     string `json:"ca_file,omitempty"`
	ServerName string `json:"server_name,omitempty"`
}

// KafkaSASLSettings — статус SASL (планируемый ACL, AUD-25).
type KafkaSASLSettings struct {
	Enabled bool   `json:"enabled"`
	Note    string `json:"note"`
}

// KafkaSettings — настройки Kafka для отображения в UI.
// Password-подобных значений здесь нет (SASL ещё не введён) —
// когда появится, маскировать в UI-слое.
type KafkaSettings struct {
	Brokers         []string          `json:"brokers"`
	Topics          []string          `json:"topics"`
	ConsumerGroup   string            `json:"consumer_group"`
	WorkerGroup     string            `json:"worker_group"`
	ConsumerStart   string            `json:"consumer_start"`
	AutoCreate      bool              `json:"auto_create"`
	Partitions      int               `json:"partitions"`
	Replication     int               `json:"replication"`
	MaxMessageBytes int64             `json:"max_message_bytes"`
	RequestTimeout  string            `json:"request_timeout"`
	LagInterval     string            `json:"lag_interval"`
	AddressRewrite  string            `json:"address_rewrite,omitempty"`
	TLS             KafkaTLSSettings  `json:"tls"`
	SASL            KafkaSASLSettings `json:"sasl"`
}

// KafkaBrokerInfo — брокер в ответе UI API.
type KafkaBrokerInfo struct {
	ID        int32  `json:"id"`
	Addr      string `json:"addr"`
	Connected bool   `json:"connected"`
}

// KafkaClusterInfo — живой статус кластера + HA.
type KafkaClusterInfo struct {
	Brokers     []KafkaBrokerInfo `json:"brokers"`
	Topics      []string          `json:"topics,omitempty"`
	BrokerCount int               `json:"broker_count"`
	HAStatus    string            `json:"ha_status"` // ok|degraded|unavailable
	HAReason    string            `json:"ha_reason,omitempty"`
	CheckedAt   string            `json:"checked_at"`
	Error       string            `json:"error,omitempty"`
}

// kafkaCacheTTL — свежесть зонда кластера (UI-refresh 10s).
const kafkaCacheTTL = 10 * time.Second

// haMinBrokers — минимум брокеров для HA-режима.
const haMinBrokers = 3

type Config struct {
	// Enabled — включён ли UI (UI_ENABLED).
	Enabled bool
	// User — логин администратора (UI_ADMIN_USER).
	User string
	// Password — пароль администратора (UI_ADMIN_PASSWORD).
	Password string
	// Secret — ключ подписи сессий (UI_SESSION_SECRET). Пустой —
	// случайный ключ на старте (сессии инвалидируются рестартом).
	Secret []byte
	// TTL — срок жизни сессии (UI_SESSION_TTL).
	TTL time.Duration
	// EnvFile — путь .env файла для страницы Settings (AUD-37).
	EnvFile string
	// ApplyHot — hot-применение настроек к работающему процессу
	// (LOG_LEVEL и т.п.); nil — hot-apply выключен.
	ApplyHot func(key, value string) error
	// Kafka — настройки Kafka для UI-страницы (отображение +
	// зонд кластера).
	Kafka KafkaSettings
	// Restart — hook перезапуска gateway (AUD-41): включает
	// draining и будит main (self-reexec). nil — endpoint 503.
	Restart func()
	// WorkerMetricsURL — worker /metrics для Kafka-дашборда
	// (UI_WORKER_METRICS_URL): kafka_consumer_lag экспортируется
	// только worker'ом. Пустая строка — endpoint выключен (503).
	WorkerMetricsURL string
	// Log — логгер (необязателен).
	Log *slog.Logger
}

// Server — handler UI.
type Server struct {
	cfg          Config
	secret       []byte
	static       fs.FS
	workerClient *http.Client
	loginLimiter *loginLimiter

	// restarting/workerRestarting — защита от повторного
	// перезапуска (AUD-41): второй вызов получает 409.
	restarting       atomic.Bool
	workerRestarting atomic.Bool

	// hotMu защищает hot-применяемые настройки UI (AUD-37
	// Settings): учётные данные и TTL меняются без рестарта —
	// credentialsOK/issueToken читают их на каждый запрос.
	hotMu       sync.RWMutex
	hotUser     string
	hotPassword string
	hotTTL      time.Duration

	// kafkaMu/kafkaAt/kafkaSnap — кэш зонда кластера (TTL).
	kafkaMu   sync.Mutex
	kafkaAt   time.Time
	kafkaSnap map[string]any
}

// New создаёт UI-сервер. Ошибка возможна только при сбое
// генерации случайного секрета.
func New(cfg Config) (*Server, error) {
	if cfg.TTL <= 0 {
		cfg.TTL = DefaultSessionTTL
	}

	secret := cfg.Secret
	if len(secret) == 0 {
		secret = make([]byte, 32)

		if _, err := rand.Read(secret); err != nil {
			return nil, fmt.Errorf("ui: session secret: %w", err)
		}

		if cfg.Log != nil {
			cfg.Log.Warn(
				"ui: session secret is random — sessions are " +
					"invalidated after restart; set UI_SESSION_SECRET " +
					"to persist",
			)
		}
	}

	srv := &Server{
		cfg:          cfg,
		secret:       secret,
		static:       staticFS(),
		loginLimiter: newLoginLimiter(),
		hotUser:      cfg.User,
		hotPassword:  cfg.Password,
		hotTTL:       cfg.TTL,
		workerClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}

	return srv, nil
}

// Mount оборачивает handler gateway: /ui/api/* обслуживает UI
// API, «/» — SPA-оболочку, /static/* — ассеты SPA (css/js/png),
// остальные пути делегируются next. Вынос ассетов под отдельный
// префикс позволяет гибко настраивать внешний веб-сервер
// (кэш/CDN/диск для /static/*) без влияния на API и SPA-роуты.
func (s *Server) Mount(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path

		switch {
		case strings.HasPrefix(p, apiPrefix):
			s.securityHeaders(w)
			s.handleAPI(w, r)
		case p == "/":
			s.securityHeaders(w)
			s.serveStatic(w, r, "index.html")
		case isAssetPath(p):
			s.securityHeaders(w)
			s.serveStatic(w, r, strings.TrimPrefix(p, staticPrefix))
		default:
			next.ServeHTTP(w, r)
		}
	})
}

// handleAPI маршрутизирует UI API.
func (s *Server) handleAPI(
	w http.ResponseWriter,
	r *http.Request,
) {
	if s.handleRestartRoute(w, r) {
		return
	}

	switch r.URL.Path {
	case apiPrefix + "login":
		s.requireMethod(w, r, http.MethodPost)
		s.handleLogin(w, r)
	case apiPrefix + "logout":
		s.requireMethod(w, r, http.MethodPost)
		s.handleLogout(w, r)
	case apiPrefix + "session":
		s.requireMethod(w, r, http.MethodGet)
		s.handleSession(w, r)
	case apiPrefix + "worker-metrics":
		s.requireMethod(w, r, http.MethodGet)
		s.handleWorkerMetrics(w, r)
	case apiPrefix + "kafka":
		s.requireMethod(w, r, http.MethodGet)
		s.handleKafka(w, r)
	case apiPrefix + "settings":
		s.handleSettings(w, r)
	default:
		writeJSONError(w, http.StatusNotFound, "not found")
	}
}

// requireMethod проверяет HTTP-метод (405 с Allow).
func (s *Server) requireMethod(
	w http.ResponseWriter,
	r *http.Request,
	method string,
) bool {
	if r.Method == method {
		return true
	}

	w.Header().Set("Allow", method)
	writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")

	return false
}

// handleLogin аутентифицирует администратора и ставит cookie.
func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxLoginBody)

	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}

	dec := json.NewDecoder(r.Body)

	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	if req.Username == "" || req.Password == "" {
		writeJSONError(w, http.StatusBadRequest,
			"username and password are required")

		return
	}

	// OWASP A07: brute-force защита — 10 попыток/минуту на IP.
	// Ключ — IP без порта: каждый запрос приходит с нового
	// исходного порта, RemoteAddr как ключ лимит никогда не
	// накапливал бы.
	if !s.loginLimiter.allow(clientIP(r.RemoteAddr)) {
		w.Header().Set("Retry-After", "60")
		writeJSONError(w, http.StatusTooManyRequests,
			"too many login attempts, try later")

		return
	}

	if !s.credentialsOK(req.Username, req.Password) {
		// Единое сообщение — не раскрываем, что угадано верно.
		writeJSONError(w, http.StatusUnauthorized, "invalid credentials")
		return
	}

	token, expires, err := s.issueToken(req.Username)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError,
			"session error")

		return
	}

	s.setSessionCookie(w, r, token, expires)

	if s.cfg.Log != nil {
		s.cfg.Log.Info("ui: login", "user", req.Username)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"user":       req.Username,
		"expires_at": expires.UTC().Format(time.RFC3339),
	})
}

// handleLogout гасит сессию.
func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     CookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})

	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleSession сообщает SPA, аутентифицирован ли текущий
// пользователь. Отвечает всегда 200 — SPA использует это для
// решения «LoginForm или приложение».
func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{"authenticated": false}

	if user, expires, ok := s.sessionFromRequest(r); ok {
		resp["authenticated"] = true
		resp["user"] = user
		resp["expires_at"] = expires.UTC().Format(time.RFC3339)
	}

	writeJSON(w, http.StatusOK, resp)
}

// credentialsOK сравнивает учётные данные с конфигурацией.
// Сравнение через SHA-256-дайджесты + constant-time hmac.Equal —
// время сравнения не зависит от длины и содержимого.
func (s *Server) credentialsOK(user, pass string) bool {
	s.hotMu.RLock()
	cfgUser := s.hotUser
	cfgPass := s.hotPassword
	s.hotMu.RUnlock()

	sumUser := sha256.Sum256([]byte(user))
	sumCfgUser := sha256.Sum256([]byte(cfgUser))
	sumPass := sha256.Sum256([]byte(pass))
	sumCfgPass := sha256.Sum256([]byte(cfgPass))

	return hmac.Equal(sumUser[:], sumCfgUser[:]) &&
		hmac.Equal(sumPass[:], sumCfgPass[:])
}

// issueToken создаёт подписанный session-token.
func (s *Server) issueToken(user string) (string, time.Time, error) {
	s.hotMu.RLock()
	ttl := s.hotTTL
	s.hotMu.RUnlock()

	expires := time.Now().Add(ttl)

	payload := user + "|" + strconv.FormatInt(expires.Unix(), 10)

	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(payload))

	token := b64(payload) + "." + b64string(mac.Sum(nil))

	return token, expires, nil
}

// parseToken проверяет подпись и срок token, возвращает user.
func (s *Server) parseToken(value string) (string, time.Time, error) {
	parts := strings.Split(value, ".")
	if len(parts) != 2 {
		return "", time.Time{}, errors.New("malformed token")
	}

	payload, err := unb64(parts[0])
	if err != nil {
		return "", time.Time{}, err
	}

	sig, err := unb64(parts[1])
	if err != nil {
		return "", time.Time{}, err
	}

	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(payload))

	if subtle.ConstantTimeCompare([]byte(sig), mac.Sum(nil)) != 1 {
		return "", time.Time{}, errors.New("bad signature")
	}

	idx := strings.LastIndex(payload, "|")
	if idx < 0 {
		return "", time.Time{}, errors.New("malformed payload")
	}

	user := payload[:idx]

	ts, err := strconv.ParseInt(payload[idx+1:], 10, 64)
	if err != nil {
		return "", time.Time{}, err
	}

	expires := time.Unix(ts, 0)
	if time.Now().After(expires) {
		return "", time.Time{}, errors.New("token expired")
	}

	return user, expires, nil
}

// sessionFromRequest извлекает пользователя из cookie запроса.
func (s *Server) sessionFromRequest(
	r *http.Request,
) (string, time.Time, bool) {
	cookie, err := r.Cookie(CookieName)
	if err != nil || cookie.Value == "" {
		return "", time.Time{}, false
	}

	user, expires, err := s.parseToken(cookie.Value)
	if err != nil {
		return "", time.Time{}, false
	}

	return user, expires, true
}

// handleKafka возвращает настройки Kafka и живой статус кластера
// (брокеры, HA, топики). Зонд кэшируется на kafkaCacheTTL —
// частые refresh'ы UI не долбят кластер.
func (s *Server) handleKafka(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	now := time.Now()

	s.kafkaMu.Lock()
	fresh := s.kafkaSnap != nil && now.Sub(s.kafkaAt) < kafkaCacheTTL
	cached := s.kafkaSnap
	s.kafkaMu.Unlock()

	if fresh {
		writeJSON(w, http.StatusOK, cached)
		return
	}

	tlsCfg := kafka.TLSConfig{
		Enabled:            s.cfg.Kafka.TLS.Enabled,
		InsecureSkipVerify: s.cfg.Kafka.TLS.Insecure,
		CAFile:             s.cfg.Kafka.TLS.CAFile,
		ServerName:         s.cfg.Kafka.TLS.ServerName,
	}

	snap, probeErr := kafka.ClusterInfo(
		s.cfg.Kafka.Brokers, tlsCfg, 0,
	)

	cluster := buildClusterInfo(snap, probeErr, now)
	resp := map[string]any{
		"settings": s.cfg.Kafka,
		"cluster":  cluster,
	}

	s.kafkaMu.Lock()
	s.kafkaAt = now
	s.kafkaSnap = resp
	s.kafkaMu.Unlock()

	writeJSON(w, http.StatusOK, resp)
}

// buildClusterInfo — статус кластера + HA-вердикт.
// HA: 3+ брокера — ok; 1-2 — degraded (предупреждение);
// зонд не удался — unavailable.
func buildClusterInfo(
	snap kafka.ClusterSnapshot,
	probeErr error,
	now time.Time,
) KafkaClusterInfo {
	info := KafkaClusterInfo{
		CheckedAt: now.UTC().Format(time.RFC3339),
	}

	if probeErr != nil {
		info.HAStatus = "unavailable"
		info.HAReason = probeErr.Error()
		info.Error = probeErr.Error()

		return info
	}

	for _, b := range snap.Brokers {
		info.Brokers = append(info.Brokers, KafkaBrokerInfo{
			ID:        b.ID,
			Addr:      b.Addr,
			Connected: b.Connected,
		})
	}

	info.BrokerCount = len(info.Brokers)
	info.Topics = snap.Topics

	switch {
	case info.BrokerCount >= haMinBrokers:
		info.HAStatus = "ok"
		info.HAReason = "HA: " + strconv.Itoa(info.BrokerCount) +
			" брокеров (требуется " + strconv.Itoa(haMinBrokers) + ")"
	case info.BrokerCount > 0:
		info.HAStatus = "degraded"
		info.HAReason = "HA не гарантирован: брокеров " +
			strconv.Itoa(info.BrokerCount) + ", для HA нужно " +
			strconv.Itoa(haMinBrokers)
	default:
		info.HAStatus = "degraded"
		info.HAReason = "брокеры не обнаружены в метаданных кластера"
	}

	return info
}

// requireSession — 401, если запрос без валидной сессии.
func (s *Server) requireSession(
	w http.ResponseWriter,
	r *http.Request,
) bool {
	if _, _, ok := s.sessionFromRequest(r); ok {
		return true
	}

	writeJSONError(w, http.StatusUnauthorized, "authentication required")

	return false
}

// handleRestartRoute маршрутизирует endpoint'ы перезапуска
// (AUD-41); true — путь обработан.
func (s *Server) handleRestartRoute(
	w http.ResponseWriter,
	r *http.Request,
) bool {
	switch r.URL.Path {
	case apiPrefix + "restart":
		s.requireMethod(w, r, http.MethodPost)
		s.handleRestartGateway(w, r)

		return true
	case apiPrefix + "restart/worker":
		s.requireMethod(w, r, http.MethodPost)
		s.handleRestartWorker(w, r)

		return true
	case apiPrefix + "worker/health":
		s.requireMethod(w, r, http.MethodGet)
		s.handleWorkerHealth(w, r)

		return true
	default:
		return false
	}
}

// handleRestartGateway перезапускает gateway (AUD-41): включает
// draining (новые запросы — 503 restarting) и будит main, который
// .drain'ит активные запросы и делает syscall.Exec себя же.
func (s *Server) handleRestartGateway(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	if s.cfg.Restart == nil {
		writeJSONError(
			w, http.StatusServiceUnavailable,
			"restart hook not configured",
		)

		return
	}

	if !s.restarting.CompareAndSwap(false, true) {
		writeJSONError(
			w, http.StatusConflict, "gateway already restarting",
		)

		return
	}

	s.cfg.Restart()

	writeJSON(w, http.StatusOK, map[string]any{
		"restarting": true,
		"component":  "gateway",
	})
}

// handleRestartWorker просит worker перезапустить себя
// (AUD-41) через его /admin/restart; ошибка связи — 502 и
// сброс флага (повтор доступен).
func (s *Server) handleRestartWorker(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	if s.cfg.WorkerMetricsURL == "" {
		writeJSONError(
			w, http.StatusServiceUnavailable,
			"worker URL not configured",
		)

		return
	}

	if !s.workerRestarting.CompareAndSwap(false, true) {
		writeJSONError(
			w, http.StatusConflict, "worker already restarting",
		)

		return
	}

	req, err := http.NewRequestWithContext(
		r.Context(), http.MethodPost,
		workerAdminBase(s.cfg.WorkerMetricsURL)+"/admin/restart",
		nil,
	)
	if err != nil {
		s.workerRestarting.Store(false)
		writeJSONError(w, http.StatusBadGateway, "invalid worker URL")

		return
	}

	resp, err := s.workerClient.Do(req)
	if err != nil {
		s.workerRestarting.Store(false)
		writeJSONError(w, http.StatusBadGateway, "worker unreachable")

		return
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		s.workerRestarting.Store(false)
		writeJSONError(
			w, http.StatusBadGateway,
			"worker restart rejected: "+resp.Status,
		)

		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"restarting": true,
		"component":  "worker",
	})
}

// handleWorkerHealth проксирует worker /health (AUD-41): UI
// поллит его после перезапуска worker'а.
func (s *Server) handleWorkerHealth(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	if s.cfg.WorkerMetricsURL == "" {
		writeJSONError(
			w, http.StatusServiceUnavailable,
			"worker URL not configured",
		)

		return
	}

	req, err := http.NewRequestWithContext(
		r.Context(), http.MethodGet,
		workerAdminBase(s.cfg.WorkerMetricsURL)+"/health",
		nil,
	)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "invalid worker URL")

		return
	}

	resp, err := s.workerClient.Do(req)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "worker unreachable")

		return
	}

	defer resp.Body.Close()

	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// workerAdminBase — base URL worker'а из WorkerMetricsURL
// (суффикс /metrics отбрасывается).
func workerAdminBase(metricsURL string) string {
	return strings.TrimSuffix(metricsURL, "/metrics")
}

// handleWorkerMetrics проксирует worker /metrics (AUD-37):
// kafka_consumer_lag экспортируется только worker'ом, а UI читает
// единственный gateway-порт. Session-only endpoint: URL берётся
// из конфигурации (не из запроса) — SSRF-поверхности нет.
func (s *Server) handleWorkerMetrics(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !s.requireSession(w, r) {
		return
	}

	if s.cfg.WorkerMetricsURL == "" {
		writeJSONError(
			w,
			http.StatusServiceUnavailable,
			"worker metrics URL not configured",
		)

		return
	}

	req, err := http.NewRequestWithContext(
		r.Context(), http.MethodGet, s.cfg.WorkerMetricsURL, nil,
	)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "invalid worker URL")

		return
	}

	resp, err := s.workerClient.Do(req)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "worker unreachable")

		return
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		writeJSONError(
			w,
			http.StatusBadGateway,
			"worker metrics: HTTP "+strconv.Itoa(resp.StatusCode),
		)

		return
	}

	ctype := resp.Header.Get("Content-Type")
	if ctype == "" {
		ctype = "text/plain; version=0.0.4; charset=utf-8"
	}

	w.Header().Set("Content-Type", ctype)
	w.Header().Set("Cache-Control", "no-cache")

	_, _ = io.Copy(w, resp.Body)
}

// ValidateRequest проверяет session-cookie запроса (для
// интеграции с авторизацией API: srv.SetExtraAuth). Возвращает
// true, если запрос аутентифицирован валидной UI-сессией.
func (s *Server) ValidateRequest(r *http.Request) bool {
	_, _, ok := s.sessionFromRequest(r)
	return ok
}

// setSessionCookie ставит HttpOnly session-cookie.
func (s *Server) setSessionCookie(
	w http.ResponseWriter,
	r *http.Request,
	token string,
	expires time.Time,
) {
	http.SetCookie(w, &http.Cookie{
		Name:     CookieName,
		Value:    token,
		Path:     "/",
		MaxAge:   int(time.Until(expires).Seconds()),
		Expires:  expires,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   r.TLS != nil,
	})
}

// securityHeaders выставляет protective-заголовки для UI-ответов.
func (s *Server) securityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy",
		"default-src 'self'; script-src 'self'; style-src 'self' "+
			"'unsafe-inline'; img-src 'self' data:; connect-src 'self'; "+
			"frame-ancestors 'none'; base-uri 'self'")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "same-origin")
}

// serveStatic отдаёт файл из встроенного SPA.
func (s *Server) serveStatic(
	w http.ResponseWriter,
	r *http.Request,
	name string,
) {
	if !fs.ValidPath(name) {
		writeJSONError(w, http.StatusNotFound, "not found")
		return
	}

	data, err := fs.ReadFile(s.static, name)
	if err != nil {
		// index.html отсутствует — frontend ещё не собран.
		if name == "index.html" {
			s.serveNotBuilt(w)
			return
		}

		writeJSONError(w, http.StatusNotFound, "not found")

		return
	}

	ctype := mime.TypeByExtension(path.Ext(name))
	if ctype == "" {
		ctype = "application/octet-stream"
	}

	// charset=utf-8 для text/* добавляет net/http автоматически.
	w.Header().Set("Content-Type", ctype)

	// Кэширование: SPA-оболочка (index.html) без content-hash —
	// только revalidation (no-cache), чтобы обновления доходили
	// сразу. Ассеты /static/* — браузерный кэш 5 минут; внешний
	// веб-сервер (nginx/CDN) может переопределить политику своей
	// конфигурацией.
	if name == "index.html" {
		w.Header().Set("Cache-Control", "no-cache")
	} else {
		w.Header().Set(
			"Cache-Control", "public, max-age=300",
		)
	}

	w.WriteHeader(http.StatusOK)

	if r.Method == http.MethodHead {
		return
	}

	_, _ = w.Write(data)
}

// serveNotBuilt — fallback, когда SPA не собран.
func (s *Server) serveNotBuilt(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(notBuiltHTML))
}

// notBuiltHTML — минимальная страница-заглушка.
const notBuiltHTML = `<!DOCTYPE html>
<html lang="ru"><head><meta charset="utf-8">
<title>KILG UI — frontend not built</title></head>
<body style="font-family:system-ui;padding:40px">
<h1>KILG admin UI не собран</h1>
<p>Выполните <code>make frontend</code> (Node + pnpm), затем
пересоберите gateway (<code>make build-mac</code>) и перезапустите.</p>
</body></html>`

// isAssetPath разрешает только пути статических ассетов SPA под
// префиксом /static/ (белый список расширений, без path
// traversal). Корневые пути ассетов больше не обслуживаются:
// всё под /static/ — гибкость для внешнего веб-сервера.
func isAssetPath(p string) bool {
	if !strings.HasPrefix(p, staticPrefix) {
		return false
	}

	name := strings.TrimPrefix(p, staticPrefix)

	// Строгий контракт: имя должно быть уже очищенным
	// (path.Clean) и без ".."-элементов; иначе путь делегируется
	// API gateway единым образом (404 из UI-сервера не возникает).
	if name == "" ||
		name != path.Clean(name) ||
		strings.Contains(name, "..") {
		return false
	}

	switch path.Ext(name) {
	case ".js", ".css", ".svg", ".png", ".ico", ".map", ".woff2":
		return true
	default:
		return false
	}
}

// writeJSON кодирует JSON-ответ.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeJSONError — ошибка в формате API gateway.
func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "invalid_request_error",
			"code":    code,
		},
	})
}

func b64(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func b64string(b []byte) string {
	return base64.RawURLEncoding.EncodeToString(b)
}

func unb64(s string) (string, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return "", err
	}

	return string(b), nil
}
