// Package api implements the OpenAI-compatible HTTP gateway.
package api

import (
	"errors"
	"strconv"

	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
	"github.com/kafka-llm-gateway/gateway/internal/router"
	"github.com/kafka-llm-gateway/gateway/internal/streaming"
)

// Server is the HTTP gateway.
type Server struct {
	cfg      config.Config
	producer kafka.EventProducer
	topics   kafka.Topics
	router   *router.Router
	jobs     *jobs.Manager
	dispatch *streaming.Dispatcher
	replay   kafka.Reader
	metrics  *observability.Metrics
	log      *slog.Logger

	// Direct providers for non-async routes.
	providers map[string]providers.Provider

	// HA-кластер embeddings (AUD-39): nil — legacy-путь
	// (ollama EmbedderOf); подменяется горячо из настроек.
	embedMu      sync.RWMutex
	embedCluster *embedding.Cluster

	// Idempotency key -> request id (с TTL, AUD-09).
	idemMu sync.Mutex
	idem   map[string]idemEntry

	// metricsHandler serves /metrics (Prometheus).
	metricsHandler http.Handler
	// extraAuth — дополнительная авторизация (UI-сессия, AUD-37);
	// nil — только API_KEYS.
	extraAuth func(*http.Request) bool

	// draining — режим перезапуска (AUD-41): новые запросы
	// получают 503 restarting, активные дорабатываются.
	draining atomic.Bool
	maxBytes atomic.Int64
}

// idemEntry — запись идемпотентности с временем истечения (AUD-09).
//
// expiresAt нулевой означает «без истечения» (TTL <= 0).
type idemEntry struct {
	requestID string
	expiresAt time.Time
}

// expired сообщает, что запись устарела.
func (e idemEntry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && now.After(e.expiresAt)
}

// NewServer builds the gateway server.
func NewServer(
	cfg config.Config,
	producer kafka.EventProducer,
	topics kafka.Topics,
	rt *router.Router,
	jm *jobs.Manager,
	dispatch *streaming.Dispatcher,
	replay kafka.Reader,
	metrics *observability.Metrics,
	log *slog.Logger,
	provs map[string]providers.Provider,
) *Server {
	s := &Server{
		cfg:       cfg,
		producer:  producer,
		topics:    topics,
		router:    rt,
		jobs:      jm,
		dispatch:  dispatch,
		replay:    replay,
		metrics:   metrics,
		log:       log,
		providers: provs,
		idem:      map[string]idemEntry{},
	}

	// AUD-42: лимит тела — горячо меняемый (atomic).
	s.maxBytes.Store(cfg.MaxRequestBytes)

	return s
}

// SetMaxRequestBytes горячо обновляет лимит тела HTTP-запроса
// (AUD-42): применяется к следующим запросам без рестарта.
func (s *Server) SetMaxRequestBytes(v int64) {
	s.maxBytes.Store(v)
}

// SetDraining включает режим перезапуска (AUD-41): новые
// запросы получают 503, активные дорабатываются (drain).
func (s *Server) SetDraining(v bool) {
	s.draining.Store(v)
}

// withDraining отклоняет новые запросы во время перезапуска
// (AUD-41): 503 с кодом restarting — клиент (UI) по нему
// отличает перезапуск от отказа и ждёт восстановления.
func (s *Server) withDraining(next http.Handler) http.Handler {
	return http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if s.draining.Load() {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{
					"error": map[string]any{
						"message": "gateway is restarting",
						"type":    "invalid_request_error",
						"code":    "restarting",
					},
				})

				return
			}

			next.ServeHTTP(w, r)
		},
	)
}

// SetMetricsHandler wires the Prometheus handler for /metrics.
func (s *Server) SetMetricsHandler(h http.Handler) { s.metricsHandler = h }

// SetExtraAuth устанавливает дополнительную авторизацию: запрос
// проходит, если валидна API_KEYS-метка ИЛИ extraAuth (UI-сессия,
// AUD-37). Вызывается до запуска сервера.
func (s *Server) SetExtraAuth(fn func(*http.Request) bool) {
	s.extraAuth = fn
}

// Handler builds the HTTP mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Chat Completions
	mux.HandleFunc("POST /v1/chat/completions", s.handleChat)
	mux.HandleFunc("GET /v1/chat/completions/{id}", s.handleGetCompletion)
	mux.HandleFunc("DELETE /v1/chat/completions/{id}", s.handleCancelCompletion)
	mux.HandleFunc("GET /v1/chat/completions/{id}/messages", s.handleGetCompletionMessages)

	// Models
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("GET /v1/models/{id}", s.handleGetModel)

	// Health & Metrics
	mux.HandleFunc("GET /v1/health", s.handleHealth)
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /ready", s.handleReady)
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	// Jobs (async)
	mux.HandleFunc("GET /v1/jobs", s.handleJobsList)
	mux.HandleFunc("GET /v1/jobs/{id}", s.handleJob)
	mux.HandleFunc("GET /v1/jobs/{id}/events", s.handleJobEvents)
	mux.HandleFunc("DELETE /v1/jobs/{id}", s.handleCancelJob)

	// Embeddings
	mux.HandleFunc("POST /v1/embeddings", s.handleEmbeddings)
	mux.HandleFunc("POST /v1/responses", s.handleResponses)

	return s.withDraining(
		s.withAuth(withLogging(s.log, withCORS(mux))),
	)
}

// withCORS adds CORS headers for browser clients.
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set(
			"Access-Control-Allow-Headers",
			"Content-Type, Authorization, Idempotency-Key, "+
				"Last-Event-ID, Prefer",
		)

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// withLogging adds request logging.
func withLogging(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		next.ServeHTTP(w, r)
		log.Debug("http",
			"method", r.Method,
			"path", r.URL.Path,
			"dur", time.Since(start).String(),
		)
	})
}

// withAuth enforces Bearer auth when API keys are configured.
// Дополнительный способ авторизации — s.extraAuth (UI-сессия,
// AUD-37): запрос проходит, если валидна API_KEYS-метка ИЛИ
// сессия.
func (s *Server) withAuth(next http.Handler) http.Handler {
	if len(s.cfg.APIKeys) == 0 {
		return next
	}

	allowed := map[string]struct{}{}
	for _, k := range s.cfg.APIKeys {
		allowed[k] = struct{}{}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Health/metrics endpoints are open.
		if isPublicEndpoint(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		auth := r.Header.Get("Authorization")
		token := bearerToken(auth)

		_, hasKey := allowed[token]
		extraOK := s.extraAuth != nil && s.extraAuth(r)

		if !hasKey && !extraOK {
			writeJSONError(w, http.StatusUnauthorized, "invalid api key")
			return
		}

		next.ServeHTTP(w, r)
	})
}

// bearerToken извлекает токен из заголовка Authorization.
//
// Схема регистронезависима (RFC 7235): «bearer x» эквивалентно
// «Bearer x» (AUD-16). Если схемы нет — заголовок целиком трактуется
// как токен (прежнее поведение, BC).
func bearerToken(auth string) string {
	const scheme = "Bearer "

	if len(auth) > len(scheme) &&
		strings.EqualFold(auth[:len(scheme)], scheme) {
		return auth[len(scheme):]
	}

	return auth
}

func isPublicEndpoint(path string) bool {
	// /metrics НАМЕРЕННО не публичный (AUD-35): при заданных
	// API_KEYS метрики требуют Bearer-токен (Prometheus
	// scrape_config bearer_token). /health и /ready остаются
	// открытыми для probes.
	publicPaths := []string{"/health", "/ready", "/v1/health"}
	for _, p := range publicPaths {
		if path == p {
			return true
		}
	}

	return false
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// errorTypeForStatus — OpenAI-тип ошибки по HTTP-статусу
// (AUD-38: раньше все ошибки имели type invalid_request_error).
func errorTypeForStatus(status int) protocol.APIErrorType {
	switch {
	case status == http.StatusUnauthorized:
		return protocol.ErrTypeAuthentication
	case status == http.StatusForbidden:
		return protocol.ErrTypePermission
	case status == http.StatusNotFound:
		return protocol.ErrTypeNotFound
	case status == http.StatusTooManyRequests:
		return protocol.ErrTypeRateLimit
	case status == http.StatusBadGateway,
		status == http.StatusServiceUnavailable:
		return protocol.ErrTypeUpstream
	case status >= 500:
		return protocol.ErrTypeServerError
	default:
		return protocol.ErrTypeInvalidRequest
	}
}

// statusErrorCodes — строковые коды ошибок по HTTP-статусу
// (OpenAI-стиль; раньше отдавался числовой HTTP-код).
var statusErrorCodes = map[int]string{
	http.StatusBadRequest:            "bad_request",
	http.StatusUnauthorized:          "authentication_error",
	http.StatusForbidden:             "permission_error",
	http.StatusNotFound:              "not_found",
	http.StatusRequestTimeout:        "timeout",
	http.StatusConflict:              "conflict",
	http.StatusRequestEntityTooLarge: "payload_too_large",
	http.StatusUnprocessableEntity:   "unprocessable",
	http.StatusTooManyRequests:       "rate_limit_exceeded",
	http.StatusBadGateway:            "bad_gateway",
	http.StatusServiceUnavailable:    "service_unavailable",
	http.StatusGatewayTimeout:        "gateway_timeout",
}

// errCodeGeneric — код ошибки по умолчанию.
const errCodeGeneric = "error"

// errorCodeForStatus — строковый код ошибки по статусу.
func errorCodeForStatus(status int) string {
	if code, ok := statusErrorCodes[status]; ok {
		return code
	}

	return errCodeGeneric
}

// writeAPIError — публичный ответ ошибки OpenAI-формата:
// {"error":{"message","type","param","code"}}.
func writeAPIError(
	w http.ResponseWriter,
	status int,
	body protocol.ErrorBody,
) {
	writeJSON(w, status, body.Response())
}

// writeJSONError — ошибка с автоматическим маппингом статуса
// в type/code (OpenAI-формат, AUD-38).
func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeAPIError(
		w, code,
		*protocol.NewErrorBody(msg, errorTypeForStatus(code)).
			WithCode(errorCodeForStatus(code)),
	)
}

// writeJSONErrorParam — ошибка с указанием поля запроса.
func writeJSONErrorParam(
	w http.ResponseWriter,
	code int,
	msg string,
	param string,
) {
	writeAPIError(
		w, code,
		*protocol.NewErrorBody(msg, errorTypeForStatus(code)).
			WithParam(param).
			WithCode(errorCodeForStatus(code)),
	)
}

// writeProviderError — маппинг ошибки провайдера в публичный
// ответ (AUD-38): structured ProviderError → статус/тип/код/
// Retry-After; 5xx upstream → 502; прочее → generic 502.
func writeProviderError(w http.ResponseWriter, err error) {
	var pErr *providers.ProviderError

	if errors.As(err, &pErr) {
		status := pErr.StatusCode

		if status >= 500 {
			status = http.StatusBadGateway
		}

		if d := pErr.RetryAfter; d > 0 {
			w.Header().Set(
				"Retry-After",
				strconv.Itoa(int(d.Seconds())),
			)
		}

		body := pErr.Body

		if body.Type == "" {
			body.Type = errorTypeForStatus(status)
		}

		writeAPIError(w, status, body)

		return
	}

	writeJSONError(
		w, http.StatusBadGateway, err.Error(),
	)
}
