// Package api implements the OpenAI-compatible HTTP gateway.
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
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

	// Idempotency key -> request id (с TTL, AUD-09).
	idemMu sync.Mutex
	idem   map[string]idemEntry

	// metricsHandler serves /metrics (Prometheus).
	metricsHandler http.Handler
	// extraAuth — дополнительная авторизация (UI-сессия, AUD-37);
	// nil — только API_KEYS.
	extraAuth func(*http.Request) bool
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
	return &Server{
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

	return s.withAuth(withLogging(s.log, withCORS(mux)))
}

// withCORS adds CORS headers for browser clients
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, Idempotency-Key, Last-Event-ID, Prefer")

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

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "invalid_request_error",
			"code":    code,
		},
	})
}
