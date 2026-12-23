package api

import (
	"net/http"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// providerCapabilities возвращает additive-блок capabilities
// для /v1/models (AUD-38 Phase 5). nil — провайдер неизвестен
// (нет выдуманных данных).
func (s *Server) providerCapabilities(
	name string,
) *protocol.ModelCapabilities {
	if name == "" {
		return nil
	}

	prov, ok := s.providers[name]
	if !ok {
		return nil
	}

	caps := providers.CapabilitiesOf(prov)

	return &protocol.ModelCapabilities{
		ChatCompletions:   caps.ChatCompletions,
		Streaming:         caps.Streaming,
		ToolCalling:       caps.ToolCalling,
		ParallelToolCalls: caps.ParallelToolCalls,
		Reasoning:         caps.Reasoning,
		DeveloperRole:     caps.DeveloperRole,
		Vision:            caps.Vision,
		Video:             caps.Video,
		Audio:             caps.Audio,
		JSONMode:          caps.JSONMode,
		JSONSchema:        caps.JSONSchema,
		Embeddings:        caps.Embeddings,
		UsageInStreaming:  caps.UsageInStreaming,
	}
}

// Константы полей/провайдеров (goconst, AUD-37).
const (
	providerHeavy   = "heavy"
	providerLitellm = "litellm"
	providerOllama  = "ollama"
	fieldStatus     = "status"
)

// handleModels implements GET /v1/models.
//
// @Summary List models
// @Description Lists all available models across providers
// @Tags models, standard
// @Produce json
// @Success 200 {object} protocol.ModelsList
// @Security BearerAuth
// @Router /v1/models [get].
func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	now := time.Now().Unix()
	data := make([]protocol.ModelInfo, 0)

	seen := map[string]bool{}
	for _, id := range s.router.Models() {
		if id == "" || seen[id] {
			continue
		}

		seen[id] = true
		provider, ctxLen := s.modelProviderInfo(id)
		data = append(data, protocol.ModelInfo{
			ID:            id,
			Object:        fieldModel,
			Created:       now,
			OwnedBy:       "gateway",
			Provider:      provider,
			ContextLength: ctxLen,
			Capabilities:  s.providerCapabilities(provider),
		})
	}

	writeJSON(w, http.StatusOK, protocol.ModelsList{Object: "list", Data: data})
}

// modelProviderInfo maps a model id to its provider and context
// window size (AUD-37 UI). Unknown models get empty provider and
// 0 context length (UI shows "—" — no fabricated data).
func (s *Server) modelProviderInfo(id string) (string, int64) {
	switch id {
	case providerHeavy, s.cfg.HeavyModel:
		return providerHeavy, int64(s.cfg.HeavyContextSize)
	case providerLitellm, s.cfg.LiteLLMModel:
		return providerLitellm, int64(s.cfg.LiteLLMContextSize)
	case providerOllama, s.cfg.OllamaModel:
		return providerOllama, int64(s.cfg.OllamaContextSize)
	default:
		return "", 0
	}
}

// handleGetModel implements GET /v1/models/{id}.
//
// @Summary Get model by ID
// @Description Retrieves information about a specific model
// @Tags models, standard
// @Produce json
// @Param id path string true "Model ID"
// @Success 200 {object} protocol.ModelInfo
// @Failure 404 {object} map[string]any
// @Security BearerAuth
// @Router /v1/models/{id} [get].
func (s *Server) handleGetModel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	for _, mid := range s.router.Models() {
		if mid == id {
			provider, ctxLen := s.modelProviderInfo(id)
			writeJSON(w, http.StatusOK, protocol.ModelInfo{
				ID:            id,
				Object:        fieldModel,
				Created:       time.Now().Unix(),
				OwnedBy:       "gateway",
				Provider:      provider,
				ContextLength: ctxLen,
				Capabilities:  s.providerCapabilities(provider),
			})

			return
		}
	}

	writeJSONError(w, http.StatusNotFound, "model not found")
}

// handleHealth implements GET /health and /v1/health.
//
// @Summary Health check
// @Description Returns service health status
// @Tags system, killg
// @Produce json
// @Success 200 {object} map[string]string
// @Router /health [get].
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{fieldStatus: "ok"})
}

// handleReady implements GET /ready.
//
// @Summary Readiness check
// @Description Returns service readiness status
// @Tags system, killg
// @Produce json
// @Success 200 {object} map[string]string
// @Router /ready [get].
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{fieldStatus: "ready"})
}

// handleMetrics implements GET /metrics (Prometheus).
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if s.metricsHandler != nil {
		s.metricsHandler.ServeHTTP(w, r)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "metrics not wired"})
}
