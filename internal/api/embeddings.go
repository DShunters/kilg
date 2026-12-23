package api

import (
	"net/http"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// handleEmbeddings implements POST /v1/embeddings.
//
// @Summary Create embeddings
// @Description Creates embeddings for the given input using the
// OpenAI-compatible contract. The provider is resolved through
// the providers.Embedder interface (no provider-specific types
// in the public contract, AUD-38 Phase 5).
// @Tags embeddings, standard
// @Accept json
// @Produce json
// @Param request body protocol.EmbeddingsRequest true "Embeddings request"
// @Success 200 {object} protocol.EmbeddingsResponse
// @Failure 400 {object} protocol.APIErrorResponse
// @Failure 502 {object} protocol.APIErrorResponse
// @Security BearerAuth
// @Router /v1/embeddings [post].
func (s *Server) handleEmbeddings(
	w http.ResponseWriter,
	r *http.Request,
) {
	var req protocol.EmbeddingsRequest

	if !s.decodeRequestBody(w, r, &req) {
		return
	}

	// Расширение KILG (BC): если model не указан, используется
	// настроенная модель эмбеддингов по умолчанию.
	if req.Model == "" {
		req.Model = s.cfg.OllamaEmbedModel
	}

	if body := protocol.ValidateEmbeddingsRequest(&req); body != nil {
		writeAPIError(w, http.StatusBadRequest, *body)
		return
	}

	// AUD-39: HA-кластер embeddings (reliability/parallel/
	// quality) при заданном EMBEDDING_PROVIDERS; иначе —
	// legacy-путь на ollama-провайдере без изменений.
	if s.embedClusterBranch(w, r, &req) {
		return
	}

	prov, ok := s.providers[providerOllama]
	if !ok {
		writeJSONError(
			w,
			http.StatusBadGateway,
			"ollama provider not configured",
		)

		return
	}

	emb, ok := providers.EmbedderOf(prov)
	if !ok {
		writeJSONError(
			w,
			http.StatusBadGateway,
			"ollama provider does not support embeddings",
		)

		return
	}

	resp, err := emb.Embeddings(r.Context(), &req)
	if err != nil {
		// AUD-38: структурированный маппинг ошибки провайдера.
		writeProviderError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, resp)
}
