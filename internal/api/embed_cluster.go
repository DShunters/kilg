// SPDX-License-Identifier: Apache-2.0

package api

import (
	"errors"
	"net/http"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
)

// SetEmbeddingCluster — горячая подмена HA-кластера
// embeddings (AUD-39). nil — кластер выключен и
// /v1/embeddings обслуживается legacy-путём (ollama
// EmbedderOf). Вызывается из main при старте и из
// hot-apply настроек.
func (s *Server) SetEmbeddingCluster(c *embedding.Cluster) {
	s.embedMu.Lock()
	s.embedCluster = c
	s.embedMu.Unlock()
}

// embeddingCluster — текущий кластер или nil.
func (s *Server) embeddingCluster() *embedding.Cluster {
	s.embedMu.RLock()
	defer s.embedMu.RUnlock()

	return s.embedCluster
}

// embedClusterBranch обслуживает запрос через HA-кластер
// embeddings; true — запрос обработан (legacy-путь не нужен).
func (s *Server) embedClusterBranch(
	w http.ResponseWriter,
	r *http.Request,
	req *protocol.EmbeddingsRequest,
) bool {
	cluster := s.embeddingCluster()
	if cluster == nil {
		return false
	}

	resp, err := cluster.Embed(r.Context(), req)
	if err == nil {
		writeJSON(w, http.StatusOK, resp)
		return true
	}

	if errors.Is(err, embedding.ErrNoProviderForModel) {
		writeAPIError(
			w,
			http.StatusNotFound,
			*protocol.NewErrorBody(
				err.Error(),
				protocol.ErrTypeNotFound,
			).WithParam("model").
				WithCode(protocol.CodeModelNotFound),
		)

		return true
	}

	writeProviderError(w, err)

	return true
}
