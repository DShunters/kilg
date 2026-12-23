// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
)

// AUD-39: /v1/embeddings через HA-кластер + BC legacy-путь.

// TestEmbeddingsClusterPath — при заданном кластере запрос
// обслуживает кластер (не legacy ollama-провайдер).
func TestEmbeddingsClusterPath(t *testing.T) {
	prov := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(
				`{"embeddings":[[7.0,0.5]],` +
					`"model":"bge-m3:latest","prompt_eval_count":3}`,
			))
		}),
	)
	t.Cleanup(prov.Close)

	cluster, err := embedding.New(
		[]config.EmbeddingProviderSpec{{
			Name: "a", URL: prov.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{"bge-m3:latest"},
		}},
		config.EmbeddingModeReliability,
		time.Minute,
	)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}

	srv := capabilitiesTestServer(t)
	srv.SetEmbeddingCluster(cluster)

	rec := postEmbeddings(
		t, srv,
		`{"model":"bge-m3:latest","input":["doc"]}`,
	)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	// Вектор из кластерного провайдера (7.0) — legacy
	// fake-провайдер отдал бы другой.
	if !strings.Contains(rec.Body.String(), "7") {
		t.Errorf("body = %s", rec.Body.String())
	}
}

// TestEmbeddingsClusterNoProviderForModel — модель вне
// кластера → 404 model_not_found.
func TestEmbeddingsClusterNoProviderForModel(t *testing.T) {
	prov := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"embeddings":[[1.0]],"model":"m"}`))
		}),
	)
	t.Cleanup(prov.Close)

	cluster, err := embedding.New(
		[]config.EmbeddingProviderSpec{{
			Name: "a", URL: prov.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{"only-model"},
		}},
		config.EmbeddingModeReliability,
		time.Minute,
	)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}

	srv := capabilitiesTestServer(t)
	srv.SetEmbeddingCluster(cluster)

	rec := postEmbeddings(
		t, srv,
		`{"model":"bge-m3:latest","input":["doc"]}`,
	)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	if !strings.Contains(rec.Body.String(), "model_not_found") {
		t.Errorf("body = %s", rec.Body.String())
	}
}
