// SPDX-License-Identifier: Apache-2.0

package providers_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/providers/ollama"
)

// AUD-38 Phase 5: Embedder-интерфейс и ollama-адаптер.

// plainProvider — Provider без Embedder.
type plainProvider struct{}

func (p *plainProvider) Name() string  { return "plain" }
func (p *plainProvider) Model() string { return "plain" }
func (p *plainProvider) Complete(
	_ context.Context, _ *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	close(events)
	return nil
}

// TestEmbedderOf — type assertion для Embedder.
func TestEmbedderOf(t *testing.T) {
	// ollama-клиент поддерживает embeddings.
	oc := ollama.New(config.Config{OllamaURL: "http://127.0.0.1:1"})

	emb, ok := providers.EmbedderOf(oc)
	if !ok {
		t.Fatal("ollama should implement Embedder")
	}

	if emb == nil {
		t.Fatal("nil embedder")
	}

	// Fake-провайдер — нет.
	_, ok = providers.EmbedderOf(&plainProvider{})
	if ok {
		t.Error("fakeProvider should not implement Embedder")
	}
}

// TestOllamaEmbeddingsAdapter — маппинги Ollama → OpenAI:
// float-вектора, usage, dimensions-усечение.
func TestOllamaEmbeddingsAdapter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(
				`{"embeddings":[[0.5,0.25]],"model":"nomic",` +
					`"prompt_eval_count":9}`))
		},
	))
	defer srv.Close()

	oc := ollama.New(config.Config{OllamaURL: srv.URL})

	resp, err := oc.Embeddings(context.Background(),
		&protocol.EmbeddingsRequest{
			Model: "nomic",
			Input: json.RawMessage(`"hello"`),
		})
	if err != nil {
		t.Fatalf("Embeddings: %v", err)
	}

	if resp.Object != "list" || resp.Model != "nomic" {
		t.Errorf("shape: %+v", resp)
	}

	if len(resp.Data) != 1 || resp.Data[0].Object != "embedding" {
		t.Fatalf("data: %+v", resp.Data)
	}

	assertEmbedVector(t, resp, 0.5)
}

// assertEmbedVector — вектор и usage ответа адаптера.
func assertEmbedVector(
	t *testing.T,
	resp *protocol.EmbeddingsResponse,
	wantFirst float64,
) {
	t.Helper()

	var vec []float64
	if err := json.Unmarshal(
		resp.Data[0].Embedding, &vec,
	); err != nil {
		t.Fatalf("embedding: %v", err)
	}

	if len(vec) != 2 || vec[0] != wantFirst {
		t.Errorf("vector: %v", vec)
	}

	if resp.Usage == nil || resp.Usage.PromptTokens != 9 {
		t.Errorf("usage: %+v", resp.Usage)
	}
}

// TestOllamaEmbeddingsBase64AndDimensions — base64-кодирование
// и усечение размерностей.
func TestOllamaEmbeddingsBase64AndDimensions(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(
				`{"embeddings":[[0.1,0.2,0.3]],"model":"m"}`))
		},
	))
	defer srv.Close()

	oc := ollama.New(config.Config{OllamaURL: srv.URL})

	// base64 → строка.
	resp, err := oc.Embeddings(context.Background(),
		&protocol.EmbeddingsRequest{
			Model:          "m",
			Input:          json.RawMessage(`"x"`),
			EncodingFormat: "base64",
		})
	if err != nil {
		t.Fatalf("base64: %v", err)
	}

	var embStr string
	if err := json.Unmarshal(
		resp.Data[0].Embedding, &embStr,
	); err != nil {
		t.Fatalf("embedding should be string: %v", err)
	}

	if embStr == "" {
		t.Error("empty base64")
	}

	// dimensions=2 → усечение.
	dim := 2

	resp2, err := oc.Embeddings(context.Background(),
		&protocol.EmbeddingsRequest{
			Model:      "m",
			Input:      json.RawMessage(`"x"`),
			Dimensions: &dim,
		})
	if err != nil {
		t.Fatalf("dimensions: %v", err)
	}

	var vec []float64
	if err := json.Unmarshal(resp2.Data[0].Embedding, &vec); err != nil {
		t.Fatalf("embedding: %v", err)
	}

	if len(vec) != 2 || vec[0] != 0.1 || vec[1] != 0.2 {
		t.Errorf("truncation failed: %v", vec)
	}
}
