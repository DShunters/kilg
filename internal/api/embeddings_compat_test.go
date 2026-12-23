// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// AUD-38 Phase 5: generic embeddings + capabilities в /v1/models.

// capsTestProvider — провайдер с объявленными возможностями.
type capsTestProvider struct {
	fakeStreamProvider
	caps providers.Capabilities
}

func (p *capsTestProvider) Capabilities() providers.Capabilities {
	return p.caps
}

// TestModelsCapabilitiesField — additive-поле capabilities в
// /v1/models (AUD-38 Phase 5).
func TestModelsCapabilitiesField(t *testing.T) {
	srv := capabilitiesTestServer(t)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(
		rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil),
	)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d", rec.Code)
	}

	var list protocol.ModelsList
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode: %v", err)
	}

	capsByID := map[string]*protocol.ModelCapabilities{}
	for i := range list.Data {
		capsByID[list.Data[i].ID] = list.Data[i].Capabilities
	}

	assertModelCaps(t, capsByID)
}

// assertModelCaps — проверки capabilities heavy/ollama.
func assertModelCaps(
	t *testing.T,
	capsByID map[string]*protocol.ModelCapabilities,
) {
	t.Helper()

	heavy := capsByID[providerHeavy]
	if heavy == nil {
		t.Fatal("heavy capabilities missing")
	}

	if !heavy.ToolCalling || !heavy.DeveloperRole || !heavy.Vision {
		t.Errorf("heavy caps wrong: %+v", heavy)
	}

	ollamaCaps := capsByID[providerOllama]
	if ollamaCaps == nil {
		t.Fatal("ollama capabilities missing")
	}

	if ollamaCaps.ToolCalling {
		t.Error("ollama tool_calling should be false")
	}

	if !ollamaCaps.Embeddings {
		t.Error("ollama embeddings should be true")
	}
}

// TestModelsGetModelCapabilities — то же поле в
// /v1/models/{id}.
func TestModelsGetModelCapabilities(t *testing.T) {
	srv := capabilitiesTestServer(t)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(
		rec,
		httptest.NewRequest(
			http.MethodGet, "/v1/models/heavy", nil,
		),
	)

	if rec.Code != http.StatusOK {
		t.Fatalf("get model code = %d", rec.Code)
	}

	var one protocol.ModelInfo
	if err := json.Unmarshal(rec.Body.Bytes(), &one); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if one.Capabilities == nil || !one.Capabilities.ChatCompletions {
		t.Errorf("get model caps: %+v", one.Capabilities)
	}
}

// capabilitiesTestServer — сервер с heavy/ollama-провайдерами,
// объявляющими возможности.
func capabilitiesTestServer(t *testing.T) *Server {
	t.Helper()

	return newTestServerWithProviders(t, map[string]providers.Provider{
		providerHeavy: &capsTestProvider{
			fakeStreamProvider: fakeStreamProvider{name: providerHeavy},
			caps: providers.Capabilities{
				ChatCompletions: true, Streaming: true,
				ToolCalling: true, DeveloperRole: true,
				Vision: true, Video: true,
			},
		},
		providerLitellm: &capsTestProvider{
			fakeStreamProvider: fakeStreamProvider{name: providerLitellm},
			caps: providers.Capabilities{
				ChatCompletions: true, Streaming: true,
				ToolCalling: true, DeveloperRole: true,
				Vision: true, Video: true,
			},
		},
		providerOllama: &capsTestProvider{
			fakeStreamProvider: fakeStreamProvider{name: providerOllama},
			caps: providers.Capabilities{
				ChatCompletions: true, Streaming: true,
				ToolCalling: false, Embeddings: true,
				Vision: true, // AUD-30: best-effort
			},
		},
	})
}

// TestEmbeddingsFloatContract — строчной input → OpenAI-форма
// с float-вектором и usage.
func TestEmbeddingsFloatContract(t *testing.T) {
	srv := serverWithOllama(t, embeddingsServer(t, http.StatusOK,
		`{"embeddings":[[0.1,0.2]],"model":"nomic-embed",`+
			`"prompt_eval_count":3}`).URL)

	rec := postEmbeddings(t, srv,
		`{"model":"nomic-embed","input":"hi"}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	var resp protocol.EmbeddingsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if resp.Object != embeddingsObject || resp.Model != "nomic-embed" {
		t.Errorf("response shape: %+v", resp)
	}

	if len(resp.Data) != 1 ||
		resp.Data[0].Object != "embedding" {
		t.Fatalf("data shape: %+v", resp.Data)
	}

	assertFloatEmbedding(t, resp)
}

// assertFloatEmbedding — вектор и usage float-контракта.
func assertFloatEmbedding(
	t *testing.T,
	resp protocol.EmbeddingsResponse,
) {
	t.Helper()

	var vec []float64
	if err := json.Unmarshal(
		resp.Data[0].Embedding, &vec,
	); err != nil {
		t.Fatalf("embedding: %v", err)
	}

	if len(vec) != 2 || vec[0] != 0.1 {
		t.Errorf("vector wrong: %v", vec)
	}

	if resp.Usage == nil || resp.Usage.PromptTokens != 3 {
		t.Errorf("usage: %+v", resp.Usage)
	}
}

// TestEmbeddingsBase64Contract — массивной input +
// encoding_format=base64 → embedding-строка.
func TestEmbeddingsBase64Contract(t *testing.T) {
	srv := serverWithOllama(t, embeddingsServer(t, http.StatusOK,
		`{"embeddings":[[0.1,0.2]],"model":"m"}`).URL)

	rec := postEmbeddings(t, srv,
		`{"model":"m","input":["a","b"],`+
			`"encoding_format":"base64"}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("base64 code = %d", rec.Code)
	}

	var resp protocol.EmbeddingsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}

	var embStr string
	if err := json.Unmarshal(
		resp.Data[0].Embedding, &embStr,
	); err != nil {
		t.Errorf("embedding should be string: %v", err)
	}
}

// TestEmbeddingsDimensionsAndErrors — усечение dimensions и
// валидация запроса.
func TestEmbeddingsDimensionsAndErrors(t *testing.T) {
	ollamaSrv := embeddingsServer(t, http.StatusOK,
		`{"embeddings":[[0.1,0.2,0.3]],"model":"m"}`)
	defer ollamaSrv.Close()

	srv := serverWithOllama(t, ollamaSrv.URL)

	// dimensions=2 → усечение до 2 значений.
	rec := postEmbeddings(t, srv,
		`{"model":"m","input":"a","dimensions":2}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("dimensions code = %d", rec.Code)
	}

	var resp protocol.EmbeddingsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}

	var vec []float64
	if err := json.Unmarshal(resp.Data[0].Embedding, &vec); err != nil {
		t.Fatalf("embedding: %v", err)
	}

	if len(vec) != 2 {
		t.Errorf("dimensions truncation failed: %v", vec)
	}

	// Невалидный encoding_format → 400 с param.
	rec2 := postEmbeddings(t, srv,
		`{"model":"m","input":"a","encoding_format":"hex"}`)

	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("bad format code = %d", rec2.Code)
	}

	if !strings.Contains(rec2.Body.String(), "encoding_format") {
		t.Errorf("param missing: %s", rec2.Body.String())
	}

	// Невалидный input (число) → 400 с param input.
	rec3 := postEmbeddings(t, srv, `{"model":"m","input":42}`)

	if rec3.Code != http.StatusBadRequest {
		t.Fatalf("bad input code = %d", rec3.Code)
	}

	if !strings.Contains(rec3.Body.String(), `"input"`) {
		t.Errorf("param missing: %s", rec3.Body.String())
	}
}

// postEmbeddings отправляет POST /v1/embeddings.
func postEmbeddings(
	t *testing.T,
	srv *Server,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(
		http.MethodPost, "/v1/embeddings", strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	return rec
}
