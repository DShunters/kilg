package api

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/providers/ollama"
	"github.com/kafka-llm-gateway/gateway/internal/router"
)

const (
	// providerLiteLLM is the direct-route provider name in tests.
	providerLiteLLM = "litellm"
	// providerOllama is the ollama provider name in tests.
	providerOllama = "ollama"
	// providerHeavy is the default async provider name in tests.
	providerHeavy = "heavy"
	// embeddingsObject is the OpenAI-compatible list object.
	embeddingsObject = "list"
)

// chatBodyLiteLLM is the standard direct-route chat request body
// (streaming: SSE response).
const chatBodyLiteLLM = `{"model":"litellm","stream":true,
	"messages":[{"role":"user","content":"hi"}]}`

// finishStop is the standard stop finish reason in tests.
const finishStop = "stop"

// fakeStreamProvider emits a fixed list of events.
type fakeStreamProvider struct {
	name   string
	model  string
	events []providers.ProviderEvent
	err    error
}

func (p *fakeStreamProvider) Name() string { return p.name }

func (p *fakeStreamProvider) Model() string { return p.model }

func (p *fakeStreamProvider) Complete(
	_ context.Context,
	_ *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	for _, ev := range p.events {
		events <- ev
	}
	close(events)
	return p.err
}

func newTestServerWithProviders(
	t *testing.T,
	provs map[string]providers.Provider,
) *Server {
	t.Helper()
	srv, _, _ := newTestServer(t)
	// Rebuild the server with the given providers map.
	return &Server{
		cfg:       srv.cfg,
		producer:  srv.producer,
		topics:    srv.topics,
		router:    srv.router,
		jobs:      srv.jobs,
		dispatch:  srv.dispatch,
		replay:    srv.replay,
		metrics:   srv.metrics,
		log:       srv.log,
		providers: provs,
		idem:      map[string]idemEntry{},
	}
}

func embeddingsServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}))
}

func serverWithOllama(t *testing.T, url string) *Server {
	t.Helper()
	cfg := config.Default()
	cfg.OllamaURL = url
	cfg.OllamaEmbedModel = "nomic-embed-text:latest"

	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		"ollama": ollama.New(cfg),
	})
	return srv
}

func TestEmbeddingsNoProvider(t *testing.T) {
	srv, _, _ := newTestServer(t)

	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings",
		strings.NewReader(`{"input":"hi"}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502, body = %s",
			rec.Code, rec.Body.String())
	}
}

func TestEmbeddingsStringInput(t *testing.T) {
	upstream := embeddingsServer(t, http.StatusOK,
		`{"model":"nomic-embed-text:latest","embeddings":[[0.1,0.2]]}`)
	defer upstream.Close()

	srv := serverWithOllama(t, upstream.URL)

	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings",
		strings.NewReader(`{"input":"hello world"}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s",
			rec.Code, rec.Body.String())
	}

	var resp struct {
		Object string `json:"object"`
		Data   []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Object != embeddingsObject || len(resp.Data) != 1 {
		t.Errorf("resp = %+v", resp)
	}
}

func TestEmbeddingsArrayInput(t *testing.T) {
	upstream := embeddingsServer(t, http.StatusOK,
		`{"model":"m","embeddings":[[0.1],[0.2],[0.3]]}`)
	defer upstream.Close()

	srv := serverWithOllama(t, upstream.URL)

	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings",
		strings.NewReader(`{"input":["a","b","c"]}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s",
			rec.Code, rec.Body.String())
	}

	var resp struct {
		Data []struct {
			Index int `json:"index"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.Data) != 3 {
		t.Errorf("data = %d, want 3", len(resp.Data))
	}
}

func TestEmbeddingsInvalidInputType(t *testing.T) {
	upstream := embeddingsServer(t, http.StatusOK,
		`{"model":"m","embeddings":[]}`)
	defer upstream.Close()

	srv := serverWithOllama(t, upstream.URL)

	for _, body := range []string{
		`{"input":42}`,
		`{"input":[]}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/embeddings",
			strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: status = %d, want 400",
				body, rec.Code)
		}
	}
}

func TestEmbeddingsUpstreamError(t *testing.T) {
	upstream := embeddingsServer(t, http.StatusInternalServerError,
		`boom`)
	defer upstream.Close()

	srv := serverWithOllama(t, upstream.URL)

	req := httptest.NewRequest(http.MethodPost, "/v1/embeddings",
		strings.NewReader(`{"input":"hi"}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}

func TestChatDefaultModelAsync(t *testing.T) {
	srv, prod, _ := newTestServer(t)
	// newTestServer sets DefaultModel = "heavy".

	body := `{"messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost,
		"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Prefer", "respond-async")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, body = %s",
			rec.Code, rec.Body.String())
	}

	var accepted struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &accepted); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if accepted.ID == "" {
		t.Error("empty job id")
	}

	recs := prod.RecordsFor("llm.requests")
	if len(recs) != 1 {
		t.Fatalf("llm.requests records = %d, want 1", len(recs))
	}

	var kafkaReq struct {
		RequestID string `json:"request_id"`
		Provider  string `json:"provider"`
	}
	if err := json.Unmarshal(recs[0].Value, &kafkaReq); err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}
	if kafkaReq.RequestID != accepted.ID {
		t.Errorf("kafka request id = %q, want %q",
			kafkaReq.RequestID, accepted.ID)
	}
	if kafkaReq.Provider != providerHeavy {
		t.Errorf("provider = %q, want %q",
			kafkaReq.Provider, providerHeavy)
	}
}

func TestChatDirectRouteStreamsSSE(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: "gemma-4",
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE,
					Raw: `{"id":"c1","object":"chat.completion.chunk",
						"choices":[{"index":0,
						"delta":{"role":"assistant","content":"Hi"}}]}`},
				{Type: providers.EventDone},
			},
		},
	})

	req := httptest.NewRequest(http.MethodPost,
		"/v1/chat/completions", strings.NewReader(chatBodyLiteLLM))
	rec := &testFlusher{httptest.NewRecorder()}
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s",
			rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Errorf("content-type = %q", ct)
	}

	out := rec.Body.String()
	if !strings.Contains(out, "Hi") {
		t.Errorf("missing content chunk: %q", out)
	}
	if !strings.Contains(out, "[DONE]") {
		t.Errorf("missing [DONE]: %q", out)
	}

	// Job must end completed.
	// The request id is the SSE event id prefix.
	if !strings.Contains(out, "id: ") {
		t.Errorf("missing event id: %q", out)
	}
}

func TestChatDirectProviderNotConfigured(t *testing.T) {
	srv := newTestServerWithProviders(t, nil)

	req := httptest.NewRequest(http.MethodPost,
		"/v1/chat/completions", strings.NewReader(chatBodyLiteLLM))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, body = %s",
			rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "provider not configured") {
		t.Errorf("body = %s", rec.Body.String())
	}
}

func TestChatDirectProviderError(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: "gemma-4",
			events: []providers.ProviderEvent{
				{Type: providers.EventError,
					Err: errProviderBoom},
			},
		},
	})

	req := httptest.NewRequest(http.MethodPost,
		"/v1/chat/completions", strings.NewReader(chatBodyLiteLLM))
	rec := &testFlusher{httptest.NewRecorder()}
	srv.Handler().ServeHTTP(rec, req)

	out := rec.Body.String()
	if !strings.Contains(out, "provider boom") {
		t.Errorf("missing provider error: %q", out)
	}
	if !strings.Contains(out, "[DONE]") {
		t.Errorf("missing [DONE]: %q", out)
	}
}

// errProviderBoom is a stable error used in direct-route tests.
var errProviderBoom = errors.New("provider boom")

func TestWriteEventCompletedStreamedNoContentDup(t *testing.T) {
	srv, _, _ := newTestServer(t)

	rec := httptest.NewRecorder()
	flusher := &testFlusher{rec}

	ev, err := protocol.NewEvent(
		"REQ1",
		10,
		protocol.TypeCompleted,
		protocol.CompletedPayload{
			FinishReason: finishStop,
			Content:      "full answer",
			Stream:       true,
		},
	)
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}

	if err := srv.writeEvent(rec, flusher, ev); err != nil {
		t.Fatalf("writeEvent: %v", err)
	}

	out := rec.Body.String()

	// Streaming-режим: content уже доставлен raw-чанками,
	// повторная отправка агрегата недопустима.
	if strings.Contains(out, "full answer") {
		t.Errorf("streamed completed re-emitted content: %s", out)
	}
	if !strings.Contains(out, `"finish_reason":"stop"`) {
		t.Errorf("finish chunk missing: %s", out)
	}
}

func TestWriteEventCompletedLegacyEmitsContent(t *testing.T) {
	srv, _, _ := newTestServer(t)

	rec := httptest.NewRecorder()
	flusher := &testFlusher{rec}

	// Non-streaming completed (legacy/старые producer'ы):
	// content + finish.
	ev, err := protocol.NewEvent(
		"REQ1",
		2,
		protocol.TypeCompleted,
		protocol.CompletedPayload{
			FinishReason: finishStop,
			Content:      "full answer",
		},
	)
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}

	if err := srv.writeEvent(rec, flusher, ev); err != nil {
		t.Fatalf("writeEvent: %v", err)
	}

	out := rec.Body.String()
	if !strings.Contains(out, "full answer") {
		t.Errorf("legacy completed must emit content: %s", out)
	}
	if !strings.Contains(out, `"finish_reason":"stop"`) {
		t.Errorf("finish chunk missing: %s", out)
	}
}

func TestJobInfoIncludesFinalResult(t *testing.T) {
	j := &jobs.Job{
		ID:                 "REQ1",
		Status:             protocol.StatusCompleted,
		FinishReason:       finishStop,
		Content:            "answer",
		Reasoning:          "thinking",
		ReasoningAvailable: true,
		Usage:              json.RawMessage(`{"total_tokens":15}`),
	}

	info := jobInfo(j)

	if info.Content != "answer" {
		t.Errorf("content = %q, want answer", info.Content)
	}
	if info.Reasoning != "thinking" {
		t.Errorf("reasoning = %q, want thinking", info.Reasoning)
	}
	if !info.ReasoningOK {
		t.Error("reasoning_available must be true")
	}

	var u protocol.Usage
	if err := json.Unmarshal(info.Usage, &u); err != nil {
		t.Fatalf("usage: %v", err)
	}
	if u.TotalTokens != 15 {
		t.Errorf("total_tokens = %d, want 15", u.TotalTokens)
	}
}

// --- Non-streaming mode (stream:false) -> chat.completion JSON ---

const chatBodyNonStream = `{"model":"litellm","stream":false,
	"messages":[{"role":"user","content":"hi"}]}`

// providerLiteLLMModel is the fake upstream model name in direct tests.
const providerLiteLLMModel = "litellm-model"

const providerCompletionJSON = `{"id":"chatcmpl-abc",
	"object":"chat.completion","created":1793115291,
	"model":"upstream-model",
	"choices":[{"index":0,
	"message":{"role":"assistant","content":"Hello world"},
	"finish_reason":"stop"}],
	"usage":{"prompt_tokens":10,
	"completion_tokens":5,"total_tokens":15}}`

const providerChunkHello = `{"id":"chatcmpl-ch","object":"chat.completion.chunk",
	"created":1793115291,"model":"upstream-model",
	"choices":[{"index":0,"delta":{"content":"Hello "}}]}`

const providerChunkWorld = `{"id":"chatcmpl-ch","object":"chat.completion.chunk",
	"created":1793115291,"model":"upstream-model",
	"choices":[{"index":0,"delta":{"content":"world"}}]}`

const providerChunkFinal = `{"id":"chatcmpl-ch","object":"chat.completion.chunk",
	"created":1793115291,"model":"upstream-model",
	"choices":[{"index":0,"delta":{},
	"finish_reason":"stop"}],
	"usage":{"prompt_tokens":10,
	"completion_tokens":5,"total_tokens":15}}`

// TestChatJSONNonStreamingDirectRoute: provider отвечает одним
// объектом chat.completion (non-streaming) -> 200 JSON по спеке.
func TestChatJSONNonStreamingDirectRoute(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: providerLiteLLMModel,
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE, Raw: providerCompletionJSON},
				{Type: providers.EventDone},
			},
		},
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(chatBodyNonStream),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s",
			rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type = %q, want application/json", ct)
	}

	var resp protocol.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v, body = %s", err, rec.Body.String())
	}
	assertChatCompletionJSON(t, &resp, "Hello world",
		finishStop, 15)
}

// TestChatJSONNonStreamingChunksAccumulate: provider стримит чанки
// несмотря на stream:false -> Gateway агрегирует их в один JSON-ответ.
func TestChatJSONNonStreamingChunksAccumulate(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: providerLiteLLMModel,
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE, Raw: providerChunkHello},
				{Type: providers.EventRawSSE, Raw: providerChunkWorld},
				{Type: providers.EventRawSSE, Raw: providerChunkFinal},
				{Type: providers.EventDone},
			},
		},
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(chatBodyNonStream),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s",
			rec.Code, rec.Body.String())
	}

	var resp protocol.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	assertChatCompletionJSON(t, &resp, "Hello world",
		finishStop, 15)
}

// TestChatJSONNonStreamingDirectError: provider error -> JSON error
// (OpenAI Error schema) с кодом 502, а не SSE.
func TestChatJSONNonStreamingDirectError(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: providerLiteLLMModel,
			err:   errors.New("boom"),
		},
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(chatBodyNonStream),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502, body = %s",
			rec.Code, rec.Body.String())
	}

	var errObj struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errObj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !strings.Contains(errObj.Error.Message, "boom") {
		t.Errorf("message = %q, want contains 'boom'",
			errObj.Error.Message)
	}
}

// TestChatJSONNonStreamingKafkaRoute: heavy-маршрут, stream:false ->
// Gateway ждёт terminal-событие и отвечает одним JSON-объектом.
func TestChatJSONNonStreamingKafkaRoute(t *testing.T) {
	srv, prod, _ := newTestServer(t)

	body := `{"model":"heavy","stream":false,
		"messages":[{"role":"user","content":"hi"}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prod)

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Model:     "heavy-model",
		Payload: mustMarshal(t, protocol.CompletedPayload{
			FinishReason: finishStop,
			Content:      "Hello world",
			Stream:       true,
			Usage: mustMarshal(t, protocol.Usage{
				PromptTokens:     10,
				CompletionTokens: 5,
				TotalTokens:      15,
			}),
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for JSON response")
	}

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s",
			rec.Code, rec.Body.String())
	}

	var resp protocol.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	assertChatCompletionJSON(t, &resp, "Hello world",
		finishStop, 15)

	if resp.ID != requestID {
		t.Errorf("id = %q, want request id %q", resp.ID, requestID)
	}
}

// TestChatJSONNonStreamingKafkaFailed: failed terminal event -> 502
// JSON error.
func TestChatJSONNonStreamingKafkaFailed(t *testing.T) {
	srv, prod, _ := newTestServer(t)

	body := `{"model":"heavy","stream":false,
		"messages":[{"role":"user","content":"hi"}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prod)

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeFailed,
		Sequence:  3,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.FailedPayload{
			Error: "provider exploded",
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for JSON response")
	}

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502, body = %s",
			rec.Code, rec.Body.String())
	}

	var errObj struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errObj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !strings.Contains(errObj.Error.Message, "provider exploded") {
		t.Errorf("message = %q, want contains 'provider exploded'",
			errObj.Error.Message)
	}
}

// assertChatCompletionJSON проверяет обязательные поля chat.completion.
func assertChatCompletionJSON(
	t *testing.T,
	resp *protocol.ChatResponse,
	wantContent string,
	wantFinish string,
	wantTotal int,
) {
	t.Helper()

	if resp.Object != "chat.completion" {
		t.Errorf("object = %q, want chat.completion", resp.Object)
	}
	if resp.ID == "" {
		t.Error("id must not be empty")
	}
	if len(resp.Choices) != 1 {
		t.Fatalf("choices = %d, want 1", len(resp.Choices))
	}

	assertChoiceJSON(t, resp.Choices[0], wantContent, wantFinish)

	if resp.Usage == nil || resp.Usage.TotalTokens != wantTotal {
		t.Errorf("usage = %+v, want total_tokens %d",
			resp.Usage, wantTotal)
	}
}

// assertChoiceJSON проверяет поля выбора (message/finish_reason).
func assertChoiceJSON(
	t *testing.T,
	c protocol.Choice,
	wantContent string,
	wantFinish string,
) {
	t.Helper()

	if c.Message.Role != "assistant" {
		t.Errorf("role = %q, want assistant", c.Message.Role)
	}
	if string(c.Message.Content) != fmt.Sprintf("%q", wantContent) {
		t.Errorf("content = %s, want %q", c.Message.Content,
			wantContent)
	}
	if c.FinishReason == nil || *c.FinishReason != wantFinish {
		t.Errorf("finish_reason = %v, want %s",
			c.FinishReason, wantFinish)
	}
}

// mustMarshal маршалирует значение в json.RawMessage для тестов.
func mustMarshal(t *testing.T, v any) json.RawMessage {
	t.Helper()

	b, err := json.Marshal(v)

	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return b
}

// waitForRequestsRecord ждёт, пока в llm.requests появится запись,
// и возвращает её ключ (request ID).
func waitForRequestsRecord(
	t *testing.T,
	prod *kafka.FakeProducer,
) string {
	t.Helper()

	for i := 0; i < 100; i++ {
		recs := prod.RecordsFor("llm.requests")

		if len(recs) > 0 {
			return string(recs[0].Key)
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("no record in llm.requests")

	return ""
}

// TestChatJSONNonStreamingToolCalls: tool_calls из streaming-дельт
// попадают в non-streaming JSON-ответ (AUD-05/R4).
func TestChatJSONNonStreamingToolCalls(t *testing.T) {
	const tcStart = `{"id":"chatcmpl-tc","object":"chat.completion.chunk",
		"created":1793115291,"model":"upstream-model",
		"choices":[{"index":0,"delta":{"tool_calls":[
		{"index":0,"id":"call_1","type":"function",
		"function":{"name":"get_weather","arguments":""}}]}}]}`
	const tcArgs = `{"id":"chatcmpl-tc","object":"chat.completion.chunk",
		"created":1793115291,"model":"upstream-model",
		"choices":[{"index":0,"delta":{"tool_calls":[
		{"index":0,"function":{"arguments":"{\"city\": \"MSK\"}"}}]}}]}`

	const tcFinal = `{"id":"chatcmpl-tc","object":"chat.completion.chunk",
		"created":1793115291,"model":"upstream-model",
		"choices":[{"index":0,"delta":{},
		"finish_reason":"tool_calls"}]}`

	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: providerLiteLLMModel,
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE, Raw: tcStart},
				{Type: providers.EventRawSSE, Raw: tcArgs},
				{Type: providers.EventRawSSE, Raw: tcFinal},
				{Type: providers.EventDone},
			},
		},
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(chatBodyNonStream),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s",
			rec.Code, rec.Body.String())
	}

	var resp protocol.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if len(resp.Choices) != 1 {
		t.Fatalf("choices = %d, want 1", len(resp.Choices))
	}

	c := resp.Choices[0]

	if c.FinishReason == nil || *c.FinishReason != "tool_calls" {
		t.Errorf("finish_reason = %v, want tool_calls",
			c.FinishReason)
	}
	if len(c.Message.ToolCalls) != 1 {
		t.Fatalf("tool_calls = %+v, want 1", c.Message.ToolCalls)
	}

	tc := c.Message.ToolCalls[0]

	if tc.ID != "call_1" || tc.Function.Name != "get_weather" {
		t.Errorf("tool call = %+v, want call_1/get_weather", tc)
	}
	if tc.Function.Arguments != `{"city": "MSK"}` {
		t.Errorf("arguments = %q, want merged JSON",
			tc.Function.Arguments)
	}
}

// TestChatJSONNonStreamingReasoning: reasoning_content провайдера
// возвращается в JSON-ответе (AUD-15/R9).
func TestChatJSONNonStreamingReasoning(t *testing.T) {
	const chunkReason = `{"id":"chatcmpl-r","object":"chat.completion.chunk",
		"created":1793115291,"model":"upstream-model",
		"choices":[{"index":0,
		"delta":{"reasoning_content":"думаю вслух"}}]}`

	const chunkFinal = `{"id":"chatcmpl-r","object":"chat.completion.chunk",
		"created":1793115291,"model":"upstream-model",
		"choices":[{"index":0,"delta":{"content":"ответ"},
		"finish_reason":"stop"}]}`

	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: providerLiteLLMModel,
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE, Raw: chunkReason},
				{Type: providers.EventRawSSE, Raw: chunkFinal},
				{Type: providers.EventDone},
			},
		},
	})

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(chatBodyNonStream),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s",
			rec.Code, rec.Body.String())
	}

	var resp protocol.ChatResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	c := resp.Choices[0]

	if c.Message.ReasoningContent != "думаю вслух" {
		t.Errorf("reasoning_content = %q, want 'думаю вслух'",
			c.Message.ReasoningContent)
	}
	if string(c.Message.Content) != `"ответ"` {
		t.Errorf("content = %s, want \"ответ\"", c.Message.Content)
	}
}

// TestRequestBodyLimit: тело больше MaxRequestBytes -> 413 (AUD-06).
func TestRequestBodyLimit(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: providerLiteLLMModel,
			events: []providers.ProviderEvent{
				{Type: providers.EventDone},
			},
		},
	})
	srv.cfg.MaxRequestBytes = 32

	big := strings.Repeat("x", 64)
	body := `{"model":"litellm","stream":true,` +
		`"messages":[{"role":"user","content":"` + big + `"}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413, body = %s",
			rec.Code, rec.Body.String())
	}

	// Маленькое тело по-прежнему проходит (валидация до provider'а).
	srv.cfg.MaxRequestBytes = 4096

	small := `{"model":"litellm","stream":false,` +
		`"messages":[{"role":"user","content":"hi"}]}`

	req = httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(small),
	)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code == http.StatusRequestEntityTooLarge {
		t.Fatalf("small body must not be rejected: %s",
			rec.Body.String())
	}
}

// TestBearerSchemeCaseInsensitive: схема Authorization
// регистронезависима (AUD-16); заголовок без схемы — legacy-поведение.
// authSecret is the API key used in bearer-scheme tests (AUD-16).
const authSecret = "secret"

func TestBearerSchemeCaseInsensitive(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.cfg.APIKeys = []string{authSecret}

	cases := []struct {
		header string
		want   int
	}{
		{"Bearer " + authSecret, http.StatusOK},
		{"bearer " + authSecret, http.StatusOK},
		{"BEARER " + authSecret, http.StatusOK},
		{authSecret, http.StatusOK}, // legacy: токен без схемы
		{"Bearer wrong", http.StatusUnauthorized},
		{"", http.StatusUnauthorized},
	}

	for _, c := range cases {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs", nil)
		if c.header != "" {
			req.Header.Set("Authorization", c.header)
		}
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != c.want {
			t.Errorf("header %q: status = %d, want %d",
				c.header, rec.Code, c.want)
		}
	}
}

// idemReqID is the request id used in idempotency tests (AUD-09).
const idemReqID = "REQ1"

// TestIdempotencyTTL: записи идемпотентности истекают по TTL
// (AUD-09), карта не растёт неограниченно.
func TestIdempotencyTTL(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.cfg.IdempotencyTTL = 50 * time.Millisecond

	srv.idempotentSet("KEY1", idemReqID)

	if got := srv.idempotentGet("KEY1"); got != idemReqID {
		t.Fatalf("get = %q, want %s", got, idemReqID)
	}

	time.Sleep(80 * time.Millisecond)

	if got := srv.idempotentGet("KEY1"); got != "" {
		t.Errorf("expired entry: get = %q, want empty", got)
	}

	// Lazy sweep удаляет просроченные записи при следующей установке.
	srv.idempotentSet("KEY2", "REQ2")
	srv.idemMu.Lock()
	n := len(srv.idem)
	srv.idemMu.Unlock()

	if n != 1 {
		t.Errorf("idem size = %d, want 1 (expired swept)", n)
	}
}

// TestIdempotencyTTLDisabled: TTL <= 0 отключает истечение (BC).
func TestIdempotencyTTLDisabled(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.cfg.IdempotencyTTL = 0

	srv.idempotentSet("KEY1", idemReqID)
	time.Sleep(20 * time.Millisecond)

	if got := srv.idempotentGet("KEY1"); got != idemReqID {
		t.Errorf("get = %q, want %s (no TTL)", got, idemReqID)
	}
}

// runCapacityRoute executes a chat request against srv and returns
// the recorded llm.requests envelope (for Kafka routes).
func runCapacityRoute(
	t *testing.T,
	srv *Server,
	body string,
) {
	t.Helper()

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prodOf(srv))

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.CompletedPayload{
			Content: "ok",
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for response")
	}

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

// prodOf returns the fake producer wired into the test server.
func prodOf(srv *Server) *kafka.FakeProducer {
	return srv.producer.(*kafka.FakeProducer)
}

// requestRecord unmarshals the first llm.requests record.
func requestRecord(t *testing.T, srv *Server) protocol.Request {
	t.Helper()

	recs := srv.producer.(*kafka.FakeProducer).RecordsFor("llm.requests")

	if len(recs) == 0 {
		t.Fatal("no llm.requests record")
	}

	var jr protocol.Request

	if err := json.Unmarshal(recs[0].Value, &jr); err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}

	return jr
}

// TestChatRoutingOllamaOverCapacityGoesHeavy: max_tokens выше
// ёмкости ollama (2000) -> heavy (AUD-28).
func TestChatRoutingOllamaOverCapacityGoesHeavy(t *testing.T) {
	srv, _, _ := newTestServer(t)

	body := `{"model":"ollama","stream":false,
		"max_tokens":32000,
		"messages":[{"role":"user","content":"hi"}]}`

	runCapacityRoute(t, srv, body)

	jr := requestRecord(t, srv)

	if jr.Provider != providerHeavy {
		t.Errorf("provider = %q, want heavy (rerouted)", jr.Provider)
	}
	if jr.Model != srv.cfg.HeavyModel {
		t.Errorf("model = %q, want %q", jr.Model, srv.cfg.HeavyModel)
	}
}

// TestChatRoutingOllamaWithinCapacityStaysDirect: max_tokens в
// пределах ёмкости -> direct-путь без Kafka (AUD-28).
func TestChatRoutingOllamaWithinCapacityStaysDirect(t *testing.T) {
	srv, prod, _ := newTestServer(t)
	srv.providers = map[string]providers.Provider{
		providerOllama: &fakeStreamProvider{
			name:  providerOllama,
			model: "llama-test",
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE,
					Raw: providerCompletionJSON},
				{Type: providers.EventDone},
			},
		},
	}

	body := `{"model":"ollama","stream":false,
		"max_tokens":2000,
		"messages":[{"role":"user","content":"hi"}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if recs := prod.RecordsFor("llm.requests"); len(recs) != 0 {
		t.Errorf("direct route must not enqueue, got %d records",
			len(recs))
	}
}

// TestChatRoutingLiteLLMOverCapacityGoesHeavy: max_tokens выше
// ёмкости litellm (20000) -> heavy (AUD-28).
func TestChatRoutingLiteLLMOverCapacityGoesHeavy(t *testing.T) {
	srv, _, _ := newTestServer(t)

	body := `{"model":"litellm","stream":false,
		"max_tokens":20001,
		"messages":[{"role":"user","content":"hi"}]}`

	runCapacityRoute(t, srv, body)

	jr := requestRecord(t, srv)

	if jr.Provider != providerHeavy {
		t.Errorf("provider = %q, want heavy (rerouted)", jr.Provider)
	}
}

// TestChatRoutingVisionSmallStaysDirect: маленькая картинка +
// model:litellm -> direct-путь, Extra с картинкой доходит до
// провайдера (AUD-29).
func TestChatRoutingVisionSmallStaysDirect(t *testing.T) {
	srv, prod, _ := newTestServer(t)

	var last *providers.ChatRequest

	prov := &fakeStreamProvider{
		name:  providerLiteLLM,
		model: "gemma-vision",
		events: []providers.ProviderEvent{
			{Type: providers.EventRawSSE,
				Raw: providerCompletionJSON},
			{Type: providers.EventDone},
		},
	}
	srv.providers = map[string]providers.Provider{
		providerLiteLLM: visionCapturingProvider{prov, &last},
	}

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":[
		{"type":"text","text":"что на фото?"},
		{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,QUJDRA=="}}]}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if recs := prod.RecordsFor("llm.requests"); len(recs) != 0 {
		t.Errorf("small image must stay direct, got %d records",
			len(recs))
	}
	if last == nil {
		t.Fatal("provider was not called")
	}
	if !strings.Contains(string(last.Extra), "image_url") {
		t.Errorf("provider Extra lost image_url: %s", last.Extra)
	}
}

// TestChatRoutingVisionLargeGoesHeavy: большая картинка +
// model:litellm -> heavy через Kafka (AUD-29).
func TestChatRoutingVisionLargeGoesHeavy(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.cfg.VisionDirectMaxBytes = 100
	// Router держит копию конфига — пересоздаём его с новым лимитом.
	srv.router = router.New(srv.cfg)

	// base64-данные длиннее лимита (100 байт).
	const bigURL = "data:image/jpeg;base64," +
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" +
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" +
		"AAAAAAAAAAAAAAAAAAAA"

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":[
		{"type":"text","text":"что на фото?"},
		{"type":"image_url","image_url":{"url":"` + bigURL + `"}}]}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prodOf(srv))

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.CompletedPayload{
			Content: "на фото — кот",
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for response")
	}

	jr := requestRecord(t, srv)

	if jr.Provider != providerHeavy {
		t.Errorf("provider = %q, want heavy (rerouted by image size)",
			jr.Provider)
	}
	if jr.Model != srv.cfg.HeavyModel {
		t.Errorf("model = %q, want %q", jr.Model, srv.cfg.HeavyModel)
	}
	// Оригинальное тело (с картинкой) сохранено в payload.
	if !strings.Contains(string(jr.Payload), "image_url") {
		t.Error("payload lost image_url passthrough")
	}

	var resp protocol.ChatResponse

	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.Choices) != 1 ||
		string(resp.Choices[0].Message.Content) != `"на фото — кот"` {
		t.Errorf("response = %s, want standard chat.completion",
			rec.Body.String())
	}
}

// TestChatRoutingTextOnlyUnaffected: текстовый запрос без картинок
// маршрутизируется как прежде (BC, AUD-29).
func TestChatRoutingTextOnlyUnaffected(t *testing.T) {
	srv, prod, _ := newTestServer(t)
	srv.cfg.VisionDirectMaxBytes = 10
	srv.providers = map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: "gemma-test",
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE,
					Raw: providerCompletionJSON},
				{Type: providers.EventDone},
			},
		},
	}

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":"привет"}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if recs := prod.RecordsFor("llm.requests"); len(recs) != 0 {
		t.Errorf("text-only must stay direct, got %d records",
			len(recs))
	}
}

// visionCapturingProvider remembers the last ChatRequest.
type visionCapturingProvider struct {
	inner *fakeStreamProvider
	last  **providers.ChatRequest
}

func (p visionCapturingProvider) Name() string { return p.inner.Name() }

func (p visionCapturingProvider) Model() string { return p.inner.Model() }

func (p visionCapturingProvider) Complete(
	ctx context.Context,
	req *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	*p.last = req

	return p.inner.Complete(ctx, req, events)
}

// TestChatJSONNonStreamingMultimodalHeavy — регрессия бага
// "heavy ignores stream:false" (наблюдение владельца 2026-12-20):
// multimodal-запрос (картинка) + stream:false + heavy-маршрут
// должен вернуть ОДИН JSON chat.completion, а не SSE-поток.
func TestChatJSONNonStreamingMultimodalHeavy(t *testing.T) {
	srv, _, _ := newTestServer(t)

	const imageURL = "data:image/png;base64," +
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

	body := `{"model":"heavy","stream":false,"max_tokens":30000,
		"messages":[{"role":"user","content":[
		{"type":"text","text":"Что на фото?"},
		{"type":"image_url","image_url":{"url":"` + imageURL + `"}}]}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prodOf(srv))

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.CompletedPayload{
			Content: "На фото — шум",
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for response")
	}

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// Ответ — один JSON-объект, а не SSE-поток.
	bodyStr := rec.Body.String()

	if strings.HasPrefix(bodyStr, "event:") ||
		strings.HasPrefix(bodyStr, "data:") {
		t.Errorf("response must be JSON, got SSE stream: %.120s",
			bodyStr)
	}

	var resp protocol.ChatResponse

	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if resp.Object != "chat.completion" {
		t.Errorf("object = %q, want chat.completion", resp.Object)
	}
	if len(resp.Choices) != 1 {
		t.Fatalf("choices = %d, want 1", len(resp.Choices))
	}
	if got := string(resp.Choices[0].Message.Content); got !=
		`"На фото — шум"` {
		t.Errorf("content = %s, want %q",
			got, "На фото — шум")
	}
}

// videoMP4Base64 собирает минимальный MP4 (ftyp + moov(mvhd)) с
// заданной длительностью в секундах и кодирует в base64 (AUD-31).
func videoMP4Base64(t *testing.T, seconds uint32) string {
	t.Helper()

	atom := func(typ string, payload []byte) []byte {
		// [size:4][type:4][payload]
		out := make([]byte, 0, 8+len(payload))
		hdr := make([]byte, 4)
		binary.BigEndian.PutUint32(
			hdr, uint32(8+len(payload)),
		)
		out = append(out, hdr...)
		out = append(out, typ...)
		out = append(out, payload...)
		return out
	}

	// mvhd версии 0: timescale=1000, duration=seconds*1000.
	mvhdPayload := make([]byte, 0, 68)
	mvhdPayload = append(mvhdPayload, 0, 0, 0, 0) // version+flags
	mvhdPayload = append(mvhdPayload, make([]byte, 8)...)
	ts := make([]byte, 4)
	binary.BigEndian.PutUint32(ts, 1000)
	mvhdPayload = append(mvhdPayload, ts...)
	dur := make([]byte, 4)
	binary.BigEndian.PutUint32(dur, seconds*1000)
	mvhdPayload = append(mvhdPayload, dur...)
	mvhdPayload = append(mvhdPayload, make([]byte, 48)...)

	ftyp := atom("ftyp", []byte("isom"))
	mvhd := atom("mvhd", mvhdPayload)
	moov := atom("moov", mvhd)

	return base64.StdEncoding.EncodeToString(
		append(ftyp, moov...),
	)
}

// TestChatRoutingVideoLongGoesHeavy: видео длиннее лимита +
// model:litellm -> heavy через Kafka (AUD-31).
func TestChatRoutingVideoLongGoesHeavy(t *testing.T) {
	srv, _, _ := newTestServer(t)

	vid := videoMP4Base64(t, 45)

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":[
		{"type":"text","text":"что на видео?"},
		{"type":"video_url","video_url":{"url":"data:video/mp4;base64,` + vid + `"}}]}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prodOf(srv))

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.CompletedPayload{
			Content: "тестовый паттерн",
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for response")
	}

	jr := requestRecord(t, srv)

	if jr.Provider != providerHeavy {
		t.Errorf("provider = %q, want heavy (rerouted by video)",
			jr.Provider)
	}
	if !strings.Contains(string(jr.Payload), "video_url") {
		t.Error("payload lost video_url passthrough")
	}
}

// TestChatRoutingVideoShortStaysDirect: видео короче лимита +
// model:litellm -> direct без Kafka (AUD-31).
func TestChatRoutingVideoShortStaysDirect(t *testing.T) {
	srv, prod, _ := newTestServer(t)

	var last *providers.ChatRequest

	srv.providers = map[string]providers.Provider{
		providerLiteLLM: visionCapturingProvider{
			inner: &fakeStreamProvider{
				name:  providerLiteLLM,
				model: "video-model",
				events: []providers.ProviderEvent{
					{Type: providers.EventRawSSE,
						Raw: providerCompletionJSON},
					{Type: providers.EventDone},
				},
			},
			last: &last,
		},
	}

	vid := videoMP4Base64(t, 10)

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":[
		{"type":"video_url","video_url":{"url":"data:video/mp4;base64,` + vid + `"}}]}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if recs := prod.RecordsFor("llm.requests"); len(recs) != 0 {
		t.Errorf("short video must stay direct, got %d records",
			len(recs))
	}
	if last == nil || !strings.Contains(string(last.Extra), "video_url") {
		t.Error("provider Extra lost video_url")
	}
}

// TestChatRoutingVideoUnknownDurationGoesHeavy: видео без
// распознанной длительности -> heavy (AUD-31).
func TestChatRoutingVideoUnknownDurationGoesHeavy(t *testing.T) {
	srv, _, _ := newTestServer(t)

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":[
		{"type":"video_url","video_url":{"url":"https://example.com/v.mp4"}}]}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prodOf(srv))

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.CompletedPayload{
			Content: "ok",
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for response")
	}

	jr := requestRecord(t, srv)

	if jr.Provider != providerHeavy {
		t.Errorf("provider = %q, want heavy (unknown duration)",
			jr.Provider)
	}
}

// TestChatRoutingVideoTextOnlyUnaffected: запрос без видео
// маршрутизируется как прежде (BC, AUD-31).
func TestChatRoutingVideoTextOnlyUnaffected(t *testing.T) {
	srv, prod, _ := newTestServer(t)
	srv.providers = map[string]providers.Provider{
		providerLiteLLM: &fakeStreamProvider{
			name:  providerLiteLLM,
			model: "gemma-test",
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE,
					Raw: providerCompletionJSON},
				{Type: providers.EventDone},
			},
		},
	}

	body := `{"model":"litellm","stream":false,
		"messages":[{"role":"user","content":"привет"}]}`

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if recs := prod.RecordsFor("llm.requests"); len(recs) != 0 {
		t.Errorf("text-only must stay direct, got %d records",
			len(recs))
	}
}
