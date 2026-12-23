// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// AUD-38 Phase 4: публичный контракт ошибок и валидации
// chat completions.

// decodeAPIError читает тело ответа ошибки OpenAI-формата.
func decodeAPIError(t *testing.T, rec *httptest.ResponseRecorder) protocol.ErrorBody {
	t.Helper()

	var wrapper struct {
		Error protocol.ErrorBody `json:"error"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &wrapper); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}

	return wrapper.Error
}

// TestErrorFormatStatusMapping — writeJSONError маппит статус
// в OpenAI type/code (ранее все ошибки имели
// invalid_request_error + числовой code).
func TestErrorFormatStatusMapping(t *testing.T) {
	cases := []struct {
		status   int
		wantType protocol.APIErrorType
		wantCode string
	}{
		{http.StatusBadRequest, protocol.ErrTypeInvalidRequest, "bad_request"},
		{http.StatusUnauthorized, protocol.ErrTypeAuthentication, "authentication_error"},
		{http.StatusForbidden, protocol.ErrTypePermission, "permission_error"},
		{http.StatusNotFound, protocol.ErrTypeNotFound, "not_found"},
		{http.StatusTooManyRequests, protocol.ErrTypeRateLimit, "rate_limit_exceeded"},
		{http.StatusInternalServerError, protocol.ErrTypeServerError, "error"},
		{http.StatusBadGateway, protocol.ErrTypeUpstream, "bad_gateway"},
		{http.StatusServiceUnavailable, protocol.ErrTypeUpstream, "service_unavailable"},
	}

	for _, tc := range cases {
		rec := httptest.NewRecorder()
		writeJSONError(rec, tc.status, "boom")

		if rec.Code != tc.status {
			t.Errorf("status %d: code = %d", tc.status, rec.Code)
		}

		body := decodeAPIError(t, rec)

		if body.Type != tc.wantType {
			t.Errorf("status %d: type = %q, want %q",
				tc.status, body.Type, tc.wantType)
		}

		if body.Code == nil || *body.Code != tc.wantCode {
			t.Errorf("status %d: code = %v, want %q",
				tc.status, body.Code, tc.wantCode)
		}

		if body.Message != "boom" {
			t.Errorf("status %d: message = %q", tc.status, body.Message)
		}
		// param отсутствует, если не задан.
		if body.Param != nil {
			t.Errorf("status %d: param = %v", tc.status, body.Param)
		}
	}
}

// TestWriteProviderErrorMapping — passthrough статуса/тела
// ProviderError в публичный ответ.
func TestWriteProviderErrorMapping(t *testing.T) {
	// 404 model_not_found — passthrough статуса и тела.
	rec := httptest.NewRecorder()
	pErr := &providers.ProviderError{
		StatusCode: http.StatusNotFound,
		Body: *protocol.NewErrorBody(
			"The model `x` does not exist.",
			protocol.ErrTypeNotFound,
		).WithCode("model_not_found").WithParam("model"),
	}
	writeProviderError(rec, pErr)

	if rec.Code != http.StatusNotFound {
		t.Errorf("code = %d", rec.Code)
	}

	body := decodeAPIError(t, rec)

	if body.Code == nil || *body.Code != "model_not_found" {
		t.Errorf("code = %v", body.Code)
	}

	if body.Param == nil || *body.Param != "model" {
		t.Errorf("param = %v", body.Param)
	}
}

// TestWriteProviderErrorRetryable — 5xx upstream → 502,
// 429 + Retry-After, generic-ошибки.
func TestWriteProviderErrorRetryable(t *testing.T) {
	// 500 upstream → 502 gateway.
	rec := httptest.NewRecorder()
	writeProviderError(rec, &providers.ProviderError{
		StatusCode: http.StatusInternalServerError,
		Body: *protocol.NewErrorBody(
			"upstream boom", protocol.ErrTypeUpstream,
		),
	})

	if rec.Code != http.StatusBadGateway {
		t.Errorf("500 upstream: code = %d", rec.Code)
	}

	// 429 + Retry-After → заголовок проброшен.
	rec2 := httptest.NewRecorder()
	writeProviderError(rec2, &providers.ProviderError{
		StatusCode: http.StatusTooManyRequests,
		Body: *protocol.NewErrorBody(
			"slow down", protocol.ErrTypeRateLimit,
		),
		RetryAfter: 30 * time.Second,
	})

	if rec2.Code != http.StatusTooManyRequests {
		t.Errorf("429: code = %d", rec2.Code)
	}

	if got := rec2.Header().Get("Retry-After"); got != "30" {
		t.Errorf("Retry-After = %q", got)
	}

	// Не-ProviderError → generic 502.
	rec3 := httptest.NewRecorder()
	writeProviderError(rec3, context.DeadlineExceeded)

	if rec3.Code != http.StatusBadGateway {
		t.Errorf("generic: code = %d", rec3.Code)
	}

	if got := decodeAPIError(t, rec3); got.Type != protocol.ErrTypeUpstream {
		t.Errorf("generic type = %q", got.Type)
	}
}

// TestHandleChatValidationErrors — валидация запроса через
// HTTP: роли, tool_call_id, tools, tool_choice, диапазоны.
func TestHandleChatValidationErrors(t *testing.T) {
	srv, _, _ := newTestServer(t)

	cases := []struct {
		name      string
		body      string
		wantParam string
	}{
		{
			name:      "empty messages",
			body:      `{"model":"litellm","messages":[]}`,
			wantParam: "messages",
		},
		{
			name: "invalid role",
			body: `{"model":"litellm","messages":[
				{"role":"oracle","content":"hi"}]}`,
			wantParam: "messages[0].role",
		},
		{
			name: "tool message without tool_call_id",
			body: `{"model":"litellm","messages":[
				{"role":"tool","content":"result"}]}`,
			wantParam: "messages[0].tool_call_id",
		},
		{
			name: "invalid tool_choice",
			body: `{"model":"litellm",
				"messages":[{"role":"user","content":"hi"}],
				"tool_choice":"maybe"}`,
			wantParam: "tool_choice",
		},
		{
			name: "tool without type",
			body: `{"model":"litellm",
				"messages":[{"role":"user","content":"hi"}],
				"tools":[{"function":{"name":"f"}}]}`,
			wantParam: "tools[0].type",
		},
		{
			name: "negative temperature",
			body: `{"model":"litellm",
				"messages":[{"role":"user","content":"hi"}],
				"temperature":-1}`,
			wantParam: "temperature",
		},
		{
			name: "invalid reasoning_effort",
			body: `{"model":"litellm",
				"messages":[{"role":"user","content":"hi"}],
				"reasoning_effort":"extreme"}`,
			wantParam: "reasoning_effort",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(
				http.MethodPost,
				"/v1/chat/completions",
				strings.NewReader(tc.body),
			)
			rec := httptest.NewRecorder()

			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("code = %d, body = %s",
					rec.Code, rec.Body.String())
			}

			body := decodeAPIError(t, rec)

			if body.Type != protocol.ErrTypeInvalidRequest {
				t.Errorf("type = %q", body.Type)
			}

			if body.Param == nil || *body.Param != tc.wantParam {
				t.Errorf("param = %v, want %q",
					body.Param, tc.wantParam)
			}
		})
	}
}

// postChat отправляет POST /v1/chat/completions.
func postChat(
	t *testing.T,
	srv *Server,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	return rec
}

// capturingProvider записывает последний запрос и эмитит
// заготовленные события.
type capturingProvider struct {
	fakeStreamProvider
	lastReq *providers.ChatRequest
}

func (p *capturingProvider) Complete(
	_ context.Context,
	req *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	p.lastReq = req

	return p.fakeStreamProvider.Complete(
		context.Background(), req, events,
	)
}

// TestChatToolCallingRoundTrip — tools/tool_choice/tool_calls/
// tool_call_id переживают round-trip через gateway (passthrough
// через Extra) и доходят до провайдера.
func TestChatToolCallingRoundTrip(t *testing.T) {
	prov := &capturingProvider{
		fakeStreamProvider: fakeStreamProvider{
			name:  providerLitellm,
			model: "test-model",
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE, Raw: `{"id":"c1","object":"chat.completion.chunk","created":1` +
					`,"model":"test-model","choices":[{"index":0,"delta":{"r` +
					`ole":"assistant","tool_calls":[{"id":"call_1","type":"f` +
					`unction","function":{"name":"get_weather","arguments":"` +
					`{\"city\":\"Moscow\"}}"}}]},"finish_reason":null}]}`},
				{Type: providers.EventRawSSE, Raw: `{"id":"c1","object":"chat.completion.chunk","created":1` +
					`,"model":"test-model","choices":[{"` +
					`index":0,"delta":{},"finish_reason":"tool_calls"}]}`},
				{Type: providers.EventDone},
			},
		},
	}

	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLitellm: prov,
	})

	// Round 1: запрос с tools.
	round1 := `{"model":"litellm","stream":true,
		"messages":[{"role":"user","content":"weather?"}],
		"tools":[{"type":"function","function":{
			"name":"get_weather",
			"parameters":{"type":"object"}}}],
		"tool_choice":"auto"}`

	rec := postChat(t, srv, round1)

	if rec.Code != http.StatusOK {
		t.Fatalf("round1 code = %d: %s", rec.Code, rec.Body.String())
	}

	assertRound1Response(t, rec)
	assertRound1ProviderRequest(t, prov)

	// Round 2: ответ инструмента возвращается в историю.
	prov.events = []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: `{"id":"c2","object":"chat.completion.chunk","created":1` +
			`,"model":"test-model","choices":[{"` +
			`index":0,"delta":{"role":"assistant","content":"sunny"},"finish_reason":null}]}`},
		{Type: providers.EventRawSSE, Raw: `{"id":"c2","object":"chat.completion.chunk","created":1` +
			`,"model":"test-model","choices":[{"` +
			`index":0,"delta":{},"finish_reason":"stop"}]}`},
		{Type: providers.EventDone},
	}

	round2 := `{"model":"litellm","stream":true,
		"messages":[
			{"role":"user","content":"weather?"},
			{"role":"assistant","content":null,"tool_calls":[
				{"id":"call_1","type":"function",
				 "function":{"name":"get_weather",
				 "arguments":"{\"city\":\"Moscow\"}"}}]},
			{"role":"tool","tool_call_id":"call_1",
			 "content":"sunny and +5"}],
		"tools":[{"type":"function","function":{
			"name":"get_weather",
			"parameters":{"type":"object"}}}]}`

	rec2 := postChat(t, srv, round2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("round2 code = %d: %s", rec2.Code, rec2.Body.String())
	}

	assertRound2(t, rec2, prov)
}

// assertRound1Response — tool_calls дошли до клиента.
func assertRound1Response(
	t *testing.T,
	rec *httptest.ResponseRecorder,
) {
	t.Helper()

	out := rec.Body.String()

	for _, want := range []string{
		"get_weather", "call_1", "tool_calls",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("round1 response lost %q: %s", want, out)
		}
	}
}

// assertRound1ProviderRequest — tools/tool_choice дошли до
// провайдера в raw-теле.
func assertRound1ProviderRequest(
	t *testing.T,
	prov *capturingProvider,
) {
	t.Helper()

	if prov.lastReq == nil {
		t.Fatal("provider not called")
	}

	extra := string(prov.lastReq.Extra)

	if !strings.Contains(extra, `"tools"`) ||
		!strings.Contains(extra, `"tool_choice"`) {
		t.Errorf("tools/tool_choice lost: %s", extra)
	}
}

// assertRound2 — tool-сообщение дошло до провайдера, контент
// round-2 эмитирован.
func assertRound2(
	t *testing.T,
	rec2 *httptest.ResponseRecorder,
	prov *capturingProvider,
) {
	t.Helper()

	// Контент round-2 эмитится фейк-провайдером.
	if !strings.Contains(rec2.Body.String(), `"content":"sunny"`) {
		t.Errorf("round2 response: %s", rec2.Body.String())
	}

	extra2 := string(prov.lastReq.Extra)

	if !strings.Contains(extra2, `"tool_call_id"`) {
		t.Errorf("tool_call_id lost in round2: %s", extra2)
	}

	if !strings.Contains(extra2, `"tool"`) {
		t.Errorf("tool message lost in round2: %s", extra2)
	}
}
