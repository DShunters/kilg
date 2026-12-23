// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// AUD-38 Phase 7: Responses API (POST /v1/responses).

const (
	respContentChunk1 = `{"id":"c1","object":"chat.completion.chunk",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"delta":{"content":"привет"},"finish_reason":null}]}`

	respContentChunk2 = `{"id":"c1","object":"chat.completion.chunk",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"delta":{"content":"!"},"finish_reason":null}]}`

	respFinishChunk = `{"id":"c1","object":"chat.completion.chunk",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"delta":{},"finish_reason":"stop"}],` +
		`"usage":{"prompt_tokens":5,"completion_tokens":2,` +
		`"total_tokens":7}}`

	respMessageChunk = `{"id":"c1","object":"chat.completion",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"message":{"role":"assistant","content":"привет"},` +
		`"finish_reason":"stop"}],` +
		`"usage":{"prompt_tokens":5,"completion_tokens":1,` +
		`"total_tokens":6}}`

	respToolChunk1 = `{"id":"c1","object":"chat.completion.chunk",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"delta":{"tool_calls":[{"index":0,"id":"call_abc",` +
		`"type":"function","function":{"name":"get_weather",` +
		`"arguments":"{\"city\":"}}]},"finish_reason":null}]}`

	respToolChunk2 = `{"id":"c1","object":"chat.completion.chunk",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"delta":{"tool_calls":[{"index":0,` +
		`"function":{"arguments":"\"MSK\"}"}}]},` +
		`"finish_reason":null}]}`

	respToolFinish = `{"id":"c1","object":"chat.completion.chunk",` +
		`"created":1,"model":"m","choices":[{"index":0,` +
		`"delta":{},"finish_reason":"tool_calls"}]}`
)

// Типы semantic-событий responses API (тестовые сравнения).
const (
	evOutputTextDelta = "response.output_text.delta"
	evCompleted       = "response.completed"
	toolNameWeather   = "get_weather"
)

func postResponses(
	t *testing.T,
	srv *Server,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/responses",
		strings.NewReader(body),
	)
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	return rec
}

func responsesServer(
	t *testing.T,
	events []providers.ProviderEvent,
) *Server {
	t.Helper()

	prov := &capturingProvider{
		fakeStreamProvider: fakeStreamProvider{
			name:   providerLitellm,
			model:  mmModel,
			events: events,
		},
	}

	return newTestServerWithProviders(t, map[string]providers.Provider{
		providerLitellm: prov,
	})
}

// parseResponsesSSE — разбор SSE-потока responses API:
// ["type", "dataJSON"] на каждое событие.
func parseResponsesSSE(
	t *testing.T,
	body string,
) [][2]string {
	t.Helper()

	var out [][2]string

	for _, block := range strings.Split(body, "\n\n") {
		var evType, data string

		for _, line := range strings.Split(block, "\n") {
			if strings.HasPrefix(line, "event: ") {
				evType = strings.TrimPrefix(line, "event: ")
			}

			if strings.HasPrefix(line, "data: ") {
				data = strings.TrimPrefix(line, "data: ")
			}
		}

		if evType != "" && data != "" {
			out = append(out, [2]string{evType, data})
		}
	}

	return out
}

func TestResponsesDirectNonStream(t *testing.T) {
	srv := responsesServer(t, []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: respMessageChunk},
		{Type: providers.EventDone},
	})

	rec := postResponses(t, srv,
		`{"model":"litellm","input":"привет"}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	var resp protocol.ResponsesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	assertNonStreamResponse(t, &resp)
}

func assertNonStreamResponse(
	t *testing.T,
	resp *protocol.ResponsesResponse,
) {
	t.Helper()

	if resp.Object != "response" {
		t.Errorf("object = %q", resp.Object)
	}

	if resp.Status != respStatusCompleted {
		t.Errorf("status = %q", resp.Status)
	}

	if !strings.HasPrefix(resp.ID, "resp_") {
		t.Errorf("id = %q, want resp_ prefix", resp.ID)
	}

	if len(resp.Output) != 1 ||
		resp.Output[0].Type != "message" ||
		len(resp.Output[0].Content) != 1 ||
		resp.Output[0].Content[0].Text != "привет" {
		t.Errorf("output = %+v", resp.Output)
	}

	assertNonStreamUsage(t, resp.Usage)
}

func assertNonStreamUsage(
	t *testing.T,
	u *protocol.ResponsesUsage,
) {
	t.Helper()

	if u == nil ||
		u.InputTokens != 5 ||
		u.OutputTokens != 1 ||
		u.TotalTokens != 6 {
		t.Errorf("usage = %+v", u)
	}
}

func TestResponsesDirectStream(t *testing.T) {
	srv := responsesServer(t, []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: respContentChunk1},
		{Type: providers.EventRawSSE, Raw: respContentChunk2},
		{Type: providers.EventRawSSE, Raw: respFinishChunk},
		{Type: providers.EventDone},
	})

	rec := postResponses(t, srv,
		`{"model":"litellm","stream":true,"input":"привет"}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	events := parseResponsesSSE(t, rec.Body.String())

	assertStreamEventOrder(t, events)
	assertStreamDeltasAndCompleted(t, events)
}

// assertStreamEventOrder — точная последовательность
// semantic-событий (TASK §7).
func assertStreamEventOrder(
	t *testing.T,
	events [][2]string,
) {
	t.Helper()

	types := make([]string, 0, len(events))

	for _, ev := range events {
		types = append(types, ev[0])
	}

	// Ожидаемая последовательность (TASK §7).
	want := []string{
		"response.created",
		"response.output_item.added",
		"response.content_part.added",
		evOutputTextDelta,
		evOutputTextDelta,
		"response.output_text.done",
		"response.content_part.done",
		"response.output_item.done",
		evCompleted,
	}

	if len(types) != len(want) {
		t.Fatalf("events = %v, want %v", types, want)
	}

	for i := range want {
		if types[i] != want[i] {
			t.Fatalf("event %d = %q, want %q (all: %v)",
				i, types[i], want[i], types)
		}
	}
}

func assertStreamDeltasAndCompleted(
	t *testing.T,
	events [][2]string,
) {
	t.Helper()

	// Дельта-тексты сохранены и не потеряны.
	deltas := []string{}

	for _, ev := range events {
		if ev[0] == evOutputTextDelta {
			var obj map[string]any

			_ = json.Unmarshal([]byte(ev[1]), &obj)
			deltas = append(deltas, obj["delta"].(string))
		}
	}

	if strings.Join(deltas, "") != "привет!" {
		t.Errorf("deltas = %v", deltas)
	}

	// response.completed содержит итоговый объект.
	var completed struct {
		Response protocol.ResponsesResponse `json:"response"`
	}
	if err := json.Unmarshal(
		[]byte(events[len(events)-1][1]), &completed,
	); err != nil {
		t.Fatalf("completed unmarshal: %v", err)
	}

	if completed.Response.Status != respStatusCompleted ||
		completed.Response.Usage == nil ||
		completed.Response.Usage.TotalTokens != 7 {
		t.Errorf("completed = %+v", completed.Response)
	}
}

func TestResponsesDirectStreamToolCalls(t *testing.T) {
	srv := responsesServer(t, []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: respToolChunk1},
		{Type: providers.EventRawSSE, Raw: respToolChunk2},
		{Type: providers.EventRawSSE, Raw: respToolFinish},
		{Type: providers.EventDone},
	})

	rec := postResponses(t, srv,
		`{"model":"litellm","stream":true,"input":"погода?",
		  "tools":[{"type":"function","function":{
		    "name":"get_weather","parameters":{}}}]}`)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	events := parseResponsesSSE(t, rec.Body.String())

	scan := scanToolEvents(events)

	if !scan.added || !scan.argDelta1 || !scan.argDelta2 ||
		!scan.done {
		t.Fatalf("tool events incomplete: %+v", scan)
	}

	if len(scan.completed.Output) != 1 ||
		scan.completed.Output[0].Type != "function_call" ||
		scan.completed.Output[0].Arguments != `{"city":"MSK"}` {
		t.Errorf("completed output = %+v",
			scan.completed.Output)
	}
}

// toolEventScan — результаты разбора tool-событий.
type toolEventScan struct {
	added     bool
	argDelta1 bool
	argDelta2 bool
	done      bool
	completed protocol.ResponsesResponse
}

func scanToolEvents(
	events [][2]string,
) toolEventScan {
	var scan toolEventScan

	for _, ev := range events {
		switch ev[0] {
		case "response.output_item.added":
			scan.added = scanAdded(scan.added, ev[1])
		case "response.function_call_arguments.delta":
			scan.argDelta1, scan.argDelta2 =
				scanArgDeltas(scan, ev[1])
		case "response.output_item.done":
			scan.done = scanDone(scan.done, ev[1])
		case evCompleted:
			scan.completed = scanCompleted(ev[1])
		}
	}

	return scan
}

func scanAdded(prev bool, data string) bool {
	if prev {
		return true
	}

	var obj struct {
		Item protocol.ResponseOutputItem `json:"item"`
	}

	_ = json.Unmarshal([]byte(data), &obj)

	return obj.Item.Type == respTypeFunctionCall &&
		obj.Item.CallID == "call_abc" &&
		obj.Item.Name == toolNameWeather
}

func scanArgDeltas(
	scan toolEventScan,
	data string,
) (bool, bool) {
	var obj struct {
		Delta string `json:"delta"`
	}

	_ = json.Unmarshal([]byte(data), &obj)

	return scan.argDelta1 || obj.Delta == `{"city":`,
		scan.argDelta2 || obj.Delta == `"MSK"}`
}

func scanDone(prev bool, data string) bool {
	if prev {
		return true
	}

	var obj struct {
		Item protocol.ResponseOutputItem `json:"item"`
	}

	_ = json.Unmarshal([]byte(data), &obj)

	return obj.Item.Type == respTypeFunctionCall &&
		obj.Item.Arguments == `{"city":"MSK"}` &&
		obj.Item.Status == respStatusCompleted
}

func scanCompleted(data string) protocol.ResponsesResponse {
	var wrap struct {
		Response protocol.ResponsesResponse `json:"response"`
	}

	_ = json.Unmarshal([]byte(data), &wrap)

	return wrap.Response
}

func TestResponsesValidation400(t *testing.T) {
	srv := responsesServer(t, nil)

	rec := postResponses(t, srv, `{"model":"litellm"}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code = %d, want 400", rec.Code)
	}

	var errResp protocol.APIErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if errResp.Error.Param == nil || *errResp.Error.Param != "input" {
		got := "<nil>"
		if errResp.Error.Param != nil {
			got = *errResp.Error.Param
		}

		t.Errorf("param = %q, want input", got)
	}
}

// TestResponsesAsyncHeavyStream — heavy-маршрут: enqueue в
// Kafka + SSE из dispatcher + chat-форма в Payload.
func TestResponsesAsyncHeavyStream(t *testing.T) {
	srv, _, _ := newTestServer(t)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/responses",
		strings.NewReader(
			`{"model":"heavy","stream":true,"input":"hi"}`,
		),
	)
	req.Header.Set("Content-Type", "application/json")

	done := make(chan struct{})

	go func() {
		srv.Handler().ServeHTTP(rec, req)
		close(done)
	}()

	requestID := waitForRequestsRecord(t, prodOf(srv))

	// Payload — chat-форма (конвертация responses → chat).
	assertAsyncChatPayload(t, srv)

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeRawSSE,
		Sequence:  1,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.RawSSEPayload{
			Data: respContentChunk1,
		}),
	})

	srv.dispatch.Dispatch(protocol.Event{
		RequestID: requestID,
		Type:      protocol.TypeCompleted,
		Sequence:  2,
		Timestamp: time.Now(),
		Payload: mustMarshal(t, protocol.CompletedPayload{
			Content: "привет",
			Usage: json.RawMessage(
				`{"prompt_tokens":3,"completion_tokens":1,` +
					`"total_tokens":4}`,
			),
		}),
	})

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for response")
	}

	assertAsyncSSE(t, rec.Body.String())
	assertAsyncUsageFromCompleted(t, rec.Body.String())
}

// assertAsyncUsageFromCompleted — usage из терминального
// Completed-события попадает в response.completed.
func assertAsyncUsageFromCompleted(
	t *testing.T,
	body string,
) {
	t.Helper()

	events := parseResponsesSSE(t, body)

	var last string

	for _, ev := range events {
		if ev[0] == evCompleted {
			last = ev[1]
		}
	}

	var wrap struct {
		Response protocol.ResponsesResponse `json:"response"`
	}

	if err := json.Unmarshal([]byte(last), &wrap); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if wrap.Response.Usage == nil ||
		wrap.Response.Usage.TotalTokens != 4 {
		t.Errorf("usage = %+v", wrap.Response.Usage)
	}
}

func assertAsyncChatPayload(t *testing.T, srv *Server) {
	t.Helper()

	jr := requestRecord(t, srv)

	if jr.Provider != providerHeavy {
		t.Errorf("provider = %q, want heavy", jr.Provider)
	}

	var chat protocol.ChatRequest
	if err := json.Unmarshal(jr.Payload, &chat); err != nil {
		t.Fatalf("payload unmarshal: %v", err)
	}

	if len(chat.Messages) != 1 ||
		chat.Messages[0].Role != "user" ||
		string(chat.Messages[0].Content) != `"hi"` {
		t.Errorf("chat messages = %+v", chat.Messages)
	}
}

func assertAsyncSSE(t *testing.T, body string) {
	t.Helper()

	events := parseResponsesSSE(t, body)
	if len(events) == 0 || events[0][0] != "response.created" {
		t.Fatalf("first event = %v", events)
	}

	var lastType string

	var sawDelta bool

	for _, ev := range events {
		lastType = ev[0]
		if ev[0] == evOutputTextDelta {
			sawDelta = true
		}
	}

	if lastType != evCompleted {
		t.Errorf("last event = %q", lastType)
	}

	if !sawDelta {
		t.Error("no output_text.delta from dispatcher")
	}
}
