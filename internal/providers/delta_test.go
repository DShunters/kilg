// SPDX-License-Identifier: Apache-2.0

package providers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// AUD-38 Phase 4: конвертация non-streaming ответа в SSE-чанки
// не должна терять tool_calls и reasoning_content.

const completionWithToolsJSON = `{"id":"cmpl-9","object":"chat.completion",
	"created":1700000000,"model":"test-model",
	"choices":[{"index":0,"message":{"role":"assistant",
		"content":"",
		"reasoning_content":"thinking hard",
		"tool_calls":[{"id":"call_9","type":"function",
			"function":{"name":"get_weather",
				"arguments":"{\"city\":\"Moscow\"}"}}]},
		"finish_reason":"tool_calls"}],
	"usage":{"prompt_tokens":5,"completion_tokens":7,"total_tokens":12}}`

const completionEmptyJSON = `{"id":"cmpl-8","object":"chat.completion",
	"created":1700000000,"model":"test-model",
	"choices":[{"index":0,"message":{"role":"assistant","content":""},
		"finish_reason":"stop"}]}`

func collectCompleteEvents(
	t *testing.T,
	err error,
	events chan ProviderEvent,
) []ProviderEvent {
	t.Helper()

	if err != nil {
		t.Fatalf("Complete: %v", err)
	}

	var out []ProviderEvent

	for ev := range events {
		out = append(out, ev)
	}

	return out
}

func parseChunk(t *testing.T, raw string) protocolChatChunk {
	t.Helper()

	var chunk protocolChatChunk
	if err := json.Unmarshal([]byte(raw), &chunk); err != nil {
		t.Fatalf("parse chunk %q: %v", raw, err)
	}

	return chunk
}

// protocolChatChunk — минимальное представление чанка для
// проверок (избегаем зависимостей от внутренних полей).
type protocolChatChunk struct {
	Choices []struct {
		Delta struct {
			Role             string          `json:"role"`
			Content          json.RawMessage `json:"content"`
			ReasoningContent string          `json:"reasoning_content"`
			ToolCalls        []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
}

// findDeltaAndFinish ищет delta-чанк с tool_calls и
// finish_reason среди собранных событий.
func findDeltaAndFinish(
	t *testing.T,
	got []ProviderEvent,
) (*protocolChatChunk, *string) {
	t.Helper()

	var (
		deltaChunk *protocolChatChunk
		finish     *string
	)

	for _, ev := range got {
		if ev.Type != EventRawSSE {
			continue
		}

		chunk := parseChunk(t, ev.Raw)

		if len(chunk.Choices) == 0 {
			continue
		}

		if len(chunk.Choices[0].Delta.ToolCalls) > 0 {
			c := chunk
			deltaChunk = &c
		}

		if chunk.Choices[0].FinishReason != nil {
			f := *chunk.Choices[0].FinishReason
			finish = &f
		}
	}

	return deltaChunk, finish
}

// TestCompleteNonStreamingDeltaCarriesToolCalls — delta-чанк
// содержит tool_calls и reasoning_content при пустом content.
func TestCompleteNonStreamingDeltaCarriesToolCalls(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(completionWithToolsJSON))
		},
	))
	defer srv.Close()

	client := newTestClient(
		srv.URL, "test-model", "", 2*time.Second, 5*time.Second,
	)

	req := &ChatRequest{
		Model:  "test-model",
		Stream: false,
		Extra: []byte(`{"model":"test-model",
			"messages":[{"role":"user","content":"hi"}]}`),
	}

	events := make(chan ProviderEvent, 16)
	err := client.Complete(context.Background(), req, events)
	got := collectCompleteEvents(t, err, events)

	deltaChunk, finish := findDeltaAndFinish(t, got)

	if deltaChunk == nil {
		t.Fatal("delta chunk with tool_calls not emitted")
	}

	tc := deltaChunk.Choices[0].Delta.ToolCalls
	if len(tc) != 1 || tc[0].ID != "call_9" ||
		tc[0].Function.Name != "get_weather" {
		t.Errorf("tool_calls wrong: %+v", tc)
	}

	if deltaChunk.Choices[0].Delta.ReasoningContent != "thinking hard" {
		t.Errorf("reasoning_content lost: %q",
			deltaChunk.Choices[0].Delta.ReasoningContent)
	}

	if len(deltaChunk.Choices[0].Delta.Content) != 0 {
		t.Errorf("empty content should stay empty: %s",
			deltaChunk.Choices[0].Delta.Content)
	}

	if finish == nil || *finish != "tool_calls" {
		t.Errorf("finish_reason = %v", finish)
	}
}

// TestCompleteNonStreamingEmptyResponse — ответ без content/
// tool_calls/reasoning не порождает delta-чанк (только finish).
func TestCompleteNonStreamingEmptyResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(completionEmptyJSON))
		},
	))
	defer srv.Close()

	client := newTestClient(
		srv.URL, "test-model", "", 2*time.Second, 5*time.Second,
	)

	req := &ChatRequest{
		Model:  "test-model",
		Stream: false,
		Extra: []byte(`{"model":"test-model",
			"messages":[{"role":"user","content":"hi"}]}`),
	}

	events := make(chan ProviderEvent, 16)
	err := client.Complete(context.Background(), req, events)
	got := collectCompleteEvents(t, err, events)

	rawSSE := 0

	for _, ev := range got {
		if ev.Type == EventRawSSE {
			rawSSE++
		}
	}

	// Ровно один чанк — finish (delta не Needed: всё пусто).
	if rawSSE != 1 {
		t.Errorf("expected 1 finish chunk, got %d", rawSSE)
	}
}
