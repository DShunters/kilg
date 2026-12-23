// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// AUD-38 Phase 9: compatibility fixtures — точные wire-формы,
// которые отправляют/ожидают реальные клиенты (OpenAI SDK,
// DeepSeek Harness, Qwen agents, Pi Coding Agent, generic SDK).
// Каждый fixture повторяет типичный запрос клиента и проверяет
// форму ответа, которую клиент парсит.

// fixtureSDKChatRequest — запрос в стиле OpenAI SDK/python:
// tools + tool_choice + stream + stream_options.
const fixtureSDKChatRequest = `{"model":"litellm","messages":[
 {"role":"system","content":"ты — ассистент"},
 {"role":"user","content":"какая погода в Москве?"}],
 "tools":[{"type":"function","function":{
   "name":"get_weather",
   "parameters":{"type":"object","properties":{
     "city":{"type":"string"}},"required":["city"]}}}],
 "tool_choice":"auto","temperature":0.2,
 "stream":true,"stream_options":{"include_usage":true}}`

func TestFixtureSDKChatStreamShape(t *testing.T) {
	srv := responsesServer(t, []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: respContentChunk1},
		{Type: providers.EventRawSSE, Raw: respToolFinish},
		{Type: providers.EventDone},
	})

	rec := postChat(t, srv, fixtureSDKChatRequest)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	// Клиент SDK парсит чанки по формату:
	// {id, object:"chat.completion.chunk", created, model,
	//  choices:[{index, delta, finish_reason}]} + [DONE].
	body := rec.Body.String()

	if !strings.Contains(body, `"object":"chat.completion.chunk"`) {
		t.Error("chunk object missing")
	}

	if !strings.Contains(body, `"finish_reason"`) {
		t.Error("finish_reason missing")
	}

	if !strings.HasSuffix(strings.TrimSpace(body), "data: [DONE]") {
		t.Error("[DONE] terminator missing")
	}
}

// fixtureResponsesSDKRequest — запрос Responses API в стиле
// официального SDK (input items + instructions).
const fixtureResponsesSDKRequest = `{"model":"litellm",
 "instructions":"отвечай кратко",
 "input":[{"role":"user","content":[
   {"type":"input_text","text":"что такое Kafka?"}]}],
 "max_output_tokens":256,"stream":false}`

func TestFixtureResponsesSDKShape(t *testing.T) {
	srv := responsesServer(t, []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: respMessageChunk},
		{Type: providers.EventDone},
	})

	rec := postResponses(t, srv, fixtureResponsesSDKRequest)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	// SDK парсит: {id: "resp_...", object:"response",
	// status:"completed", output:[{type:"message",
	// content:[{type:"output_text", text}]}], usage}.
	var obj struct {
		ID     string `json:"id"`
		Object string `json:"object"`
		Status string `json:"status"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
		Usage *struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
			TotalTokens  int `json:"total_tokens"`
		} `json:"usage"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if obj.Object != "response" || obj.Status != "completed" {
		t.Errorf("object/status = %s/%s", obj.Object, obj.Status)
	}

	if !strings.HasPrefix(obj.ID, "resp_") {
		t.Errorf("id = %q", obj.ID)
	}

	if len(obj.Output) != 1 || obj.Output[0].Type != "message" ||
		len(obj.Output[0].Content) != 1 ||
		obj.Output[0].Content[0].Type != "output_text" {
		t.Errorf("output = %+v", obj.Output)
	}
}

// fixtureEmbeddingsSDKRequest — embeddings в стиле SDK:
// массив input + encoding_format + dimensions.
const fixtureEmbeddingsSDKRequest = `{"model":"ollama",
 "input":["первый","второй"],"encoding_format":"float",
 "dimensions":4}`

func TestFixtureEmbeddingsSDKShape(t *testing.T) {
	srv := serverWithOllama(t, embeddingsServer(
		t, http.StatusOK,
		`{"embeddings":[[0.1,0.2,0.3,0.4],[0.5,0.6,0.7,0.8]],`+
			`"model":"nomic-embed","prompt_eval_count":9}`,
	).URL)

	rec := postEmbeddings(t, srv, fixtureEmbeddingsSDKRequest)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	// SDK парсит: {object:"list", data:[{object:"embedding",
	// index, embedding:[float]}], model, usage}.
	var obj struct {
		Object string `json:"object"`
		Data   []struct {
			Object    string    `json:"object"`
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
		Usage *struct {
			PromptTokens int `json:"prompt_tokens"`
			TotalTokens  int `json:"total_tokens"`
		} `json:"usage"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if obj.Object != embeddingsObject || len(obj.Data) != 2 {
		t.Fatalf("object/data = %s/%d", obj.Object, len(obj.Data))
	}

	assertFixtureEmbeddingsData(t, obj.Data)

	if obj.Usage == nil || obj.Usage.TotalTokens == 0 {
		t.Error("usage missing")
	}
}

func assertFixtureEmbeddingsData(
	t *testing.T,
	data []struct {
		Object    string    `json:"object"`
		Index     int       `json:"index"`
		Embedding []float64 `json:"embedding"`
	},
) {
	t.Helper()

	for i, d := range data {
		if d.Object != "embedding" || d.Index != i {
			t.Errorf("data[%d] = %+v", i, d)
		}

		if len(d.Embedding) != 4 {
			t.Errorf("data[%d] dim = %d", i, len(d.Embedding))
		}
	}
}

// fixtureModelsListShape — форма списка моделей для SDK-клиентов.
func TestFixtureModelsListShape(t *testing.T) {
	srv := capabilitiesTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d", rec.Code)
	}

	var obj struct {
		Object string `json:"object"`
		Data   []struct {
			ID      string `json:"id"`
			Object  string `json:"object"`
			Created int64  `json:"created"`
			Root    string `json:"owned_by"`
		} `json:"data"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if obj.Object != embeddingsObject || len(obj.Data) == 0 {
		t.Fatalf("object/data = %s/%d", obj.Object, len(obj.Data))
	}

	for _, m := range obj.Data {
		if m.Object != fieldModel || m.ID == "" || m.Created == 0 {
			t.Errorf("model = %+v", m)
		}
	}
}
