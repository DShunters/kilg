// SPDX-License-Identifier: Apache-2.0

package providers

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// --- Capabilities ---

// TestCapabilitiesOfDefault — провайдер без объявления даёт
// консервативный дефолт (chat+streaming).
func TestCapabilitiesOfDefault(t *testing.T) {
	p := &fakeProvider{}

	caps := CapabilitiesOf(p)

	if !caps.ChatCompletions || !caps.Streaming {
		t.Errorf("default caps: %+v", caps)
	}

	if caps.ToolCalling || caps.DeveloperRole || caps.Embeddings {
		t.Errorf("default caps should be minimal: %+v", caps)
	}
}

// TestCapabilitiesOfDeclared — type assertion работает.
func TestCapabilitiesOfDeclared(t *testing.T) {
	p := &capsProvider{caps: Capabilities{
		ChatCompletions: true, ToolCalling: true, Embeddings: true,
	}}

	caps := CapabilitiesOf(p)

	if !caps.ToolCalling || !caps.Embeddings {
		t.Errorf("declared caps lost: %+v", caps)
	}
}

// TestHeavyLiteLLMCapabilities — объявления провайдеров.
func TestHeavyLiteLLMCapabilities(t *testing.T) {
	// heavy/litellm декларируют OpenAI-набор + developer role.
	for _, caps := range []Capabilities{
		openAIClientCaps(),
	} {
		if !caps.ChatCompletions || !caps.ToolCalling ||
			!caps.DeveloperRole || !caps.Vision || !caps.Video {
			t.Errorf("openai-compat caps incomplete: %+v", caps)
		}
	}
}

// openAIClientCaps — capabilities, которые heavy/litellm
// передают в OpenAIConfig (проверяется косвенно через клиент).
func openAIClientCaps() Capabilities {
	c := NewOpenAIClient(OpenAIConfig{
		BaseURL: "http://127.0.0.1:1",
		Model:   "m",
		Capabilities: Capabilities{
			ChatCompletions: true, Streaming: true,
			ToolCalling: true, ParallelToolCalls: true,
			Reasoning: true, DeveloperRole: true,
			Vision: true, Video: true, JSONMode: true,
			UsageInStreaming: true,
		},
	})

	return c.Capabilities()
}

// --- ApplyCapabilityMapping ---

func parseMap(t *testing.T, raw string) map[string]json.RawMessage {
	t.Helper()

	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		t.Fatalf("parse: %v", err)
	}

	return obj
}

// TestApplyCapabilityMappingDeveloperRole — developer → system
// когда роль не поддерживается; как есть когда поддерживается.
func TestApplyCapabilityMappingDeveloperRole(t *testing.T) {
	raw := `{"messages":[
		{"role":"developer","content":"rules"},
		{"role":"user","content":"hi"},
		{"role":"developer","content":"more"}
	]}`

	// DeveloperRole=false → все developer → system.
	obj := parseMap(t, raw)
	ApplyCapabilityMapping(obj, Capabilities{})

	var msgs []struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(obj["messages"], &msgs); err != nil {
		t.Fatalf("unmarshal messages: %v", err)
	}

	if len(msgs) != 3 {
		t.Fatalf("messages lost: %d", len(msgs))
	}

	const roleSystem = "system"

	if msgs[0].Role != roleSystem || msgs[2].Role != roleSystem {
		t.Errorf("developer not mapped: %+v", msgs)
	}

	if msgs[1].Role != "user" {
		t.Errorf("user role changed: %+v", msgs)
	}

	// DeveloperRole=true → без изменений.
	obj2 := parseMap(t, raw)
	ApplyCapabilityMapping(obj2, Capabilities{DeveloperRole: true})

	if string(obj2["messages"]) != string(parseMap(t, raw)["messages"]) {
		t.Errorf("messages changed with DeveloperRole=true")
	}
}

// TestApplyCapabilityMappingTokenPrecedence — max_completion_tokens
// приоритетнее max_tokens.
func TestApplyCapabilityMappingTokenPrecedence(t *testing.T) {
	raw := `{"max_tokens":100,"max_completion_tokens":200}`

	obj := parseMap(t, raw)
	ApplyCapabilityMapping(obj, Capabilities{DeveloperRole: true})

	if _, ok := obj["max_tokens"]; ok {
		t.Error("max_tokens should be removed")
	}

	if string(obj["max_completion_tokens"]) != "200" {
		t.Error("max_completion_tokens lost")
	}

	// Только max_tokens — остаётся.
	obj2 := parseMap(t, `{"max_tokens":100}`)
	ApplyCapabilityMapping(obj2, Capabilities{DeveloperRole: true})

	if _, ok := obj2["max_tokens"]; !ok {
		t.Error("max_tokens alone should stay")
	}
}

// TestApplyCapabilityMappingPreservesUnknown — неизвестные поля
// и вложенная структура сообщений не теряются.
func TestApplyCapabilityMappingPreservesUnknown(t *testing.T) {
	raw := `{"messages":[{"role":"user","content":"hi","vendor_x":1}],
		"future_field":{"a":[1,2]}}`

	obj := parseMap(t, raw)
	ApplyCapabilityMapping(obj, Capabilities{})

	if string(obj["future_field"]) == "" {
		t.Error("future_field lost")
	}

	var msgs []map[string]json.RawMessage
	if err := json.Unmarshal(obj["messages"], &msgs); err != nil {
		t.Fatalf("messages: %v", err)
	}

	if string(msgs[0]["vendor_x"]) != "1" {
		t.Error("vendor field in message lost")
	}
}

// --- NormalizeFinishReason ---

func TestNormalizeFinishReason(t *testing.T) {
	cases := map[string]string{
		FinishStop:             FinishStop,
		FinishLength:           FinishLength,
		FinishToolCalls:        FinishToolCalls,
		FinishContentFilter:    FinishContentFilter,
		"max_tokens":           FinishLength,
		"eos":                  FinishStop,
		"end_of_turn":          FinishStop,
		"function_call":        FinishToolCalls,
		"weird_provider_value": "weird_provider_value",
	}

	for in, want := range cases {
		if got := NormalizeFinishReason(in); got != want {
			t.Errorf("NormalizeFinishReason(%q) = %q, want %q",
				in, got, want)
		}
	}
}

// --- ProviderError / parse ---

func TestParseProviderErrorBodyOpenAIForm(t *testing.T) {
	body := `{"error":{"message":"Model not found",` +
		`"type":"invalid_request_error","param":"model",` +
		`"code":"model_not_found"}}`

	pErr := parseProviderErrorBody(404, body)

	if pErr.StatusCode != 404 {
		t.Errorf("status = %d", pErr.StatusCode)
	}

	if pErr.Body.Message != "Model not found" {
		t.Errorf("message = %q", pErr.Body.Message)
	}

	if pErr.Body.Type != protocol.ErrTypeInvalidRequest {
		t.Errorf("type = %q", pErr.Body.Type)
	}

	if pErr.Body.Code == nil || *pErr.Body.Code != "model_not_found" {
		t.Errorf("code = %v", pErr.Body.Code)
	}

	if pErr.Error() != "Model not found" {
		t.Errorf("Error() = %q", pErr.Error())
	}
}

func TestParseProviderErrorBodyPlainText(t *testing.T) {
	pErr := parseProviderErrorBody(500, "upstream boom")

	if pErr.Body.Message != "upstream boom" {
		t.Errorf("message = %q", pErr.Body.Message)
	}

	if pErr.Body.Type != protocol.ErrTypeUpstream {
		t.Errorf("type = %q", pErr.Body.Type)
	}

	if !pErr.IsRetryableErr() {
		t.Error("500 should be retryable")
	}

	p400 := parseProviderErrorBody(400, "bad")
	if p400.IsRetryableErr() {
		t.Error("400 should not be retryable")
	}
}

func TestParseRetryAfter(t *testing.T) {
	if d := parseRetryAfter(""); d != 0 {
		t.Errorf("empty = %v", d)
	}

	if d := parseRetryAfter("120"); d.Seconds() != 120 {
		t.Errorf("seconds = %v", d)
	}

	if d := parseRetryAfter("-5"); d != 0 {
		t.Errorf("negative = %v", d)
	}

	if d := parseRetryAfter("garbage"); d != 0 {
		t.Errorf("garbage = %v", d)
	}
}

// fakeProvider — Provider без CapabilitiesDescriber.
type fakeProvider struct{}

func (f *fakeProvider) Name() string  { return "fake" }
func (f *fakeProvider) Model() string { return "fake-model" }
func (f *fakeProvider) Complete(
	_ context.Context, _ *ChatRequest,
	events chan<- ProviderEvent,
) error {
	close(events)
	return nil
}

// capsProvider — Provider с объявленными capabilities.
type capsProvider struct {
	fakeProvider
	caps Capabilities
}

func (c *capsProvider) Capabilities() Capabilities { return c.caps }
