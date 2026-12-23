// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"encoding/json"
	"strings"
	"testing"
)

// Константы тестовых литералов (goconst).
const (
	testEffortHigh = "high"
	testCallID     = "call_1"
	testFuncType   = "function"
)

func intPtr(v int) *int         { return &v }
func f64Ptr(v float64) *float64 { return &v }

// --- Round-trip: новые типизированные поля ChatRequest ---

const fullRequestJSON = `{
	"model":"m","messages":[{"role":"user","content":"hi"}],
	"n":2,"logit_bias":{"1234":-100,"7":50},"user":"u1",
	"seed":42,
	"tools":[{"type":"function","function":{"name":"read_file",
		"description":"Read","parameters":{"type":"object",
		"properties":{"path":{"type":"string"}},"required":["path"]},
		"strict":true}}],
	"tool_choice":{"type":"function","function":{"name":"read_file"}},
	"parallel_tool_calls":true,"reasoning_effort":"high",
	"metadata":{"k":"v"},"service_tier":"default",
	"modalities":["text"],"audio":{"voice":"alloy","format":{"format":"wav"}},
	"custom_provider_field":"keep-me"
}`

// unmarshalFullRequest — общий хелпер для тестов разбора
// полей AUD-38.
func unmarshalFullRequest(t *testing.T) ChatRequest {
	t.Helper()

	var req ChatRequest
	if err := json.Unmarshal([]byte(fullRequestJSON), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	return req
}

// TestChatRequestScalarsUnmarshal — n/seed/parallel_tool_calls.
func TestChatRequestScalarsUnmarshal(t *testing.T) {
	req := unmarshalFullRequest(t)

	if req.N == nil || *req.N != 2 {
		t.Errorf("n = %v", req.N)
	}

	if req.Seed == nil || *req.Seed != int64(42) {
		t.Errorf("seed = %v", req.Seed)
	}

	if req.ParallelToolCalls == nil || !*req.ParallelToolCalls {
		t.Errorf("parallel_tool_calls = %v", req.ParallelToolCalls)
	}
}

// TestChatRequestStringsUnmarshal — reasoning_effort/user/
// service_tier/logit_bias/metadata.
func TestChatRequestStringsUnmarshal(t *testing.T) {
	req := unmarshalFullRequest(t)

	if req.ReasoningEffort != testEffortHigh {
		t.Errorf("reasoning_effort = %q", req.ReasoningEffort)
	}

	if req.User != "u1" || req.ServiceTier != "default" {
		t.Error("user/service_tier lost")
	}

	if len(req.LogitBias) != 2 || req.LogitBias["1234"] != -100 {
		t.Errorf("logit_bias = %v", req.LogitBias)
	}

	if req.Metadata["k"] != "v" {
		t.Error("metadata lost")
	}
}

// TestChatRequestToolsUnmarshal — tools/tool_choice/strict/
// parameters-схема.
func TestChatRequestToolsUnmarshal(t *testing.T) {
	req := unmarshalFullRequest(t)

	if len(req.Tools) != 1 {
		t.Fatalf("tools lost: %+v", req.Tools)
	}

	fn := req.Tools[0].Function
	if fn.Name != "read_file" {
		t.Errorf("tool name = %q", fn.Name)
	}

	if fn.Strict == nil || !*fn.Strict {
		t.Error("strict lost")
	}

	if string(fn.Parameters) == "" {
		t.Error("parameters schema lost")
	}

	if !strings.Contains(string(req.ToolChoice), "read_file") {
		t.Errorf("tool_choice lost: %s", req.ToolChoice)
	}
}

// TestChatRequestModalitiesAudioUnmarshal — modalities/audio.
func TestChatRequestModalitiesAudioUnmarshal(t *testing.T) {
	req := unmarshalFullRequest(t)

	if len(req.Modalities) != 1 || req.Modalities[0] != "text" {
		t.Error("modalities lost")
	}

	if req.Audio == nil || req.Audio.Voice != "alloy" {
		t.Fatalf("audio lost: %+v", req.Audio)
	}

	if req.Audio.Format == nil || req.Audio.Format.Format != "wav" {
		t.Errorf("audio format lost: %+v", req.Audio.Format)
	}
}

// TestChatRequestExtraIsolation — неизвестные поля остаются в
// Extra, типизированные (включая новые AUD-38) не дублируются.
func TestChatRequestExtraIsolation(t *testing.T) {
	var req ChatRequest
	if err := json.Unmarshal([]byte(fullRequestJSON), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if string(req.Extra["custom_provider_field"]) != `"keep-me"` {
		t.Errorf("unknown field not preserved: %v", req.Extra)
	}

	for _, k := range []string{
		"n", "seed", "tools", "tool_choice", "reasoning_effort",
		"metadata", "modalities", "audio", "logit_bias", "user",
		"service_tier", "parallel_tool_calls",
	} {
		if _, ok := req.Extra[k]; ok {
			t.Errorf("typed field %q leaked into Extra", k)
		}
	}
}

// TestChatRequestRoundTrip — marshal/unmarshal сохраняет
// типизированные поля и Extra, без дублирования ключей.
func TestChatRequestRoundTrip(t *testing.T) {
	var req ChatRequest
	if err := json.Unmarshal([]byte(fullRequestJSON), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	out, err := json.Marshal(&req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var back ChatRequest
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("re-unmarshal: %v", err)
	}

	if back.N == nil || *back.N != 2 ||
		back.ReasoningEffort != testEffortHigh {
		t.Errorf("round-trip lost fields: %s", out)
	}

	if string(back.Extra["custom_provider_field"]) != `"keep-me"` {
		t.Errorf("round-trip lost Extra: %s", out)
	}

	if strings.Count(string(out), `"custom_provider_field"`) != 1 {
		t.Errorf("duplicate field emission: %s", out)
	}
}

// TestChatMessageToolFields — tool_call_id/refusal round-trip.
func TestChatMessageToolFields(t *testing.T) {
	raw := `{"role":"tool","tool_call_id":"` + testCallID +
		`","content":"result","refusal":null,"future_field":7}`

	var m ChatMessage
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if m.ToolCallID != testCallID {
		t.Errorf("tool_call_id = %q", m.ToolCallID)
	}

	if m.Refusal != nil {
		t.Errorf("refusal should be nil for null: %v", *m.Refusal)
	}

	if string(m.Extra["future_field"]) != "7" {
		t.Errorf("extra field lost: %v", m.Extra)
	}

	refusal := "I can't"
	m.Refusal = &refusal
	m.ToolCalls = []ToolCall{{
		Index: 0, ID: "c1", Type: testFuncType,
		Function: ToolFunction{Name: "f", Arguments: `{"a":1}`},
	}}

	out, err := json.Marshal(&m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if !strings.Contains(string(out), `"refusal":"I can't"`) {
		t.Errorf("refusal not emitted: %s", out)
	}

	if !strings.Contains(string(out), `"tool_call_id":"`+testCallID+`"`) {
		t.Errorf("tool_call_id not emitted: %s", out)
	}

	if !strings.Contains(string(out), `"tool_calls"`) {
		t.Errorf("tool_calls not emitted: %s", out)
	}
}

// --- Валидация ChatRequest ---

func TestValidateChatRequestValid(t *testing.T) {
	req := ChatRequest{
		Messages: []ChatMessage{
			{Role: roleUser, Content: json.RawMessage(`"hi"`)},
		},
	}
	if body := ValidateChatRequest(&req); body != nil {
		t.Fatalf("valid request rejected: %+v", body)
	}

	// Полный набор полей AUD-38.
	req.Tools = []ToolDefinition{{
		Type: testFuncType,
		Function: ToolDefinitionFunction{
			Name:       "read_file",
			Parameters: json.RawMessage(`{"type":"object"}`),
		},
	}}
	req.ToolChoice = json.RawMessage(`"auto"`)
	req.ReasoningEffort = testEffortHigh
	req.N = intPtr(1)

	req.Temperature = f64Ptr(1.5)
	if body := ValidateChatRequest(&req); body != nil {
		t.Fatalf("full request rejected: %+v", body)
	}
}

func TestValidateChatRequestMessages(t *testing.T) {
	empty := ChatRequest{}
	if body := ValidateChatRequest(&empty); body == nil ||
		*body.Param != "messages" {
		t.Errorf("empty messages: %+v", body)
	}

	badRole := ChatRequest{Messages: []ChatMessage{{Role: "oracle"}}}
	if body := ValidateChatRequest(&badRole); body == nil ||
		!strings.Contains(*body.Param, "role") {
		t.Errorf("bad role: %+v", body)
	}

	developer := ChatRequest{Messages: []ChatMessage{{Role: "developer"}}}
	if body := ValidateChatRequest(&developer); body != nil {
		t.Errorf("developer role rejected: %+v", body)
	}

	toolNoID := ChatRequest{Messages: []ChatMessage{{Role: "tool"}}}
	if body := ValidateChatRequest(&toolNoID); body == nil ||
		!strings.Contains(*body.Param, "tool_call_id") {
		t.Errorf("tool without id: %+v", body)
	}

	toolWithID := ChatRequest{Messages: []ChatMessage{
		{Role: "tool", ToolCallID: testCallID},
	}}
	if body := ValidateChatRequest(&toolWithID); body != nil {
		t.Errorf("tool with id rejected: %+v", body)
	}
}

func TestValidateChatRequestTools(t *testing.T) {
	base := func() ChatRequest {
		return ChatRequest{Messages: []ChatMessage{{Role: roleUser}}}
	}

	badType := base()

	badType.Tools = []ToolDefinition{{Type: "mcp"}}
	if body := ValidateChatRequest(&badType); body == nil {
		t.Error("bad tool type accepted")
	}

	noName := base()

	noName.Tools = []ToolDefinition{{Type: testFuncType}}
	if body := ValidateChatRequest(&noName); body == nil ||
		!strings.Contains(*body.Param, "name") {
		t.Errorf("tool without name: %+v", body)
	}
}

func TestValidateToolChoice(t *testing.T) {
	cases := []struct {
		raw string
		ok  bool
	}{
		{`"none"`, true},
		{`"auto"`, true},
		{`"required"`, true},
		{`"sometimes"`, false},
		{`{"type":"function","function":{"name":"f"}}`, true},
		{`{"type":"function"}`, false},
		{`{"type":"mcp","function":{"name":"f"}}`, false},
		{`5`, false},
	}

	for _, c := range cases {
		req := ChatRequest{
			Messages:   []ChatMessage{{Role: roleUser}},
			ToolChoice: json.RawMessage(c.raw),
		}

		body := ValidateChatRequest(&req)
		if c.ok && body != nil {
			t.Errorf("tool_choice %s rejected: %+v", c.raw, body)
		}

		if !c.ok && body == nil {
			t.Errorf("tool_choice %s accepted", c.raw)
		}
	}
}

func TestValidateChatRequestRanges(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*ChatRequest)
	}{
		{"n=0", func(r *ChatRequest) { r.N = intPtr(0) }},
		{"max_tokens=0", func(r *ChatRequest) { r.MaxTokens = intPtr(0) }},
		{"max_completion_tokens=0", func(r *ChatRequest) { r.MaxCompletionTokens = intPtr(0) }},
		{"temperature=3", func(r *ChatRequest) { r.Temperature = f64Ptr(3) }},
		{"top_p=2", func(r *ChatRequest) { r.TopP = f64Ptr(2) }},
		{"presence_penalty=-3", func(r *ChatRequest) { r.PresencePenalty = f64Ptr(-3) }},
		{"frequency_penalty=3", func(r *ChatRequest) { r.FrequencyPenalty = f64Ptr(3) }},
		{"reasoning_effort=ultra", func(r *ChatRequest) { r.ReasoningEffort = "ultra" }},
		{"logit_bias=200", func(r *ChatRequest) { r.LogitBias = map[string]float64{"1": 200} }},
	}

	for _, c := range cases {
		req := ChatRequest{Messages: []ChatMessage{{Role: roleUser}}}
		c.mut(&req)

		if body := ValidateChatRequest(&req); body == nil {
			t.Errorf("%s accepted", c.name)
		}
	}

	// Границы допустимы.
	req := ChatRequest{Messages: []ChatMessage{{Role: roleUser}}}
	req.Temperature = f64Ptr(2)
	req.TopP = f64Ptr(1)
	req.LogitBias = map[string]float64{"1": 100, "2": -100}

	req.ReasoningEffort = "xhigh"
	if body := ValidateChatRequest(&req); body != nil {
		t.Errorf("boundaries rejected: %+v", body)
	}
}

// TestEffectiveMaxTokens — правило приоритета OpenAI.
func TestEffectiveMaxTokens(t *testing.T) {
	both := ChatRequest{
		MaxTokens:           intPtr(100),
		MaxCompletionTokens: intPtr(200),
	}
	if got := EffectiveMaxTokens(&both); got == nil || *got != 200 {
		t.Errorf("precedence: got %v, want 200", got)
	}

	onlyOld := ChatRequest{MaxTokens: intPtr(100)}
	if got := EffectiveMaxTokens(&onlyOld); got == nil || *got != 100 {
		t.Errorf("max_tokens fallback: got %v", got)
	}

	none := ChatRequest{}
	if got := EffectiveMaxTokens(&none); got != nil {
		t.Errorf("none: got %v", got)
	}
}

// --- Embeddings ---

func TestEmbeddingsInputs(t *testing.T) {
	single := EmbeddingsRequest{Input: json.RawMessage(`"hello"`)}

	in, err := single.Inputs()
	if err != nil || len(in) != 1 || in[0] != "hello" {
		t.Errorf("string input: %v %v", in, err)
	}

	arr := EmbeddingsRequest{Input: json.RawMessage(`["a","b"]`)}

	in, err = arr.Inputs()
	if err != nil || len(in) != 2 {
		t.Errorf("array input: %v %v", in, err)
	}

	bad := EmbeddingsRequest{Input: json.RawMessage(`[1,2]`)}
	if _, err = bad.Inputs(); err == nil {
		t.Error("numbers accepted")
	}

	empty := EmbeddingsRequest{}
	if in, err = empty.Inputs(); err != nil || len(in) != 0 {
		t.Errorf("empty: %v %v", in, err)
	}
}

func TestValidateEmbeddingsRequest(t *testing.T) {
	valid := EmbeddingsRequest{
		Model: "m",
		Input: json.RawMessage(`"hi"`),
	}
	if body := ValidateEmbeddingsRequest(&valid); body != nil {
		t.Fatalf("valid rejected: %+v", body)
	}

	noModel := EmbeddingsRequest{Input: json.RawMessage(`"hi"`)}
	if body := ValidateEmbeddingsRequest(&noModel); body == nil ||
		*body.Param != "model" {
		t.Errorf("no model: %+v", body)
	}

	badFormat := EmbeddingsRequest{
		Model:          "m",
		Input:          json.RawMessage(`"hi"`),
		EncodingFormat: "float16",
	}
	if body := ValidateEmbeddingsRequest(&badFormat); body == nil {
		t.Error("bad encoding_format accepted")
	}

	noInput := EmbeddingsRequest{Model: "m"}
	if body := ValidateEmbeddingsRequest(&noInput); body == nil {
		t.Error("empty input accepted")
	}
}

func TestEmbeddingsResponseShape(t *testing.T) {
	resp := EmbeddingsResponse{
		Object: "list",
		Data: []EmbeddingData{{
			Object:    "embedding",
			Index:     0,
			Embedding: mustRaw(t, []float64{0.1, 0.2}),
		}},
		Model: "m",
		Usage: &EmbeddingsUsage{PromptTokens: 5, TotalTokens: 5},
	}

	out, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var back map[string]any
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if back["object"] != "list" {
		t.Errorf("object = %v", back["object"])
	}

	data := back["data"].([]any)

	item := data[0].(map[string]any)
	if item["object"] != "embedding" {
		t.Errorf("data.object = %v", item["object"])
	}

	if _, ok := item["embedding"]; !ok {
		t.Error("embedding missing")
	}
}

// mustRaw кодирует слайс float64 в json.RawMessage (тестовый хелпер).
func mustRaw(
	t *testing.T,
	vec []float64,
) json.RawMessage {
	t.Helper()

	raw, err := FloatsToRaw(vec)
	if err != nil {
		t.Fatalf("FloatsToRaw: %v", err)
	}

	return raw
}

// TestEncodeEmbeddingBase64 — кодировка вектора в base64
// (float32 little-endian, формат OpenAI).
func TestEncodeEmbeddingBase64(t *testing.T) {
	// 1.0f = 0x3F800000; LE: 00 00 80 3F → base64 "AACAPw==".
	got, err := EncodeEmbeddingBase64([]float64{1.0})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	if got != "AACAPw==" {
		t.Errorf("got %q, want AACAPw==", got)
	}

	// Пустой вектор → пустая строка.
	got2, err := EncodeEmbeddingBase64(nil)
	if err != nil {
		t.Fatalf("encode nil: %v", err)
	}

	if got2 != "" {
		t.Errorf("nil = %q", got2)
	}
}

// TestFloatsToRaw — кодирование вектора в JSON-массив.
func TestFloatsToRaw(t *testing.T) {
	raw, err := FloatsToRaw([]float64{0.5, 0.25})
	if err != nil {
		t.Fatalf("FloatsToRaw: %v", err)
	}

	if string(raw) != "[0.5,0.25]" {
		t.Errorf("raw = %s", raw)
	}
}
