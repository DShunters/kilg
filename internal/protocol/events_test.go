package protocol

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEventRoundTrip(t *testing.T) {
	ev, err := NewEvent("01K7ABCDEF123456789", 1532, TypeRawSSE, RawSSEPayload{Data: `{"choices":[{"delta":{"reasoning_content":"thinking"}}]}`})
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}

	if ev.RequestID != "01K7ABCDEF123456789" {
		t.Errorf("RequestID = %q", ev.RequestID)
	}

	if ev.Sequence != 1532 {
		t.Errorf("Sequence = %d", ev.Sequence)
	}

	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var back Event
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if back.RequestID != ev.RequestID || back.Sequence != ev.Sequence || back.Type != ev.Type {
		t.Errorf("round trip mismatch: %+v vs %+v", back, ev)
	}
	// The raw payload must be preserved verbatim.
	var raw RawSSEPayload
	if err := json.Unmarshal(back.Payload, &raw); err != nil {
		t.Fatalf("payload: %v", err)
	}

	if raw.Data != `{"choices":[{"delta":{"reasoning_content":"thinking"}}]}` {
		t.Errorf("raw payload not preserved: %q", raw.Data)
	}
}

func TestEventIDStable(t *testing.T) {
	a, _ := NewEvent("REQ", 5, TypeContent, map[string]string{"delta": "x"})

	b, _ := NewEvent("REQ", 5, TypeContent, map[string]string{"delta": "x"})
	if a.EventID != b.EventID {
		t.Errorf("event id not stable: %q vs %q", a.EventID, b.EventID)
	}
}

func TestChatRequestPreservesUnknownFields(t *testing.T) {
	in := `{"model":"heavy","messages":[{"role":"user","content":"hi"}],"temperature":0.7,"custom_param":{"a":1}}`

	var r ChatRequest
	if err := json.Unmarshal([]byte(in), &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if r.Model != "heavy" {
		t.Errorf("model = %q", r.Model)
	}

	if _, ok := r.Extra["custom_param"]; !ok {
		t.Errorf("custom_param not preserved: %v", r.Extra)
	}

	out, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var m map[string]json.RawMessage
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("re-unmarshal: %v", err)
	}

	if _, ok := m["custom_param"]; !ok {
		t.Errorf("custom_param lost after round trip: %s", out)
	}
}

func TestChatMessagePreservesUnknownFields(t *testing.T) {
	in := `{"role":"assistant","content":"hi","tool_calls":[{"id":"x"}]}`

	var m ChatMessage
	if err := json.Unmarshal([]byte(in), &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if _, ok := m.Extra["tool_calls"]; !ok {
		t.Errorf("tool_calls not preserved: %v", m.Extra)
	}

	out, _ := json.Marshal(m)

	var mm map[string]json.RawMessage

	_ = json.Unmarshal(out, &mm)
	if _, ok := mm["tool_calls"]; !ok {
		t.Errorf("tool_calls lost: %s", out)
	}
}

// TestMergeToolCallDeltas проверяет склейку streaming tool_calls
// по index (AUD-05/R4): arguments накапливаются, id/type/name
// перезаписываются при непустых значениях.
func TestMergeToolCallDeltas(t *testing.T) {
	dst := MergeToolCallDeltas(nil, []ToolCall{
		{
			Index:    0,
			ID:       "call_1",
			Type:     "function",
			Function: ToolFunction{Name: "get_weather", Arguments: ""},
		},
	})
	dst = MergeToolCallDeltas(dst, []ToolCall{
		{Index: 0, Function: ToolFunction{Arguments: "{\"ci"}},
	})
	dst = MergeToolCallDeltas(dst, []ToolCall{
		{Index: 0, Function: ToolFunction{Arguments: "ty\": \"MSK\"}"}},
	})
	dst = MergeToolCallDeltas(dst, []ToolCall{
		{Index: 1, ID: "call_2", Function: ToolFunction{Name: "time"}},
	})

	if len(dst) != 2 {
		t.Fatalf("tool calls = %d, want 2", len(dst))
	}

	if dst[0].Function.Arguments != `{"city": "MSK"}` {
		t.Errorf("arguments = %q, want merged JSON",
			dst[0].Function.Arguments)
	}

	if dst[0].ID != "call_1" || dst[0].Function.Name != "get_weather" {
		t.Errorf("first call lost metadata: %+v", dst[0])
	}

	if dst[1].ID != "call_2" || dst[1].Function.Name != "time" {
		t.Errorf("second call lost metadata: %+v", dst[1])
	}
}

// reasoningToolCallsIn — вход для round-trip тестов (AUD-15/R9,
// AUD-05/R4).
const reasoningToolCallsIn = `{"role":"assistant","content":"hi",
	"reasoning_content":"thinking",
	"tool_calls":[{"id":"c1","type":"function",
	"function":{"name":"f","arguments":"{}"}}],
	"vendor_field":42}`

// TestChatMessageReasoningToolCallsUnmarshal проверяет разбор
// типизированных полей reasoning_content/tool_calls.
func TestChatMessageReasoningToolCallsUnmarshal(t *testing.T) {
	var m ChatMessage

	if err := json.Unmarshal([]byte(reasoningToolCallsIn), &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if m.ReasoningContent != "thinking" {
		t.Errorf("reasoning = %q", m.ReasoningContent)
	}

	if len(m.ToolCalls) != 1 || m.ToolCalls[0].ID != "c1" {
		t.Fatalf("tool calls = %+v", m.ToolCalls)
	}
	// Контракт «preserve unknown fields»: сырые копии tool_calls и
	// reasoning_content остаются в Extra; при Marshal приоритет у
	// типизированных полей (дублирование ключей исключено).
	if _, ok := m.Extra["tool_calls"]; !ok {
		t.Error("tool_calls raw copy must stay in Extra")
	}
}

// TestChatMessageReasoningToolCallsMarshal проверяет round-trip:
// поля и неизвестные vendor-поля переживают Marshal.
func TestChatMessageReasoningToolCallsMarshal(t *testing.T) {
	var m ChatMessage

	if err := json.Unmarshal([]byte(reasoningToolCallsIn), &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	out, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var obj map[string]any
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("unmarshal out: %v", err)
	}

	if obj["reasoning_content"] != "thinking" {
		t.Errorf("round-trip reasoning = %v", obj["reasoning_content"])
	}

	if _, ok := obj["tool_calls"]; !ok {
		t.Error("round-trip lost tool_calls")
	}

	if obj["vendor_field"] == nil {
		t.Error("round-trip lost unknown vendor field")
	}
}

// TestChatResponseToolCallsOmitEmpty гарантирует BC: без tool_calls
// поле не появляется в JSON (старые клиенты не видят изменений).
func TestChatResponseToolCallsOmitEmpty(t *testing.T) {
	resp := ChatResponse{
		ID:      "x",
		Object:  "chat.completion",
		Created: 1,
		Model:   "m",
		Choices: []Choice{{Index: 0}},
	}

	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if strings.Contains(string(b), "tool_calls") {
		t.Errorf("empty tool_calls must be omitted: %s", b)
	}

	if strings.Contains(string(b), "reasoning_content") {
		t.Errorf("empty reasoning_content must be omitted: %s", b)
	}
}

// roleUser is the message role in vision tests.
const roleUser = "user"

// TestEstimateVisionBytes проверяет оценку объёма image-данных
// multimodal-запроса (AUD-29).
func TestEstimateVisionBytes(t *testing.T) {
	const dataURL = "data:image/jpeg;base64,QUJDRA=="

	msgs := []ChatMessage{
		{Role: roleUser, Content: json.RawMessage(
			`[{"type":"text","text":"что на фото?"},` +
				`{"type":"image_url","image_url":{"url":"` + dataURL + `"}}]`,
		)},
	}

	got := EstimateVisionBytes(msgs)

	if got != int64(len(dataURL)) {
		t.Errorf("estimate = %d, want %d", got, len(dataURL))
	}
}

func TestEstimateVisionBytesRemoteURL(t *testing.T) {
	// Удалённые URL не оцениваются: размер неизвестен gateway'у.
	msgs := []ChatMessage{
		{Role: roleUser, Content: json.RawMessage(
			`[{"type":"image_url","image_url":{"url":"https://example.com/a.jpg"}}]`,
		)},
	}

	if got := EstimateVisionBytes(msgs); got != 0 {
		t.Errorf("estimate = %d, want 0 for remote URL", got)
	}
}

func TestEstimateVisionBytesStringContent(t *testing.T) {
	// Обычный текстовый запрос (content — строка) -> 0 (BC).
	msgs := []ChatMessage{
		{Role: roleUser, Content: json.RawMessage(`"привет"`)},
	}

	if got := EstimateVisionBytes(msgs); got != 0 {
		t.Errorf("estimate = %d, want 0 for string content", got)
	}
}

func TestEstimateVisionBytesMultiple(t *testing.T) {
	const (
		u1 = "data:image/png;base64,AAAA"
		u2 = "data:image/png;base64,BBBB"
	)

	msgs := []ChatMessage{
		{Role: roleUser, Content: json.RawMessage(
			`[` +
				`{"type":"image_url","image_url":{"url":"` + u1 + `"}},` +
				`{"type":"image_url","image_url":{"url":"` + u2 + `"}}]`,
		)},
		{Role: "assistant", Content: json.RawMessage(`"ок"`)},
		{Role: roleUser, Content: json.RawMessage(`[{bad json`)},
	}

	want := int64(len(u1) + len(u2))

	if got := EstimateVisionBytes(msgs); got != want {
		t.Errorf("estimate = %d, want %d", got, want)
	}
}

func TestEstimateVisionBytesEmpty(t *testing.T) {
	if got := EstimateVisionBytes(nil); got != 0 {
		t.Errorf("estimate = %d, want 0", got)
	}
}
