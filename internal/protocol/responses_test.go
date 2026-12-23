// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"encoding/json"
	"strings"
	"testing"
)

// AUD-38 Phase 7: конвертация Responses API → chat-форма.

const weatherTool = "get_weather"

func TestResponsesToChatStringInput(t *testing.T) {
	req := &ResponsesRequest{
		Model:        "m1",
		Input:        json.RawMessage(`"привет"`),
		Instructions: "будь краток",
	}

	chat, err := req.ToChatRequest()
	if err != nil {
		t.Fatalf("ToChatRequest: %v", err)
	}

	if len(chat.Messages) != 2 {
		t.Fatalf("messages = %d, want 2", len(chat.Messages))
	}

	if chat.Messages[0].Role != "system" {
		t.Errorf("first role = %q, want system", chat.Messages[0].Role)
	}

	if string(chat.Messages[0].Content) != `"будь краток"` {
		t.Errorf("instructions = %s", chat.Messages[0].Content)
	}

	if chat.Messages[1].Role != responsesRoleUser {
		t.Errorf("second role = %q, want user", chat.Messages[1].Role)
	}

	if string(chat.Messages[1].Content) != `"привет"` {
		t.Errorf("user content = %s", chat.Messages[1].Content)
	}
}

func TestResponsesToChatItemsInput(t *testing.T) {
	chat := convertItemsFixture(t)

	if len(chat.Messages) != 3 {
		t.Fatalf("messages = %d, want 3", len(chat.Messages))
	}

	assertChatMessageItem(t, chat.Messages[0])
	assertChatFunctionCall(t, chat.Messages[1])
	assertChatToolOutput(t, chat.Messages[2])

	if chat.MaxCompletionTokens == nil ||
		*chat.MaxCompletionTokens != 128 {
		t.Errorf("max tokens not mapped: %+v",
			chat.MaxCompletionTokens)
	}
}

func convertItemsFixture(
	t *testing.T,
) *ChatRequest {
	t.Helper()

	req := &ResponsesRequest{
		Model: "m1",
		Input: json.RawMessage(`[
			{"type":"message","role":"user",
			 "content":[{"type":"input_text","text":"что там?"}]},
			{"type":"function_call","call_id":"c1",
			 "name":"get_weather","arguments":"{\"city\":\"MSK\"}"},
			{"type":"function_call_output","call_id":"c1",
			 "output":"{\"temp\":5}"}
		]`),
		MaxOutputTokens: intPtr(128),
	}

	chat, err := req.ToChatRequest()
	if err != nil {
		t.Fatalf("ToChatRequest: %v", err)
	}

	return chat
}

func assertChatMessageItem(
	t *testing.T,
	msg ChatMessage,
) {
	t.Helper()

	if msg.Role != responsesRoleUser ||
		string(msg.Content) != `"что там?"` {
		t.Errorf("msg0 = %s %s", msg.Role, msg.Content)
	}
}

func assertChatFunctionCall(
	t *testing.T,
	msg ChatMessage,
) {
	t.Helper()

	if msg.Role != "assistant" ||
		len(msg.ToolCalls) != 1 {
		t.Fatalf("msg1 = %+v", msg)
	}

	tc := msg.ToolCalls[0]

	if tc.ID != "c1" || tc.Function.Name != weatherTool ||
		tc.Function.Arguments != `{"city":"MSK"}` {
		t.Errorf("toolcall = %+v", tc)
	}
}

func assertChatToolOutput(
	t *testing.T,
	msg ChatMessage,
) {
	t.Helper()

	if msg.Role != responsesRoleTool ||
		msg.ToolCallID != "c1" {
		t.Errorf("msg2 = %+v", msg)
	}
}

func TestResponsesValidate(t *testing.T) {
	cases := []struct {
		name  string
		req   ResponsesRequest
		param string
	}{
		{
			name:  "no model",
			req:   ResponsesRequest{Input: json.RawMessage(`"x"`)},
			param: respParamModel,
		},
		{
			name:  "no input",
			req:   ResponsesRequest{Model: "m"},
			param: respParamInput,
		},
		{
			name: "empty string input",
			req: ResponsesRequest{
				Model: "m", Input: json.RawMessage(`""`),
			},
			param: respParamInput,
		},
		{
			name: "empty array input",
			req: ResponsesRequest{
				Model: "m", Input: json.RawMessage(`[]`),
			},
			param: respParamInput,
		},
		{
			name: "bad item type",
			req: ResponsesRequest{
				Model: "m",
				Input: json.RawMessage(
					`[{"type":"weird"}]`,
				),
			},
			param: "input[0].type",
		},
		{
			name: "function_call no call_id",
			req: ResponsesRequest{
				Model: "m",
				Input: json.RawMessage(
					`[{"type":"function_call","name":"f"}]`,
				),
			},
			param: "input[0].call_id",
		},
		{
			name: "bad role",
			req: ResponsesRequest{
				Model: "m",
				Input: json.RawMessage(
					`[{"type":"message","role":"oracle"}]`,
				),
			},
			param: "input[0].role",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.req

			body := ValidateResponsesRequest(&req)

			if body == nil {
				t.Fatal("want error")
			}

			if body.Param == nil || *body.Param != tc.param {
				got := "<nil>"

				if body.Param != nil {
					got = *body.Param
				}

				t.Errorf("param = %q, want %q",
					got, tc.param)
			}
		})
	}

	ok := ResponsesRequest{
		Model: "m", Input: json.RawMessage(`"x"`),
	}
	if body := ValidateResponsesRequest(&ok); body != nil {
		t.Errorf("valid req rejected: %+v", body)
	}
}

func TestResponsesExtraPassthrough(t *testing.T) {
	data := `{"model":"m","input":"x","top_k":42,
		"presence_penalty":0.5}`

	var req ResponsesRequest
	if err := json.Unmarshal([]byte(data), &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if len(req.Extra) != 2 {
		t.Fatalf("extra = %v, want 2 keys", req.Extra)
	}

	if _, ok := req.Extra["top_k"]; !ok {
		t.Error("top_k lost")
	}

	// typed-поля приоритетнее Extra при marshal.
	out, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("re-unmarshal: %v", err)
	}

	for _, k := range []string{"model", "input", "top_k",
		"presence_penalty"} {
		if _, ok := obj[k]; !ok {
			t.Errorf("field %q lost after marshal", k)
		}
	}

	if strings.Contains(string(out), `"model":"m","model"`) {
		t.Error("duplicate model key")
	}
}
