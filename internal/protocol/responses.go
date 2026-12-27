// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"encoding/json"
	"fmt"
)

// AUD-38 Phase 7: OpenAI Responses API (POST /v1/responses).
//
// Отдельный протокольный адаптер (не алиас chat completions):
// свой формат запроса/ответа и свои семантические SSE-события.
// Внутренне запрос конвертируется в chat-форму и обрабатывается
// существующим конвейером провайдеров.

// ResponsesRequest — запрос POST /v1/responses.
type ResponsesRequest struct {
	Model string `json:"model"`

	// Input — строка ИЛИ массив items (message/function_call/
	// function_call_output).
	Input json.RawMessage `json:"input"`

	// Instructions — системная инструкция (аналог system-
	// сообщения; добавляется первым сообщением при конвертации).
	Instructions string `json:"instructions,omitempty"`

	Stream bool `json:"stream,omitempty"`

	// MaxOutputTokens — лимит выходных токенов (аналог
	// max_completion_tokens в chat-форме).
	MaxOutputTokens *int `json:"max_output_tokens,omitempty"`

	Tools             []ToolDefinition  `json:"tools,omitempty"`
	ToolChoice        json.RawMessage   `json:"tool_choice,omitempty"`
	Temperature       *float64          `json:"temperature,omitempty"`
	TopP              *float64          `json:"top_p,omitempty"`
	ParallelToolCalls *bool             `json:"parallel_tool_calls,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
	ServiceTier       string            `json:"service_tier,omitempty"`
	ReasoningEffort   string            `json:"reasoning_effort,omitempty"`
	User              string            `json:"user,omitempty"`

	// Extra — поля, неизвестные адаптеру (passthrough в
	// chat-форму запроса к провайдеру).
	Extra map[string]json.RawMessage `json:"-"`
}

// ResponseContentPart — часть содержимого output-элемента.
type ResponseContentPart struct {
	Type string `json:"type"` // "output_text"
	Text string `json:"text"`
}

// ResponseOutputItem — элемент output ответа (message или
// function_call).
type ResponseOutputItem struct {
	Type      string                `json:"type"` // "message"|"function_call"
	ID        string                `json:"id,omitempty"`
	CallID    string                `json:"call_id,omitempty"`
	Role      string                `json:"role,omitempty"`
	Status    string                `json:"status,omitempty"` // "completed"
	Content   []ResponseContentPart `json:"content,omitempty"`
	Name      string                `json:"name,omitempty"`
	Arguments string                `json:"arguments,omitempty"`
}

// ResponsesUsage — учёт токенов responses-запроса.
type ResponsesUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

// ResponsesResponse — ответ POST /v1/responses (object
// "response").
type ResponsesResponse struct {
	ID         string               `json:"id"`
	Object     string               `json:"object"` // "response"
	CreatedAt  int64                `json:"created_at"`
	Status     string               `json:"status"` // completed|failed
	Error      *ErrorBody           `json:"error,omitempty"`
	Incomplete *string              `json:"incomplete_details,omitempty"`
	Model      string               `json:"model,omitempty"`
	Output     []ResponseOutputItem `json:"output,omitempty"`
	Usage      *ResponsesUsage      `json:"usage,omitempty"`
}

// ResponsesStreamEvent — семантическое SSE-событие Responses
// API. Типы: response.created, response.in_progress,
// response.output_item.added, response.content_part.added,
// response.output_text.delta, response.output_text.done,
// response.content_part.done, response.output_item.done,
// response.completed, response.failed.
type ResponsesStreamEvent struct {
	Type string `json:"type"`

	// Response — объект ответа (создание/завершение).
	Response *ResponsesResponse `json:"response,omitempty"`

	// ItemID/OutputIndex — привязка к output-элементу.
	ItemID      string `json:"item_id,omitempty"`
	OutputIndex int    `json:"output_index,omitempty"`

	// Item — добавленный output-элемент.
	Item *ResponseOutputItem `json:"item,omitempty"`

	// ContentIndex — индекс части содержимого.
	ContentIndex int `json:"content_index,omitempty"`

	// Delta — текстовый дельта-фрагмент.
	Delta string `json:"delta,omitempty"`

	// Text — полный текст (done-события).
	Text string `json:"text,omitempty"`

	// Part — часть содержимого (content_part события).
	Part *ResponseContentPart `json:"part,omitempty"`
}

// responseInputItem — элемент массива input (внутреннее
// представление при разборе).
type responseInputItem struct {
	Type      string          `json:"type"`
	Role      string          `json:"role,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Arguments string          `json:"arguments,omitempty"`
	Output    json.RawMessage `json:"output,omitempty"`
}

// responseTextPart — текстовая часть content элемента message.
type responseTextPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// ValidateResponsesRequest проверяет запрос Responses API.
func ValidateResponsesRequest(req *ResponsesRequest) *ErrorBody {
	if req.Model == "" {
		return NewErrorBody(
			"model is required", ErrTypeInvalidRequest,
		).WithParam(respParamModel)
	}

	if len(req.Input) == 0 {
		return NewErrorBody(
			"input is required", ErrTypeInvalidRequest,
		).WithParam(respParamInput)
	}

	// Input: строка ИЛИ непустой массив items.
	var single string
	if err := json.Unmarshal(req.Input, &single); err == nil {
		if single == "" {
			return NewErrorBody(
				"input must not be empty",
				ErrTypeInvalidRequest,
			).WithParam(respParamInput)
		}

		return nil
	}

	var items []responseInputItem
	if err := json.Unmarshal(req.Input, &items); err != nil {
		return NewErrorBody(
			"input must be a string or an array of items",
			ErrTypeInvalidRequest,
		).WithParam(respParamInput)
	}

	if len(items) == 0 {
		return NewErrorBody(
			"input array must not be empty",
			ErrTypeInvalidRequest,
		).WithParam(respParamInput)
	}

	for i := range items {
		if body := validateResponseItem(&items[i], i); body != nil {
			return body
		}
	}

	return nil
}

func validateResponseItem(
	item *responseInputItem,
	i int,
) *ErrorBody {
	// Шорткат OpenAI SDK: элемент без type, но с валидной
	// ролью — это message.
	if item.Type == "" && validRoles[item.Role] {
		item.Type = respTypeMessage
	}

	switch item.Type {
	case respTypeMessage:
		if !validRoles[item.Role] {
			return NewErrorBody(
				fmt.Sprintf(
					"invalid role %q at input[%d]",
					item.Role, i,
				),
				ErrTypeInvalidRequest,
			).WithParam(
				fmt.Sprintf("input[%d].role", i),
			)
		}
	case "function_call":
		if item.CallID == "" {
			return NewErrorBody(
				fmt.Sprintf(
					"input[%d].call_id is required", i,
				),
				ErrTypeInvalidRequest,
			).WithParam(
				fmt.Sprintf("input[%d].call_id", i),
			)
		}
	case "function_call_output":
		if item.CallID == "" {
			return NewErrorBody(
				fmt.Sprintf(
					"input[%d].call_id is required", i,
				),
				ErrTypeInvalidRequest,
			).WithParam(
				fmt.Sprintf("input[%d].call_id", i),
			)
		}
	default:
		return NewErrorBody(
			fmt.Sprintf(
				"invalid input[%d].type %q: must be "+
					"message, function_call or "+
					"function_call_output", i, item.Type,
			),
			ErrTypeInvalidRequest,
		).WithParam(
			fmt.Sprintf("input[%d].type", i),
		)
	}

	return nil
}

// ToChatRequest конвертирует Responses-запрос в chat-форму
// (messages + параметры). Конвертация детерминирована:
//
//   - instructions → первое system-сообщение;
//   - input-строка → одно user-сообщение;
//   - message-item → сообщение (content-parts склеиваются
//     текстом; non-text части сохраняются как JSON);
//   - function_call → assistant-сообщение с tool_calls;
//   - function_call_output → tool-сообщение с tool_call_id;
//   - max_output_tokens → max_completion_tokens.
func (r *ResponsesRequest) ToChatRequest() (*ChatRequest, error) {
	messages, err := r.convertInput()
	if err != nil {
		return nil, err
	}

	if r.Instructions != "" {
		instr, _ := json.Marshal(r.Instructions)
		messages = append(
			[]ChatMessage{
				{Role: "system", Content: instr},
			},
			messages...,
		)
	}

	req := &ChatRequest{
		Model:           r.Model,
		Messages:        messages,
		Stream:          r.Stream,
		Tools:           r.Tools,
		ToolChoice:      r.ToolChoice,
		Temperature:     r.Temperature,
		TopP:            r.TopP,
		User:            r.User,
		ServiceTier:     r.ServiceTier,
		ReasoningEffort: r.ReasoningEffort,
	}

	if r.MaxOutputTokens != nil {
		req.MaxCompletionTokens = r.MaxOutputTokens
	}

	if r.ParallelToolCalls != nil {
		req.ParallelToolCalls = r.ParallelToolCalls
	}

	if r.Metadata != nil {
		req.Metadata = r.Metadata
	}

	return req, nil
}

func (r *ResponsesRequest) convertInput() (
	[]ChatMessage, error,
) {
	var single string
	if err := json.Unmarshal(r.Input, &single); err == nil {
		content, _ := json.Marshal(single)

		return []ChatMessage{
			{Role: responsesRoleUser, Content: content},
		}, nil
	}

	var items []responseInputItem
	if err := json.Unmarshal(r.Input, &items); err != nil {
		return nil, fmt.Errorf(
			"invalid input: %w", err,
		)
	}

	var messages []ChatMessage

	for _, item := range items {
		msg, err := convertResponseItem(item)
		if err != nil {
			return nil, err
		}

		messages = append(messages, msg...)
	}

	return messages, nil
}

func convertResponseItem(
	item responseInputItem,
) ([]ChatMessage, error) {
	// Шорткат SDK (см. validateResponseItem).
	if item.Type == "" && validRoles[item.Role] {
		item.Type = respTypeMessage
	}

	switch item.Type {
	case respTypeMessage:
		return convertMessageItem(item)
	case "function_call":
		return convertFunctionCallItem(item)
	case "function_call_output":
		return convertFunctionCallOutputItem(item)
	default:
		return nil, fmt.Errorf(
			"invalid input item type %q", item.Type,
		)
	}
}

func convertMessageItem(
	item responseInputItem,
) ([]ChatMessage, error) {
	text, err := extractItemText(item.Content)
	if err != nil {
		return nil, err
	}

	content, _ := json.Marshal(text)

	return []ChatMessage{
		{Role: item.Role, Content: content},
	}, nil
}

func convertFunctionCallItem(
	item responseInputItem,
) ([]ChatMessage, error) {
	args := item.Arguments
	if args == "" {
		args = "{}"
	}

	toolCall := ToolCall{
		ID:   item.CallID,
		Type: responsesTypeFunction,
		Function: ToolFunction{
			Name:      item.Name,
			Arguments: args,
		},
	}

	return []ChatMessage{
		{
			Role:      "assistant",
			Content:   json.RawMessage("null"),
			ToolCalls: []ToolCall{toolCall},
		},
	}, nil
}

func convertFunctionCallOutputItem(
	item responseInputItem,
) ([]ChatMessage, error) {
	output := string(item.Output)
	if len(item.Output) == 0 {
		output = ""
	} else {
		var str string
		if err := json.Unmarshal(item.Output, &str); err == nil {
			output = str
		}
	}

	content, _ := json.Marshal(output)

	return []ChatMessage{
		{
			Role:       responsesRoleTool,
			Content:    content,
			ToolCallID: item.CallID,
		},
	}, nil
}

// extractItemText извлекает текст из content элемента message:
// content может быть строкой или массивом parts
// (input_text/output_text/text).
func extractItemText(
	raw json.RawMessage,
) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}

	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return single, nil
	}

	var parts []responseTextPart
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", fmt.Errorf(
			"invalid message content: %w", err,
		)
	}

	var result string

	for _, p := range parts {
		if p.Type == "input_text" || p.Type == "output_text" ||
			p.Type == "text" {
			result += p.Text
		}
	}

	return result, nil
}

// respTypeMessage — тип input-элемента message.
const respTypeMessage = "message"

// Имена параметров ошибок валидации Responses API.
const (
	respParamModel = "model"
	respParamInput = "input"
)

// Константы роли/типа в input-конвертации (используются
// также в openai.go — единый источник строк).
const (
	responsesRoleUser     = "user"
	responsesRoleTool     = "tool"
	responsesTypeFunction = "function"
)

// responsesKnownFields — поля ResponsesRequest, исключаяемые
// из Extra при unmarshal (passthrough-паттерн ChatRequest).
var responsesKnownFields = map[string]bool{
	"model": true, "input": true, "instructions": true,
	"stream": true, "max_output_tokens": true, "tools": true,
	"tool_choice": true, "temperature": true, "top_p": true,
	"parallel_tool_calls": true, "metadata": true,
	"service_tier": true, "reasoning_effort": true,
	"reasoning": true, responsesRoleUser: true,
}

// UnmarshalJSON — typed-поля + Extra (passthrough неизвестных
// полей провайдеру, без тихих потерь).
func (r *ResponsesRequest) UnmarshalJSON(
	data []byte,
) error {
	type alias ResponsesRequest

	var a alias

	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}

	*r = ResponsesRequest(a)

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil
	}

	extra := map[string]json.RawMessage{}

	for k, v := range obj {
		if !responsesKnownFields[k] {
			extra[k] = v
		}
	}

	if len(extra) > 0 {
		r.Extra = extra
	}

	return nil
}

// MarshalJSON — typed-поля + слияние Extra (typed-поля
// приоритетнее).
func (r ResponsesRequest) MarshalJSON() (
	[]byte, error,
) {
	type alias ResponsesRequest

	data, err := json.Marshal(alias(r))
	if err != nil {
		return nil, err
	}

	if len(r.Extra) == 0 {
		return data, nil
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, err
	}

	for k, v := range r.Extra {
		if _, ok := obj[k]; !ok {
			obj[k] = v
		}
	}

	return json.Marshal(obj)
}
