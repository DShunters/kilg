// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
)

// AUD-38: структурная валидация запросов OpenAI-совместимого API.
//
// Проверяется протокольная структура (роли, формы tool_choice,
// диапазоны общих параметров). Провайдер-специфичные ограничения
// (какие уровни reasoning принимает конкретная модель) — задача
// capability-маппинга адаптеров, а не этого слоя.

var errInvalidEmbeddingInput = errors.New(
	"input must be a string or array of strings",
)

// Допустимые роли сообщений (OpenAI + developer + tool).
var validRoles = map[string]bool{
	"system": true, "developer": true, "user": true,
	"assistant": true, "tool": true,
}

// Допустимые уровни reasoning_effort (объединение наборов
// OpenAI и провайдеров; фактическая поддержка — у адаптеров).
var validReasoningEfforts = map[string]bool{
	"none": true, "minimal": true, "low": true, "medium": true,
	"high": true, "max": true, "xhigh": true,
}

// Допустимые encoding_format embeddings.
var validEncodingFormats = map[string]bool{
	"float": true, "float32": true, "base64": true,
}

// ValidateChatRequest выполняет структурную валидацию запроса.
// Возвращает nil, если запрос корректен; иначе — ErrorBody с
// param/code для публичного ответа ошибки.
func ValidateChatRequest(req *ChatRequest) *ErrorBody {
	if len(req.Messages) == 0 {
		return NewErrorBody(
			"messages is required", ErrTypeInvalidRequest,
		).WithParam("messages")
	}

	for i := range req.Messages {
		if body := validateMessage(&req.Messages[i], i); body != nil {
			return body
		}
	}

	if body := validateTools(req.Tools); body != nil {
		return body
	}

	if len(req.ToolChoice) > 0 {
		if body := validateToolChoice(req.ToolChoice); body != nil {
			return body
		}
	}

	if body := validateNumericRanges(req); body != nil {
		return body
	}

	if req.ReasoningEffort != "" &&
		!validReasoningEfforts[req.ReasoningEffort] {
		return NewErrorBody(
			fmt.Sprintf(
				"invalid reasoning_effort %q: must be one of "+
					"none, minimal, low, medium, high, max, xhigh",
				req.ReasoningEffort,
			),
			ErrTypeInvalidRequest,
		).WithParam("reasoning_effort")
	}

	return nil
}

// inRange — значение задано и лежит в [lo, hi].
func inRange(v *float64, lo, hi float64) bool {
	return v != nil && *v >= lo && *v <= hi
}

// validateNumericRanges — проверка числовых параметров запроса.
func validateNumericRanges(req *ChatRequest) *ErrorBody {
	if body := validateTokenLimits(req); body != nil {
		return body
	}

	if !inRange(req.Temperature, 0, 2) && req.Temperature != nil {
		return NewErrorBody(
			"temperature must be in [0, 2]", ErrTypeInvalidRequest,
		).WithParam("temperature")
	}

	if req.TopP != nil && !inRange(req.TopP, 0, 1) {
		return NewErrorBody(
			"top_p must be in [0, 1]", ErrTypeInvalidRequest,
		).WithParam("top_p")
	}

	if req.PresencePenalty != nil &&
		!inRange(req.PresencePenalty, -2, 2) {
		return NewErrorBody(
			"presence_penalty must be in [-2, 2]",
			ErrTypeInvalidRequest,
		).WithParam("presence_penalty")
	}

	if req.FrequencyPenalty != nil &&
		!inRange(req.FrequencyPenalty, -2, 2) {
		return NewErrorBody(
			"frequency_penalty must be in [-2, 2]",
			ErrTypeInvalidRequest,
		).WithParam("frequency_penalty")
	}

	return validateLogitBias(req.LogitBias)
}

// validateTokenLimits — n и лимиты completion-токенов.
func validateTokenLimits(req *ChatRequest) *ErrorBody {
	if req.N != nil && *req.N < 1 {
		return NewErrorBody(
			"n must be >= 1", ErrTypeInvalidRequest,
		).WithParam("n")
	}

	if req.MaxTokens != nil && *req.MaxTokens < 1 {
		return NewErrorBody(
			"max_tokens must be >= 1", ErrTypeInvalidRequest,
		).WithParam("max_tokens")
	}

	if req.MaxCompletionTokens != nil &&
		*req.MaxCompletionTokens < 1 {
		return NewErrorBody(
			"max_completion_tokens must be >= 1",
			ErrTypeInvalidRequest,
		).WithParam("max_completion_tokens")
	}

	return nil
}

// validateLogitBias — значения logit_bias в [-100, 100].
func validateLogitBias(bias map[string]float64) *ErrorBody {
	for tok, b := range bias {
		if b < -100 || b > 100 {
			return NewErrorBody(
				fmt.Sprintf(
					"logit_bias[%s] must be in [-100, 100]", tok,
				),
				ErrTypeInvalidRequest,
			).WithParam("logit_bias")
		}
	}

	return nil
}

// validateTools — проверка массива tools.
func validateTools(tools []ToolDefinition) *ErrorBody {
	for i := range tools {
		if body := validateToolDef(&tools[i], i); body != nil {
			return body
		}
	}

	return nil
}

func validateMessage(m *ChatMessage, i int) *ErrorBody {
	if !validRoles[m.Role] {
		return NewErrorBody(
			fmt.Sprintf(
				"invalid role %q at messages[%d]: must be one of "+
					"system, developer, user, assistant, tool",
				m.Role, i,
			),
			ErrTypeInvalidRequest,
		).WithParam(fmt.Sprintf("messages[%d].role", i))
	}

	if m.Role == "tool" && m.ToolCallID == "" {
		return NewErrorBody(
			"tool message requires tool_call_id",
			ErrTypeInvalidRequest,
		).WithParam(fmt.Sprintf("messages[%d].tool_call_id", i))
	}

	return nil
}

func validateToolDef(t *ToolDefinition, i int) *ErrorBody {
	// AUD-38: type обязателен и принимает только "function"
	// (контракт OpenAI tools[]).
	if t.Type != "function" {
		return NewErrorBody(
			fmt.Sprintf(
				"invalid tools[%d].type %q: only \"function\" "+
					"is supported (required)", i, t.Type,
			),
			ErrTypeInvalidRequest,
		).WithParam(fmt.Sprintf("tools[%d].type", i)).
			WithCode(CodeToolInvalid)
	}

	if t.Function.Name == "" {
		return NewErrorBody(
			fmt.Sprintf("tools[%d].function.name is required", i),
			ErrTypeInvalidRequest,
		).WithParam(fmt.Sprintf("tools[%d].function.name", i)).
			WithCode(CodeToolInvalid)
	}

	return nil
}

// validateToolChoice проверяет обе формы tool_choice: строку
// ("none"|"auto"|"required") и объект function-выбора.
func validateToolChoice(raw json.RawMessage) *ErrorBody {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch s {
		case "none", "auto", "required":
			return nil
		}

		return NewErrorBody(
			fmt.Sprintf(
				"invalid tool_choice %q: must be one of "+
					"none, auto, required or a function object",
				s,
			),
			ErrTypeInvalidRequest,
		).WithParam("tool_choice")
	}

	var obj struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}

	if err := json.Unmarshal(raw, &obj); err != nil {
		return NewErrorBody(
			"tool_choice must be a string or an object",
			ErrTypeInvalidRequest,
		).WithParam("tool_choice")
	}

	if obj.Type != "function" {
		return NewErrorBody(
			fmt.Sprintf(
				"invalid tool_choice.type %q: only \"function\" "+
					"is supported", obj.Type,
			),
			ErrTypeInvalidRequest,
		).WithParam("tool_choice.type")
	}

	if obj.Function.Name == "" {
		return NewErrorBody(
			"tool_choice.function.name is required",
			ErrTypeInvalidRequest,
		).WithParam("tool_choice.function.name")
	}

	return nil
}

// ValidateEmbeddingsRequest валидирует embeddings-запрос.
func ValidateEmbeddingsRequest(req *EmbeddingsRequest) *ErrorBody {
	if req.Model == "" {
		return NewErrorBody(
			"model is required", ErrTypeInvalidRequest,
		).WithParam("model")
	}

	inputs, err := req.Inputs()
	if err != nil {
		return NewErrorBody(
			err.Error(), ErrTypeInvalidRequest,
		).WithParam("input")
	}

	if len(inputs) == 0 {
		return NewErrorBody(
			"input is required", ErrTypeInvalidRequest,
		).WithParam("input")
	}

	if req.EncodingFormat != "" &&
		!validEncodingFormats[req.EncodingFormat] {
		return NewErrorBody(
			fmt.Sprintf(
				"invalid encoding_format %q: must be one of "+
					"float, float32, base64", req.EncodingFormat,
			),
			ErrTypeInvalidRequest,
		).WithParam("encoding_format")
	}

	if req.Dimensions != nil && *req.Dimensions < 1 {
		return NewErrorBody(
			"dimensions must be >= 1", ErrTypeInvalidRequest,
		).WithParam("dimensions")
	}

	return nil
}

// EffectiveMaxTokens — детерминированное правило приоритета
// (OpenAI): max_completion_tokens приоритетнее max_tokens.
// Возвращает nil, если ни одно поле не задано.
func EffectiveMaxTokens(req *ChatRequest) *int {
	if req.MaxCompletionTokens != nil {
		return req.MaxCompletionTokens
	}

	return req.MaxTokens
}
