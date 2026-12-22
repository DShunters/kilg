// SPDX-License-Identifier: Apache-2.0

package providers

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// AUD-38 Phase 3: нормализация запросов/ответов провайдеров.

// ApplyCapabilityMapping применяет capability-маппинги к
// исходному JSON-телу запроса перед отправкой провайдеру.
//
// Маппинги (документированные, TASK §11/§6):
//
//  1. developer → system, если провайдер не поддерживает роль
//     developer (явный маппинг, НЕ в user; семантика
//     инструкций сохраняется — system-инструкции также
//     приоритетны над user);
//  2. приоритет max_completion_tokens > max_tokens (правило
//     OpenAI): при наличии обоих полей max_tokens удаляется,
//     чтобы провайдер не применил оба и не сузил лимит.
//
// Остальные поля passthrough-ятся как есть (включая неизвестные
// gateway — Extra/rawBody сохраняет их).
func ApplyCapabilityMapping(
	obj map[string]json.RawMessage,
	caps Capabilities,
) {
	if !caps.DeveloperRole {
		mapDeveloperRole(obj)
	}

	applyTokenLimitPrecedence(obj)
}

// mapDeveloperRole переписывает role "developer" → "system"
// во всех сообщениях массива messages.
func mapDeveloperRole(obj map[string]json.RawMessage) {
	raw, ok := obj["messages"]
	if !ok {
		return
	}

	var messages []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &messages); err != nil {
		// Нестандартная форма messages — не трогаем.
		return
	}

	changed := false

	for _, m := range messages {
		roleRaw, ok := m["role"]
		if !ok {
			continue
		}

		var role string
		if err := json.Unmarshal(roleRaw, &role); err != nil {
			continue
		}

		if strings.EqualFold(role, "developer") {
			m["role"] = json.RawMessage(`"system"`)
			changed = true
		}
	}

	if !changed {
		return
	}

	if data, err := json.Marshal(messages); err == nil {
		obj["messages"] = data
	}
}

// applyTokenLimitPrecedence удаляет max_tokens при наличии
// max_completion_tokens (детерминированное правило OpenAI).
func applyTokenLimitPrecedence(obj map[string]json.RawMessage) {
	if _, hasOld := obj["max_tokens"]; !hasOld {
		return
	}

	if _, hasNew := obj["max_completion_tokens"]; hasNew {
		delete(obj, "max_tokens")
	}
}

// Стандартные значения finish_reason (OpenAI).
const (
	FinishStop          = "stop"
	FinishLength        = "length"
	FinishToolCalls     = "tool_calls"
	FinishContentFilter = "content_filter"
)

// Стандартные finish_reason OpenAI.
var standardFinishReasons = map[string]bool{
	FinishStop:          true,
	FinishLength:        true,
	FinishToolCalls:     true,
	FinishContentFilter: true,
}

// Варианты finish_reason провайдеров → значения OpenAI.
// Неизвестные значения сохраняются как есть (TASK §12: не
// подменять всё неизвестное на stop).
var finishReasonAliases = map[string]string{
	"max_tokens":    FinishLength,
	"eos":           FinishStop,
	"end_of_turn":   FinishStop,      // gemma иподобные
	"function_call": FinishToolCalls, // устаревшая форма OpenAI
}

// NormalizeFinishReason нормализует provider-specific
// finish_reason к стандартным значениям OpenAI; неизвестные
// значения возвращаются без изменений.
func NormalizeFinishReason(reason string) string {
	if standardFinishReasons[reason] {
		return reason
	}

	if mapped, ok := finishReasonAliases[reason]; ok {
		return mapped
	}

	return reason
}

// ProviderError — структурированная ошибка upstream-провайдера
// (AUD-38: маппинг в публичный OpenAI-контракт ошибок).
type ProviderError struct {
	// StatusCode — HTTP-статус upstream-ответа.
	StatusCode int

	// Body — разобранные поля ошибки (message/type/code/param),
	// если upstream вернул OpenAI-форму {"error":{...}}; иначе
	// message = текст тела (обрезанный), type по статусу.
	Body protocol.ErrorBody

	// RetryAfter — заголовок Retry-After upstream (0 если нет).
	RetryAfter time.Duration
}

// Error реализует error.
func (e *ProviderError) Error() string {
	return e.Body.Message
}

// IsRetryableErr сообщает, является ли ошибка временной (5xx,
// timeout). 4xx — нет (ErrNonRetryable-семантика сохранена).
func (e *ProviderError) IsRetryableErr() bool {
	return e.StatusCode >= 500
}
