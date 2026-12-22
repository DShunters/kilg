// SPDX-License-Identifier: Apache-2.0

package providers

import (
	"context"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// AUD-38 Phase 3: модель возможностей провайдеров.
//
// Принципы:
//
//  1. Не выдумывать возможности: поле false означает либо
//     проверенно-отсутствующую фичу, либо неизвестность.
//  2. Гейтинг по capabilities применяется только там, где ответ
//     известен точно (например, tools у ollama prompt-режима
//     теряются гарантированно). Для OpenAI-совместимых
//     провайдеров неизвестные возможности не блокируют
//     passthrough — решение принимает бэкенд.
//  3. Capabilities — information + маппинги; маршрутизация
//     по алиасам модели (router.Route) не меняется.

// Capabilities объявляет поддерживаемые возможности провайдера.
type Capabilities struct {
	// ChatCompletions — POST /chat/completions (OpenAI-форма).
	ChatCompletions bool

	// Streaming — SSE-стриминг ответов.
	Streaming bool

	// ToolCalling — tools/tool_choice в запросе и tool_calls в
	// ответе доходят до модели и обратно без потерь.
	ToolCalling bool

	// ParallelToolCalls — несколько tool_calls в одном ответе.
	ParallelToolCalls bool

	// Reasoning — reasoning_content/thinking в ответах.
	Reasoning bool

	// DeveloperRole — сообщения с ролью developer принимаются
	// провайдером как есть (иначе маппятся в system).
	DeveloperRole bool

	// Vision — image_url контент-части (AUD-29/30).
	Vision bool

	// Video — video_url контент-части (AUD-31).
	Video bool

	// Audio — аудио-контент/аудио-выход.
	Audio bool

	// JSONMode — response_format {"type":"json_object"}.
	JSONMode bool

	// JSONSchema — response_format {"type":"json_schema"}.
	JSONSchema bool

	// Embeddings — POST /embeddings.
	Embeddings bool

	// UsageInStreaming — usage в финальном чанке стрима
	// (stream_options.include_usage).
	UsageInStreaming bool
}

// CapabilitiesDescriber — опциональный интерфейс объявления
// возможностей. Используется через type assertion (BC: все
// существующие реализации Provider, включая тестовые фейки,
// продолжают работать; без объявления действует
// консервативный дефолт).
type CapabilitiesDescriber interface {
	Capabilities() Capabilities
}

// Embedder — опциональный интерфейс провайдеров с поддержкой
// POST /embeddings (AUD-38 Phase 5). Публичный контракт
// embeddings больше не зависит от конкретных типов провайдеров.
type Embedder interface {
	Embeddings(
		ctx context.Context,
		req *protocol.EmbeddingsRequest,
	) (*protocol.EmbeddingsResponse, error)
}

// EmbedderOf возвращает провайдера как Embedder; false — если
// провайдер не поддерживает embeddings.
func EmbedderOf(p Provider) (Embedder, bool) {
	e, ok := p.(Embedder)

	return e, ok
}

// CapabilitiesOf возвращает возможности провайдера. Если
// провайдер не объявляет CapabilitiesDescriber, возвращается
// консервативный дефолт: только chat+streaming (минимум,
// без которого провайдер useless).
func CapabilitiesOf(p Provider) Capabilities {
	if d, ok := p.(CapabilitiesDescriber); ok {
		return d.Capabilities()
	}

	return Capabilities{
		ChatCompletions: true,
		Streaming:       true,
	}
}
