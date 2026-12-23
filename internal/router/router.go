// Package router selects the provider for an incoming chat request.
//
// MVP policy (deterministic):
//   - model == "heavy" (or the configured heavy model id) -> heavy (Kafka + worker)
//   - model == "litellm" (or the configured LiteLLM model id) -> litellm (direct)
//   - model == "ollama" (or the configured Ollama model id) -> ollama (direct)
//   - unknown model -> heavy (safest default: durable execution)
package router

import (
	"strings"

	"github.com/kafka-llm-gateway/gateway/internal/config"
)

// Route is the routing decision for one request.
type Route struct {
	Provider string // "heavy" | "litellm" | "ollama"
	Model    string // concrete upstream model id
	Async    bool   // true when the request goes through the Kafka job queue
}

// Router resolves model names to providers.
type Router struct {
	cfg config.Config
}

// New builds a router.
func New(cfg config.Config) *Router {
	return &Router{cfg: cfg}
}

// Route resolves the provider for a model name.
func (r *Router) Route(model string) Route {
	m := strings.ToLower(strings.TrimSpace(model))
	switch m {
	case "heavy", "":
		if m == "" {
			m = "heavy"
		}

		return Route{Provider: "heavy", Model: r.cfg.HeavyModel, Async: true}
	case r.cfg.HeavyModel, strings.ToLower(r.cfg.HeavyModel):
		return Route{Provider: "heavy", Model: r.cfg.HeavyModel, Async: true}
	case "litellm":
		return Route{Provider: "litellm", Model: r.cfg.LiteLLMModel, Async: false}
	case r.cfg.LiteLLMModel, strings.ToLower(r.cfg.LiteLLMModel):
		return Route{Provider: "litellm", Model: r.cfg.LiteLLMModel, Async: false}
	case "ollama":
		return Route{Provider: "ollama", Model: r.cfg.OllamaModel, Async: false}
	case r.cfg.OllamaModel, strings.ToLower(r.cfg.OllamaModel):
		return Route{Provider: "ollama", Model: r.cfg.OllamaModel, Async: false}
	default:
		// Unknown model: run durably on the heavy worker.
		return Route{Provider: "heavy", Model: model, Async: true}
	}
}

// RouteWithCapacity resolves routing accounting for the requested
// max_tokens and the configured capacity of each provider (AUD-28).
//
// Правила:
//
//   - maxTokens <= 0 (не задан) — чистый Route(model);
//   - maxTokens в пределах ёмкости маршрута — маршрут не меняется
//     (явный выбор модели пользователя уважается);
//   - maxTokens превышает ёмкость non-heavy маршрута — перерутинг
//     на heavy с активной heavy моделью (heavy — самый ёмкий и
//     durable путь);
//   - heavy — потолок: ёмкость heavy не ограничивает запрос дальше
//     (решение об обрезке остаётся за upstream).
//
// Существующий Route(model) не изменён (обратная совместимость).
func (r *Router) RouteWithCapacity(model string, maxTokens int) Route {
	route := r.Route(model)

	if maxTokens <= 0 || route.Provider == "heavy" {
		return route
	}

	if maxTokens <= r.Capacity(route.Provider) {
		return route
	}

	return Route{
		Provider: "heavy",
		Model:    r.cfg.HeavyModel,
		Async:    true,
	}
}

// RouteWithVision resolves routing accounting for the size of image
// data in a multimodal request (AUD-29).
//
// Правила:
//
//   - visionBytes <= 0 (картинок нет) — чистый Route(model);
//   - visionBytes в пределах VISION_DIRECT_MAX_BYTES — direct-
//     маршрут сохраняется (небольшие картинки проксируются
//     модели image-to-text напрямую);
//   - превышение лимита на non-heavy маршруте — перерутинг на
//     heavy (durable-путь через Kafka);
//   - лимит 0 — фича выключена ( BC);
//   - heavy — потолок.
//
// Существующий Route(model) не изменён (обратная совместимость).
func (r *Router) RouteWithVision(model string, visionBytes int) Route {
	route := r.Route(model)

	if visionBytes <= 0 || route.Provider == "heavy" {
		return route
	}

	limit := r.cfg.VisionDirectMaxBytes

	if limit <= 0 || visionBytes <= limit {
		return route
	}

	return Route{
		Provider: "heavy",
		Model:    r.cfg.HeavyModel,
		Async:    true,
	}
}

// RouteWithVideo resolves routing accounting for video duration
// (AUD-31).
//
// Правила:
//
//   - длительность известна и ≤ VIDEO_DIRECT_MAX_SECONDS —
//     direct-маршрут сохраняется (короткое видео проксируется
//     видео-совместимой direct-модели, например LiteLLM);
//   - длительность превышает лимит — перерутинг на heavy
//     (durable-путь через Kafka);
//   - длительность неизвестна (удалённый URL или нераспознанный
//     контейнер) — heavy: лимит 30с гарантировать нельзя;
//   - heavy — потолок.
//
// Существующий Route(model) не изменён (обратная совместимость).
func (r *Router) RouteWithVideo(
	model string,
	seconds float64,
	durationKnown bool,
) Route {
	route := r.Route(model)

	if route.Provider == "heavy" {
		return route
	}

	if !durationKnown ||
		seconds > r.cfg.VideoDirectMaxSeconds {
		return Route{
			Provider: "heavy",
			Model:    r.cfg.HeavyModel,
			Async:    true,
		}
	}

	return route
}

// Capacity returns the configured max_tokens capacity of a provider.
//
// Значения по умолчанию: ollama 2000, litellm 20000, heavy 32000.
// Неизвестный провайдер считается без ограничений (ёмкость 0 =
// не ограничивать).
func (r *Router) Capacity(provider string) int {
	switch provider {
	case "ollama":
		return r.cfg.OllamaMaxTokens
	case "litellm":
		return r.cfg.LiteLLMMaxTokens
	case "heavy":
		return r.cfg.HeavyMaxTokens
	default:
		return 0
	}
}

// Models lists the model ids exposed by /v1/models.
func (r *Router) Models() []string {
	return []string{
		"heavy",
		r.cfg.HeavyModel,
		"litellm",
		r.cfg.LiteLLMModel,
		"ollama",
		r.cfg.OllamaModel,
	}
}
