package router

import (
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/config"
)

const (
	providerHeavy   = "heavy"
	providerLiteLLM = "litellm"
	providerOllama  = "ollama"
)

func cfg() config.Config {
	c := config.Default()
	c.HeavyModel = "HauhauCS/Qwen"
	c.LiteLLMModel = "gemma-4-E4B-it-GGUF"
	c.OllamaModel = "llama3.2:3b-instruct-q4_K_M"

	return c
}

func TestRouteHeavy(t *testing.T) {
	r := New(cfg())

	route := r.Route(providerHeavy)
	if route.Provider != providerHeavy || !route.Async {
		t.Errorf("route = %+v", route)
	}
	// Full model id also routes to heavy.
	route = r.Route("HauhauCS/Qwen")
	if route.Provider != providerHeavy {
		t.Errorf("full model id route = %+v", route)
	}
}

func TestRouteLiteLLM(t *testing.T) {
	r := New(cfg())

	route := r.Route(providerLiteLLM)
	if route.Provider != providerLiteLLM || route.Async {
		t.Errorf("route = %+v", route)
	}

	route = r.Route("gemma-4-E4B-it-GGUF")
	if route.Provider != providerLiteLLM {
		t.Errorf("full model id route = %+v", route)
	}
}

func TestRouteOllama(t *testing.T) {
	r := New(cfg())

	route := r.Route(providerOllama)
	if route.Provider != providerOllama || route.Async {
		t.Errorf("route = %+v", route)
	}

	route = r.Route("llama3.2:3b-instruct-q4_K_M")
	if route.Provider != providerOllama {
		t.Errorf("full model id route = %+v", route)
	}
}

func TestRouteUnknownDefaultsToHeavy(t *testing.T) {
	r := New(cfg())

	route := r.Route("some-unknown-model")
	if route.Provider != providerHeavy || !route.Async {
		t.Errorf("unknown model should default to heavy async: %+v", route)
	}
}

// TestRouteWithCapacityWithinCapacity: маршрут в пределах ёмкости
// не меняется (AUD-28).
func TestRouteWithCapacityWithinCapacity(t *testing.T) {
	c := cfg()
	r := New(c)

	if got := r.RouteWithCapacity(providerOllama, 2000); got.Provider != providerOllama {
		t.Errorf("ollama@2000 = %q, want ollama", got.Provider)
	}

	if got := r.RouteWithCapacity(providerLiteLLM, 20000); got.Provider != providerLiteLLM {
		t.Errorf("litellm@20000 = %q, want litellm", got.Provider)
	}
	// maxTokens <= 0 — passthrough (не задан).
	if got := r.RouteWithCapacity(providerOllama, 0); got.Provider != providerOllama {
		t.Errorf("ollama@0 = %q, want ollama", got.Provider)
	}

	if got := r.RouteWithCapacity(providerOllama, -5); got.Provider != providerOllama {
		t.Errorf("ollama@-5 = %q, want ollama", got.Provider)
	}
}

// TestRouteWithCapacityOverLimit: превышение ёмкости non-heavy
// маршрута перерутингает на heavy (AUD-28).
func TestRouteWithCapacityOverLimit(t *testing.T) {
	c := cfg()
	r := New(c)

	got := r.RouteWithCapacity(providerOllama, 2001)
	if got.Provider != providerHeavy || !got.Async {
		t.Errorf("ollama@2001 = %+v, want heavy async", got)
	}

	if got.Model != c.HeavyModel {
		t.Errorf("model = %q, want %q", got.Model, c.HeavyModel)
	}

	got = r.RouteWithCapacity(providerLiteLLM, 20001)
	if got.Provider != providerHeavy {
		t.Errorf("litellm@20001 = %q, want heavy", got.Provider)
	}

	// Кастомная ёмкость из конфига.
	c.OllamaMaxTokens = 100

	r = New(c)
	if got := r.RouteWithCapacity(providerOllama, 101); got.Provider != providerHeavy {
		t.Errorf("custom capacity: ollama@101 = %q, want heavy",
			got.Provider)
	}

	if got := r.RouteWithCapacity(providerOllama, 100); got.Provider != providerOllama {
		t.Errorf("custom capacity: ollama@100 = %q, want ollama",
			got.Provider)
	}
}

// TestRouteWithCapacityHeavyIsCeiling: heavy — потолок, дальнейшего
// перерутинга нет (AUD-28).
func TestRouteWithCapacityHeavyIsCeiling(t *testing.T) {
	c := cfg()
	r := New(c)

	got := r.RouteWithCapacity(providerHeavy, 100000)
	if got.Provider != providerHeavy || got.Model != c.HeavyModel {
		t.Errorf("heavy@100000 = %+v, want heavy", got)
	}
}

// TestRouteWithVision проверяет перерутинг vision-запросов
// (AUD-29): маленькая картинка — direct, большая — heavy.
func TestRouteWithVisionWithinLimit(t *testing.T) {
	c := cfg()
	c.VisionDirectMaxBytes = 1000
	r := New(c)

	// В пределах лимита — direct-маршрут сохраняется.
	if got := r.RouteWithVision(providerOllama, 999); got.Provider != providerOllama {
		t.Errorf("ollama@999 = %q, want ollama", got.Provider)
	}

	if got := r.RouteWithVision(providerLiteLLM, 1000); got.Provider != providerLiteLLM {
		t.Errorf("litellm@1000 = %q, want litellm", got.Provider)
	}
	// visionBytes <= 0 — passthrough (картинок нет).
	if got := r.RouteWithVision(providerOllama, 0); got.Provider != providerOllama {
		t.Errorf("ollama@0 = %q, want ollama", got.Provider)
	}
	// heavy — потолок.
	got := r.RouteWithVision(providerHeavy, 1<<30)
	if got.Provider != providerHeavy || got.Model != c.HeavyModel {
		t.Errorf("heavy@1G = %+v, want heavy", got)
	}
}

func TestRouteWithVisionOverLimit(t *testing.T) {
	c := cfg()
	c.VisionDirectMaxBytes = 1000
	r := New(c)

	got := r.RouteWithVision(providerOllama, 1001)
	if got.Provider != providerHeavy || !got.Async {
		t.Errorf("ollama@1001 = %+v, want heavy async", got)
	}

	if got.Model != c.HeavyModel {
		t.Errorf("model = %q, want %q", got.Model, c.HeavyModel)
	}

	got = r.RouteWithVision(providerLiteLLM, 1<<20)
	if got.Provider != providerHeavy {
		t.Errorf("litellm@1M = %q, want heavy", got.Provider)
	}

	// Лимит 0 = не ограничивать (выключенная фича, BC).
	c.VisionDirectMaxBytes = 0

	r = New(c)
	if got := r.RouteWithVision(providerOllama, 1<<30); got.Provider != providerOllama {
		t.Errorf("limit=0: ollama@1G = %q, want ollama", got.Provider)
	}
}

// TestRouteWithVideoWithinLimit проверяет: видео в пределах
// лимита сохраняется на direct-маршруте (AUD-31).
func TestRouteWithVideoWithinLimit(t *testing.T) {
	c := cfg()
	c.VideoDirectMaxSeconds = 30
	r := New(c)

	// Ровно лимит — direct.
	if got := r.RouteWithVideo(providerOllama, 30, true); got.Provider != providerOllama {
		t.Errorf("ollama@30s = %q, want ollama", got.Provider)
	}

	if got := r.RouteWithVideo(providerLiteLLM, 10, true); got.Provider != providerLiteLLM {
		t.Errorf("litellm@10s = %q, want litellm", got.Provider)
	}
	// heavy — потолок.
	got := r.RouteWithVideo(providerHeavy, 1000, true)
	if got.Provider != providerHeavy || got.Model != c.HeavyModel {
		t.Errorf("heavy@1000s = %+v, want heavy", got)
	}
}

// TestRouteWithVideoOverLimit проверяет перерутинг длинного видео
// на heavy (AUD-31).
func TestRouteWithVideoOverLimit(t *testing.T) {
	c := cfg()
	c.VideoDirectMaxSeconds = 30
	r := New(c)

	got := r.RouteWithVideo(providerLiteLLM, 30.1, true)
	if got.Provider != providerHeavy || !got.Async {
		t.Errorf("litellm@30.1s = %+v, want heavy async", got)
	}

	if got.Model != c.HeavyModel {
		t.Errorf("model = %q, want %q", got.Model, c.HeavyModel)
	}
}

// TestRouteWithVideoUnknownDuration: неизвестная длительность
// (remote URL / битый контейнер) -> heavy (AUD-31).
func TestRouteWithVideoUnknownDuration(t *testing.T) {
	c := cfg()
	c.VideoDirectMaxSeconds = 30
	r := New(c)

	got := r.RouteWithVideo(providerLiteLLM, 0, false)
	if got.Provider != providerHeavy {
		t.Errorf("litellm unknown duration = %q, want heavy",
			got.Provider)
	}

	// heavy при неизвестной длительности остаётся heavy.
	got = r.RouteWithVideo(providerHeavy, 0, false)
	if got.Provider != providerHeavy {
		t.Errorf("heavy unknown = %q, want heavy", got.Provider)
	}
}
