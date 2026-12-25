package router

// coverage_test.go — покрытие Capacity (ветка неизвестного
// провайдера) и Models (/v1/models).

import (
	"slices"
	"testing"
)

func TestCapacityKnownProviders(t *testing.T) {
	r := New(cfg())

	cases := map[string]int{
		providerHeavy:   r.cfg.HeavyMaxTokens,
		providerLiteLLM: r.cfg.LiteLLMMaxTokens,
		providerOllama:  r.cfg.OllamaMaxTokens,
	}

	for provider, want := range cases {
		if got := r.Capacity(provider); got != want {
			t.Errorf("Capacity(%q) = %d, want %d", provider, got, want)
		}
	}
}

func TestCapacityUnknownProviderUnlimited(t *testing.T) {
	r := New(cfg())

	// Неизвестный провайдер: 0 = без ограничений.
	if got := r.Capacity("mystery"); got != 0 {
		t.Errorf("Capacity(unknown) = %d, want 0", got)
	}
}

func TestModelsExposesProviderAliases(t *testing.T) {
	r := New(cfg())

	got := r.Models()
	want := []string{
		"heavy",
		r.cfg.HeavyModel,
		"litellm",
		r.cfg.LiteLLMModel,
		"ollama",
		r.cfg.OllamaModel,
	}

	if !slices.Equal(got, want) {
		t.Errorf("Models() = %v, want %v", got, want)
	}
}
