// SPDX-License-Identifier: Apache-2.0

package providers_test

import (
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/providers/heavy"
	"github.com/kafka-llm-gateway/gateway/internal/providers/litellm"
)

// AUD-38 Phase 9: Capabilities обёрток heavy/litellm
// (делегирование внутреннему OpenAIClient).
func TestWrapperCapabilities(t *testing.T) {
	cfg := config.Config{
		HeavyModel:   "deep-model",
		LiteLLMModel: "fast-model",
		HeavyBaseURL: "https://deep.llm.net/v1",
		LiteLLMURL:   "https://fast.llm.net/v1",
	}

	hc := heavy.New(cfg)

	assertWrapperCaps(t, providers.CapabilitiesOf(hc), true)
	assertWrapperCaps(
		t, providers.CapabilitiesOf(litellm.New(cfg)), false,
	)

	assertWrapperNames(t, hc, litellm.New(cfg))
}

func assertWrapperCaps(
	t *testing.T,
	caps providers.Capabilities,
	heavy bool,
) {
	t.Helper()

	if !caps.ChatCompletions || !caps.ToolCalling {
		t.Errorf("caps = %+v", caps)
	}

	if heavy && (!caps.Streaming || !caps.DeveloperRole ||
		!caps.Vision || !caps.Video) {
		t.Errorf("heavy caps = %+v", caps)
	}
}

func assertWrapperNames(
	t *testing.T,
	hc, lc interface{ Name() string },
) {
	t.Helper()

	if hc.Name() != "heavy" {
		t.Errorf("heavy name = %q", hc.Name())
	}

	if lc.Name() != "litellm" {
		t.Errorf("litellm name = %q", lc.Name())
	}
}
