// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// SSE-чанки фейк-провайдера (контент-round).
const (
	mmModel = "test-model"

	mmContentChunkDelta = `{"id":"c2","object":"chat.completion.chunk",` +
		`"created":1,"model":"test-model","choices":[{"index":0,` +
		`"delta":{"role":"assistant","content":"sunny"},` +
		`"finish_reason":null}]}`

	mmContentChunkFinish = `{"id":"c2","object":"chat.completion.chunk",` +
		`"created":1,"model":"test-model","choices":[{"index":0,` +
		`"delta":{},"finish_reason":"stop"}]}`
)

// AUD-38 Phase 6: консистентность capabilities-объявлений и
// мультимодальной маршрутизации (AUD-29/30/31).

// TestMultimodalCapabilitiesConsistency — объявления
// возможностей согласованы с поведением роутера:
//
//   - heavy/litellm: vision + video (подтверждено AUD-29/31);
//   - ollama: vision best-effort (AUD-30), video — нет
//     (поэтому видео неизвестной длительности уходит на heavy).
func TestMultimodalCapabilitiesConsistency(t *testing.T) {
	srv := capabilitiesTestServer(t)

	heavyCaps := providers.CapabilitiesOf(
		srv.providers[providerHeavy],
	)
	if !heavyCaps.Vision || !heavyCaps.Video {
		t.Errorf("heavy caps: %+v", heavyCaps)
	}

	liteCaps := providers.CapabilitiesOf(
		srv.providers[providerLitellm],
	)
	if !liteCaps.Vision || !liteCaps.Video {
		t.Errorf("litellm caps: %+v", liteCaps)
	}

	ollamaCaps := providers.CapabilitiesOf(
		srv.providers[providerOllama],
	)
	if !ollamaCaps.Vision {
		t.Error("ollama vision should be declared (best-effort)")
	}

	if ollamaCaps.Video {
		t.Error("ollama video should NOT be declared")
	}

	// Роутер: видео неизвестной длительности → heavy
	// (лимит 30с гарантировать нельзя; ollama видео не умеет).
	videoRoute := srv.router.RouteWithVideo(
		providerOllama, 0, false,
	)
	if videoRoute.Provider != providerHeavy {
		t.Errorf("unknown-duration video: %s", videoRoute.Provider)
	}

	// Роутер: короткое видео на litellm → direct.
	shortVideo := srv.router.RouteWithVideo(
		providerLitellm, 10, true,
	)
	if shortVideo.Provider != providerLitellm {
		t.Errorf("short video: %s", shortVideo.Provider)
	}

	// Роутер: visions в пределах лимита на ollama → direct
	// (vision best-effort поддерживается).
	visionRoute := srv.router.RouteWithVision(providerOllama, 1024)
	if visionRoute.Provider != providerOllama {
		t.Errorf("small vision: %s", visionRoute.Provider)
	}
}

// TestMultimodalEndpointStillServed — после Phase 2-5
// мультимодальный запрос с image_url обрабатывается (сквозная
// проверка: части доходят до провайдера).
func TestMultimodalEndpointStillServed(t *testing.T) {
	prov := &capturingProvider{
		fakeStreamProvider: fakeStreamProvider{
			name:  providerLitellm,
			model: mmModel,
			events: []providers.ProviderEvent{
				{Type: providers.EventRawSSE, Raw: mmContentChunkDelta},
				{Type: providers.EventRawSSE, Raw: mmContentChunkFinish},
				{Type: providers.EventDone},
			},
		},
	}

	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLitellm: prov,
	})

	body := `{"model":"litellm","stream":true,"messages":[
		{"role":"user","content":[
			{"type":"text","text":"what is this?"},
			{"type":"image_url","image_url":{
				"url":"data:image/png;base64,QUJDRA=="}}]}]}`

	rec := postChat(t, srv, body)

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body.String())
	}

	if prov.lastReq == nil {
		t.Fatal("provider not called")
	}

	extra := string(prov.lastReq.Extra)
	for _, want := range []string{"image_url", "QUJDRA=="} {
		if !strings.Contains(extra, want) {
			t.Errorf("multimodal part lost %q: %s", want, extra)
		}
	}
}
