// Package heavy implements the heavy LLM provider.
//
// Heavy provider используется worker'ом и отделён от HTTP Gateway.
//
// В текущем MVP worker использует non-streaming CompleteSync():
//
//	Kafka -> Worker -> Heavy -> HTTP -> JSON -> Worker -> Kafka
//
// Позже сюда можно вернуть streaming Complete(), reasoning,
// tool calls и т.д. — это не требуется для текущего этапа.
package heavy

import (
	"context"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// Client is the heavy LLM provider.
type Client struct {
	inner *providers.OpenAIClient
}

// New builds the heavy provider client.
func New(cfg config.Config) *Client {
	return &Client{
		inner: providers.NewOpenAIClient(
			providers.OpenAIConfig{
				BaseURL: cfg.HeavyBaseURL,
				Model:   cfg.HeavyModel,
				APIKey:  cfg.HeavyAPIKey,

				// TCP connect + TLS handshake.
				ConnectTimeout: 10 * time.Second,

				// В non-streaming режиме ждём HTTP response headers.
				HeaderTimeout: 60 * time.Second,

				// Оставляем для совместимости с текущим
				// OpenAIClient.
				IdleTimeout: cfg.HeavyIdle,

				// Максимальное время одной генерации.
				GenerationTimeout: cfg.HeavyTimeout,

				// AUD-38: heavy — OpenAI-совместимый
				// бэкенд (контракт deep.llm.net): роли
				// OpenAI включая developer; tools/JSON mode —
				// passthrough; vision/video подтверждены
				// (AUD-29/31), reasoning — AUD-34.
				Capabilities: providers.Capabilities{
					ChatCompletions:   true,
					Streaming:         true,
					ToolCalling:       true,
					ParallelToolCalls: true,
					Reasoning:         true,
					DeveloperRole:     true,
					Vision:            true,
					Video:             true,
					JSONMode:          true,
					UsageInStreaming:  true,
				},
			},
		),
	}
}

// Capabilities объявляет возможности провайдера (AUD-38).
func (c *Client) Capabilities() providers.Capabilities {
	return c.inner.Capabilities()
}

// Name implements providers.Provider.
func (c *Client) Name() string {
	return "heavy"
}

// Model implements providers.Provider.
func (c *Client) Model() string {
	return c.inner.Model()
}

// CompleteSync performs a non-streaming completion.
//
// Это основной метод worker'а текущего MVP.
func (c *Client) CompleteSync(
	ctx context.Context,
	req *providers.ChatRequest,
) (*protocol.ChatResponse, error) {
	return c.inner.CompleteSync(ctx, req)
}

// Complete оставляем для совместимости с существующим
// providers.Provider и Gateway.
//
// Gateway напрямую heavy worker не использует.
func (c *Client) Complete(
	ctx context.Context,
	req *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	return c.inner.Complete(ctx, req, events)
}
