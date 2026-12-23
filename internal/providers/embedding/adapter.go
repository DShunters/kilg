// SPDX-License-Identifier: Apache-2.0

// Package embedding — HA-кластер embedding-провайдеров (AUD-39).
//
// Кластер обслуживает POST /v1/embeddings поверх набора
// независимых embedding-провайдеров (нативный Ollama
// /api/embed и OpenAI-совместимый /v1/embeddings) с режимами
// reliability / parallel / quality и fallback шардов. Пакет
// намеренно не изменяет существующие провайдеры: legacy-путь
// EmbedderOf(ollama) сохранён без изменений.
package embedding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// Result — нормализованный ответ embedding-провайдера:
// векторы в исходном порядке input + usage в токенах.
type Result struct {
	Vectors      [][]float64
	Model        string
	PromptTokens int
	TotalTokens  int
}

// Provider — один embedding-провайдер кластера.
type Provider interface {
	// Name — идентификатор из спецификации.
	Name() string
	// Embed выполняет запрос к провайдеру для заданного
	// списка input (порядок результата = порядок input).
	Embed(
		ctx context.Context,
		req *protocol.EmbeddingsRequest,
		inputs []string,
	) (Result, error)
}

// NewProvider строит адаптер по спецификации.
func NewProvider(spec config.EmbeddingProviderSpec) Provider {
	switch spec.Type {
	case config.EmbeddingTypeOllama:
		return &ollamaAdapter{spec: spec}
	default:
		return &openaiAdapter{spec: spec}
	}
}

// ----------------------------------------------------------------
// Ollama native /api/embed
// ----------------------------------------------------------------

// ollamaAdapter — нативный протокол Ollama /api/embed.
type ollamaAdapter struct {
	spec config.EmbeddingProviderSpec
}

// Name реализует Provider.
func (a *ollamaAdapter) Name() string { return a.spec.Name }

// Embed реализует Provider: POST {url}/api/embed.
func (a *ollamaAdapter) Embed(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
) (Result, error) {
	body := map[string]any{
		"model": req.Model,
		"input": inputs,
	}

	// Расширения Ollama (BC: additive в протоколе).
	if req.Truncate != nil {
		body["truncate"] = *req.Truncate
	}

	if req.KeepAlive != "" {
		body["keep_alive"] = req.KeepAlive
	}

	raw, err := json.Marshal(body)
	if err != nil {
		return Result{}, fmt.Errorf("marshal embed body: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		strings.TrimRight(a.spec.URL, "/")+"/api/embed",
		bytes.NewReader(raw),
	)
	if err != nil {
		return Result{}, fmt.Errorf(
			"create embed request: %w", err,
		)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	setAuth(httpReq, a.spec.APIKey)

	resp, err := sharedClient.Do(httpReq)
	if err != nil {
		return Result{}, fmt.Errorf(
			"ollama embed %s: %w", a.spec.Name, err,
		)
	}

	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return Result{}, fmt.Errorf(
			"ollama embed %s read: %w", a.spec.Name, err,
		)
	}

	if resp.StatusCode != http.StatusOK {
		return Result{}, fmt.Errorf(
			"ollama embed %s: status %d: %s",
			a.spec.Name, resp.StatusCode, snippet(data),
		)
	}

	// Структура ответа Ollama: {embeddings: [[...]],
	// model, prompt_eval_count} — отличается от OpenAI.
	var native struct {
		Embeddings      [][]float64 `json:"embeddings"`
		Model           string      `json:"model"`
		PromptEvalCount int         `json:"prompt_eval_count"`
	}

	if err := json.Unmarshal(data, &native); err != nil {
		return Result{}, fmt.Errorf(
			"ollama embed %s decode: %w", a.spec.Name, err,
		)
	}

	if len(native.Embeddings) != len(inputs) {
		return Result{}, fmt.Errorf(
			"ollama embed %s: vectors %d != input %d",
			a.spec.Name, len(native.Embeddings), len(inputs),
		)
	}

	return Result{
		Vectors:      native.Embeddings,
		Model:        native.Model,
		PromptTokens: native.PromptEvalCount,
		TotalTokens:  native.PromptEvalCount,
	}, nil
}

// ----------------------------------------------------------------
// OpenAI-compatible /v1/embeddings
// ----------------------------------------------------------------

// openaiAdapter — OpenAI-совместимый протокол /v1/embeddings.
type openaiAdapter struct {
	spec config.EmbeddingProviderSpec
}

// Name реализует Provider.
func (a *openaiAdapter) Name() string { return a.spec.Name }

// Embed реализует Provider: POST {url}/embeddings.
func (a *openaiAdapter) Embed(
	ctx context.Context,
	req *protocol.EmbeddingsRequest,
	inputs []string,
) (Result, error) {
	body := map[string]any{
		"model":           req.Model,
		"input":           inputs,
		"encoding_format": "float",
	}

	if req.Dimensions != nil {
		body["dimensions"] = *req.Dimensions
	}

	if req.User != "" {
		body["user"] = req.User
	}

	raw, err := json.Marshal(body)
	if err != nil {
		return Result{}, fmt.Errorf("marshal embed body: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		strings.TrimRight(a.spec.URL, "/")+"/embeddings",
		bytes.NewReader(raw),
	)
	if err != nil {
		return Result{}, fmt.Errorf(
			"create embed request: %w", err,
		)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	setAuth(httpReq, a.spec.APIKey)

	resp, err := sharedClient.Do(httpReq)
	if err != nil {
		return Result{}, fmt.Errorf(
			"openai embed %s: %w", a.spec.Name, err,
		)
	}

	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return Result{}, fmt.Errorf(
			"openai embed %s read: %w", a.spec.Name, err,
		)
	}

	if resp.StatusCode != http.StatusOK {
		return Result{}, fmt.Errorf(
			"openai embed %s: status %d: %s",
			a.spec.Name, resp.StatusCode, snippet(data),
		)
	}

	return parseOpenAIEmbeds(data, a.spec.Name, len(inputs))
}

// openAIEmbeds — структура ответа OpenAI /v1/embeddings.
type openAIEmbeds struct {
	Data []struct {
		Embedding []float64 `json:"embedding"`
		Index     int       `json:"index"`
	} `json:"data"`
	Model string `json:"model"`
	Usage struct {
		PromptTokens int `json:"prompt_tokens"`
		TotalTokens  int `json:"total_tokens"`
	} `json:"usage"`
}

// parseOpenAIEmbeds нормализует ответ OpenAI: порядок data
// НЕ гарантирован — сортируем по index и проверяем gaps.
func parseOpenAIEmbeds(
	data []byte,
	name string,
	want int,
) (Result, error) {
	var api openAIEmbeds

	if err := json.Unmarshal(data, &api); err != nil {
		return Result{}, fmt.Errorf(
			"openai embed %s decode: %w", name, err,
		)
	}

	if len(api.Data) != want {
		return Result{}, fmt.Errorf(
			"openai embed %s: vectors %d != input %d",
			name, len(api.Data), want,
		)
	}

	sort.Slice(api.Data, func(i, j int) bool {
		return api.Data[i].Index < api.Data[j].Index
	})

	vectors := make([][]float64, len(api.Data))

	for i, item := range api.Data {
		if item.Index != i {
			return Result{}, fmt.Errorf(
				"openai embed %s: index gap at %d", name, i,
			)
		}

		vectors[i] = item.Embedding
	}

	return Result{
		Vectors:      vectors,
		Model:        api.Model,
		PromptTokens: api.Usage.PromptTokens,
		TotalTokens:  api.Usage.TotalTokens,
	}, nil
}

// ----------------------------------------------------------------
// helpers
// ----------------------------------------------------------------

// sharedClient — общий клиент без client.Timeout (таймаут
// попытки задаётся контекстом кластера); Transport один на
// пакет для переиспользования соединений.
var sharedClient = &http.Client{
	Transport: &http.Transport{
		MaxIdleConns:        16,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	},
}

// setAuth ставит Bearer-токен, если он задан.
func setAuth(req *http.Request, key string) {
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
}

// snippet — обрезка тела ошибки для сообщений.
func snippet(data []byte) string {
	const max = 256

	s := strings.TrimSpace(string(data))
	if len(s) > max {
		return s[:max] + "..."
	}

	return s
}
