// SPDX-License-Identifier: Apache-2.0

package embedding_test

// coverage_test.go — ветки ошибок адаптеров embeddings и
// валидации кластера (AUD-39).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
)

func ollamaSpec(url string) config.EmbeddingProviderSpec {
	return config.EmbeddingProviderSpec{
		Name:   "ollama-1",
		URL:    url,
		Type:   config.EmbeddingTypeOllama,
		Models: []string{"bge-m3:latest"},
	}
}

func openaiSpec(url string) config.EmbeddingProviderSpec {
	return config.EmbeddingProviderSpec{
		Name:   "openai-1",
		URL:    url,
		Type:   config.EmbeddingTypeOpenAI,
		Models: []string{"bge-m3:latest"},
	}
}

// captureSrv — сервер, запоминающий тело и заголовки запроса.
func captureSrv(
	t *testing.T,
	status int,
	body string,
) (*httptest.Server, *map[string]any, *string) {
	t.Helper()

	var captured map[string]any

	var auth string

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&captured)

			auth = r.Header.Get("Authorization")

			w.WriteHeader(status)

			_, _ = w.Write([]byte(body))
		}),
	)
	t.Cleanup(srv.Close)

	return srv, &captured, &auth
}

func TestAdapterNames(t *testing.T) {
	ollama := embedding.NewProvider(ollamaSpec("http://ollama.llm.net"))
	if ollama.Name() != "ollama-1" {
		t.Errorf("ollama name = %q", ollama.Name())
	}

	openai := embedding.NewProvider(openaiSpec("http://fast.llm.net/v1"))
	if openai.Name() != "openai-1" {
		t.Errorf("openai name = %q", openai.Name())
	}
}

func TestOllamaAdapterExtensionsAndAuth(t *testing.T) {
	srv, captured, auth := captureSrv(t, http.StatusOK,
		vecBody("0.", 1))

	spec := ollamaSpec(srv.URL)
	spec.APIKey = "ollama-key"

	provider := embedding.NewProvider(spec)

	truncate := true
	req := reqEmbed("текст")
	req.Truncate = &truncate
	req.KeepAlive = "5m"

	res, err := provider.Embed(context.Background(), req, []string{"текст"})
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	if len(res.Vectors) != 1 {
		t.Fatalf("vectors = %+v", res.Vectors)
	}

	if (*captured)["truncate"] != true {
		t.Errorf("truncate не передан: %v", *captured)
	}

	if (*captured)["keep_alive"] != "5m" {
		t.Errorf("keep_alive не передан: %v", *captured)
	}

	if *auth != "Bearer ollama-key" {
		t.Errorf("auth = %q", *auth)
	}
}

func TestOllamaAdapterRequestErrors(t *testing.T) {
	ctx := context.Background()
	inputs := []string{"a", "b"}

	// Битый URL.
	provider := embedding.NewProvider(ollamaSpec("://bad"))
	if _, err := provider.Embed(ctx, reqEmbed("a"), inputs); err == nil ||
		!strings.Contains(err.Error(), "create embed request") {
		t.Errorf("битый URL: err = %v", err)
	}

	// Несуществующий адрес.
	provider = embedding.NewProvider(ollamaSpec("http://127.0.0.1:1"))

	if _, err := provider.Embed(ctx, reqEmbed("a"), inputs); err == nil ||
		!strings.Contains(err.Error(), "ollama embed") {
		t.Errorf("do-ошибка: err = %v", err)
	}
}

func TestOllamaAdapterResponseErrors(t *testing.T) {
	ctx := context.Background()
	inputs := []string{"a", "b"}

	// Битый JSON в ответе.
	srv := ollamaSrv(t, http.StatusOK, "{oops")
	provider := embedding.NewProvider(ollamaSpec(srv.URL))

	if _, err := provider.Embed(ctx, reqEmbed("a"), inputs[:1]); err == nil ||
		!strings.Contains(err.Error(), "decode") {
		t.Errorf("decode: err = %v", err)
	}

	// Несовпадение числа векторов и input.
	srv = ollamaSrv(t, http.StatusOK, vecBody("0.", 1))
	provider = embedding.NewProvider(ollamaSpec(srv.URL))

	if _, err := provider.Embed(ctx, reqEmbed("a", "b"), inputs); err == nil ||
		!strings.Contains(err.Error(), "vectors 1 != input 2") {
		t.Errorf("mismatch: err = %v", err)
	}

	// Статусная ошибка с длинным телом: snippet обрезается.
	long := strings.Repeat("x", 300)
	srv = ollamaSrv(t, http.StatusBadGateway, long)
	provider = embedding.NewProvider(ollamaSpec(srv.URL))

	_, err := provider.Embed(ctx, reqEmbed("a"), inputs[:1])
	if err == nil ||
		!strings.Contains(err.Error(), "status 502") ||
		!strings.HasSuffix(strings.TrimSpace(err.Error()), "...") {
		t.Errorf("status/snippet: err = %v", err)
	}
}

func TestOpenAIAdapterDimensionsUserAndAuth(t *testing.T) {
	srv, captured, auth := captureSrv(t, http.StatusOK,
		`{"data":[{"embedding":[1.0,2.0],"index":0}],`+
			`"model":"bge-m3:latest","usage":{"prompt_tokens":4,"total_tokens":4}}`)

	spec := openaiSpec(srv.URL)
	spec.APIKey = "openai-key"

	provider := embedding.NewProvider(spec)

	dims := 2
	req := reqEmbed("текст")
	req.Dimensions = &dims
	req.User = "user-1"

	res, err := provider.Embed(context.Background(), req, []string{"текст"})
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	if len(res.Vectors) != 1 || res.PromptTokens != 4 {
		t.Errorf("res = %+v", res)
	}

	if (*captured)["dimensions"] != float64(2) {
		t.Errorf("dimensions не передан: %v", *captured)
	}

	if (*captured)["user"] != "user-1" {
		t.Errorf("user не передан: %v", *captured)
	}

	if *auth != "Bearer openai-key" {
		t.Errorf("auth = %q", *auth)
	}
}

func TestOpenAIAdapterErrorBranches(t *testing.T) {
	ctx := context.Background()
	inputs := []string{"a"}

	// Битый URL.
	provider := embedding.NewProvider(openaiSpec("://bad"))
	if _, err := provider.Embed(ctx, reqEmbed("a"), inputs); err == nil ||
		!strings.Contains(err.Error(), "create embed request") {
		t.Errorf("битый URL: err = %v", err)
	}

	// Несуществующий адрес.
	provider = embedding.NewProvider(openaiSpec("http://127.0.0.1:1"))
	if _, err := provider.Embed(ctx, reqEmbed("a"), inputs); err == nil ||
		!strings.Contains(err.Error(), "openai embed") {
		t.Errorf("do-ошибка: err = %v", err)
	}

	// Битый JSON в ответе.
	srv := openaiSrv(t, http.StatusOK, "{oops")
	provider = embedding.NewProvider(openaiSpec(srv.URL))

	if _, err := provider.Embed(ctx, reqEmbed("a"), inputs); err == nil ||
		!strings.Contains(err.Error(), "decode") {
		t.Errorf("decode: err = %v", err)
	}

	// Gap в index: [0, 2] при запрошенных двух векторах.
	srv = openaiSrv(t, http.StatusOK,
		`{"data":[{"embedding":[1.0],"index":0},`+
			`{"embedding":[2.0],"index":2}],"model":"m"}`)
	provider = embedding.NewProvider(openaiSpec(srv.URL))

	if _, err := provider.Embed(ctx, reqEmbed("a", "b"),
		[]string{"a", "b"}); err == nil ||
		!strings.Contains(err.Error(), "index gap at 1") {
		t.Errorf("gap: err = %v", err)
	}
}

// ---- кластер: валидация и Branches ----

func TestNewClusterValidation(t *testing.T) {
	if _, err := embedding.New(nil, config.EmbeddingModeReliability, time.Second); err == nil {
		t.Error("пустой кластер: ошибка не возвращена")
	}

	specs := []config.EmbeddingProviderSpec{ollamaSpec("http://ollama.llm.net")}

	if _, err := embedding.New(specs, "turbo", time.Second); err == nil {
		t.Error("неизвестный режим: ошибка не возвращена")
	}

	// Нулевой таймаут заменяется дефолтным.
	c, err := embedding.New(specs, config.EmbeddingModeQuality, 0)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}

	if c.Mode() != config.EmbeddingModeQuality {
		t.Errorf("mode = %q", c.Mode())
	}
}

func TestClusterEmbedBadInputs(t *testing.T) {
	c := newCluster(t, config.EmbeddingModeReliability,
		ollamaSpec("http://ollama.llm.net"))

	req := &protocol.EmbeddingsRequest{
		Model: testEmbedModel,
		Input: json.RawMessage(`[1,2,3]`),
	}

	if _, err := c.Embed(context.Background(), req); err == nil {
		t.Error("битый input: ошибка не возвращена")
	}
}

func TestParallelSingleCandidateDirect(t *testing.T) {
	// Параллельный режим, но модель обслуживает один провайдер:
	// диспетчер идёт напрямую в attempt (шардинг не нужен).
	good := openaiSrv(t, http.StatusOK,
		`{"data":[{"embedding":[1.0],"index":0}],"model":"bge-m3:latest"}`)

	other := ollamaSrv(t, http.StatusInternalServerError, `{"error":"down"}`)

	// Второй провайдер другую модель не обслуживает: кандидат
	// ровно один -> параллельный режим не шардит.
	otherSpec := ollamaSpec(other.URL)
	otherSpec.Models = []string{"mxbai-embed-large"}

	c := newCluster(t, config.EmbeddingModeParallel,
		openaiSpec(good.URL), otherSpec)

	req := reqEmbed("текст")

	resp, err := c.Embed(context.Background(), req)
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	if len(resp.Data) != 1 {
		t.Errorf("data = %+v", resp.Data)
	}
}

func TestFailoverAllProvidersFailed(t *testing.T) {
	bad1 := ollamaSrv(t, http.StatusInternalServerError, `{"error":"one"}`)
	bad2 := ollamaSrv(t, http.StatusServiceUnavailable, `{"error":"two"}`)

	c := newCluster(t, config.EmbeddingModeReliability,
		ollamaSpec(bad1.URL), ollamaSpec(bad2.URL))

	_, err := c.Embed(context.Background(), reqEmbed("текст"))
	if err == nil ||
		!strings.Contains(err.Error(), "all embedding providers failed") {
		t.Errorf("err = %v", err)
	}
}

func TestAttemptProviderTimeoutOverride(t *testing.T) {
	srv := ollamaSrv(t, http.StatusOK, vecBody("0.", 1))

	spec := ollamaSpec(srv.URL)
	spec.TimeoutSec = 5

	c := newCluster(t, config.EmbeddingModeReliability, spec)

	if _, err := c.Embed(context.Background(), reqEmbed("текст")); err != nil {
		t.Fatalf("embed: %v", err)
	}
}
