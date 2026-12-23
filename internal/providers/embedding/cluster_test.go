// SPDX-License-Identifier: Apache-2.0

package embedding_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
)

// AUD-39: HA-кластер embeddings — режимы, fallback, мердж.

const testEmbedModel = "bge-m3:latest"

// ollamaSrv — тестовый Ollama /api/embed.
func ollamaSrv(
	t *testing.T,
	status int,
	body string,
) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}),
	)
	t.Cleanup(srv.Close)

	return srv
}

// openaiSrv — тестовый OpenAI /v1/embeddings.
func openaiSrv(
	t *testing.T,
	status int,
	body string,
) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}),
	)
	t.Cleanup(srv.Close)

	return srv
}

// vecBody — тело ответа Ollama с векторами 1..n (dim=2).
func vecBody(prefix string, n int) string {
	items := make([]string, 0, n)

	for i := 1; i <= n; i++ {
		items = append(items, fmt.Sprintf(
			"[%s%d,0.5]", prefix, i,
		))
	}

	return fmt.Sprintf(
		`{"embeddings":[%s],"model":"%s","prompt_eval_count":%d}`,
		strings.Join(items, ","), testEmbedModel, n,
	)
}

// reqEmbed — запрос с заданным списком input.
func reqEmbed(inputs ...string) *protocol.EmbeddingsRequest {
	raw, _ := json.Marshal(inputs)

	return &protocol.EmbeddingsRequest{
		Model: testEmbedModel,
		Input: json.RawMessage(raw),
	}
}

// newCluster — кластер из двух провайдеров с одной моделью.
func newCluster(
	t *testing.T,
	mode string,
	specs ...config.EmbeddingProviderSpec,
) *embedding.Cluster {
	t.Helper()

	c, err := embedding.New(
		specs, mode, time.Duration(5)*time.Second,
	)
	if err != nil {
		t.Fatalf("cluster: %v", err)
	}

	return c
}

// TestReliabilityFailover — первый провайдер падает,
// кластер отдаёт ответ второго.
func TestReliabilityFailover(t *testing.T) {
	bad := ollamaSrv(t, http.StatusInternalServerError, `{"error":"down"}`)

	good := openaiSrv(t, http.StatusOK,
		`{"data":[{"embedding":[9.0,0.5],"index":0}],`+
			`"model":"bge-m3:latest",`+
			`"usage":{"prompt_tokens":7,"total_tokens":7}}`)

	c := newCluster(t, config.EmbeddingModeReliability,
		config.EmbeddingProviderSpec{
			Name: "a", URL: bad.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		},
		config.EmbeddingProviderSpec{
			Name: "b", URL: good.URL,
			Type:   config.EmbeddingTypeOpenAI,
			Models: []string{testEmbedModel},
		})

	resp, err := c.Embed(context.Background(), reqEmbed("x"))
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	if resp.Model != testEmbedModel || len(resp.Data) != 1 {
		t.Fatalf("resp = %+v", resp)
	}

	if resp.Usage == nil || resp.Usage.PromptTokens != 7 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

// TestQualityNoFallback — quality: primary падает → ошибка.
func TestQualityNoFallback(t *testing.T) {
	bad := ollamaSrv(t, http.StatusBadGateway, `{"error":"x"}`)

	good := openaiSrv(t, http.StatusOK,
		`{"data":[{"embedding":[1.0,0.5],"index":0}],`+
			`"model":"bge-m3:latest"}`)

	c := newCluster(t, config.EmbeddingModeQuality,
		config.EmbeddingProviderSpec{
			Name: "a", URL: bad.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		},
		config.EmbeddingProviderSpec{
			Name: "b", URL: good.URL,
			Type:   config.EmbeddingTypeOpenAI,
			Models: []string{testEmbedModel},
		})

	if _, err := c.Embed(context.Background(), reqEmbed("x")); err == nil {
		t.Fatal("quality must fail on primary error")
	}
}

// TestParallelMergeOrder — шардинг по двум провайдерам:
// порядок векторов = порядок input, usage суммируется.
func TestParallelMergeOrder(t *testing.T) {
	srvA := ollamaSrv(t, http.StatusOK, vecBody("1.", 2))
	srvB := ollamaSrv(t, http.StatusOK, vecBody("2.", 2))

	c := newCluster(t, config.EmbeddingModeParallel,
		config.EmbeddingProviderSpec{
			Name: "a", URL: srvA.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		},
		config.EmbeddingProviderSpec{
			Name: "b", URL: srvB.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		})

	resp, err := c.Embed(
		context.Background(), reqEmbed("a", "b", "c", "d"),
	)
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	if len(resp.Data) != 4 {
		t.Fatalf("data = %d", len(resp.Data))
	}

	// Шард A (индексы 0,1) → векторы [1.,..],[1.,..];
	// шард B (2,3) → [2.,..].
	first, _ := json.Marshal(resp.Data[0].Embedding)

	if !strings.Contains(string(first), "1") {
		t.Errorf("vector[0] = %s", first)
	}

	third, _ := json.Marshal(resp.Data[2].Embedding)

	if !strings.Contains(string(third), "2") {
		t.Errorf("vector[2] = %s", third)
	}

	if resp.Usage == nil || resp.Usage.TotalTokens != 4 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

// TestParallelShardFallback — шард с «плохим» input падает
// на провайдере A и повторяется на B; мердж сохраняется.
func TestParallelShardFallback(t *testing.T) {
	// A падает, если в input есть слово bad.
	srvA := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Input []string `json:"input"`
			}

			_ = json.NewDecoder(r.Body).Decode(&body)

			for _, in := range body.Input {
				if strings.Contains(in, "bad") {
					w.WriteHeader(500)
					_, _ = w.Write([]byte(`{"error":"bad shard"}`))

					return
				}
			}

			_, _ = w.Write([]byte(vecBody("1.", len(body.Input))))
		}),
	)
	t.Cleanup(srvA.Close)

	// B всегда успешен: отдаёт по числу input шарда.
	srvB := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Input []string `json:"input"`
			}

			_ = json.NewDecoder(r.Body).Decode(&body)

			_, _ = w.Write([]byte(vecBody("3.", len(body.Input))))
		}),
	)
	t.Cleanup(srvB.Close)

	c := newCluster(t, config.EmbeddingModeParallel,
		config.EmbeddingProviderSpec{
			Name: "a", URL: srvA.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		},
		config.EmbeddingProviderSpec{
			Name: "b", URL: srvB.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		})

	// 4 input → шард A: [0,1] (оба без bad), шард B: [2,3]
	// (оба с bad) → шард 2 падает на A, fallback на B.
	resp, err := c.Embed(context.Background(),
		reqEmbed("ok1", "ok2", "bad1", "bad2"))
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	if len(resp.Data) != 4 {
		t.Fatalf("data = %d", len(resp.Data))
	}

	second, _ := json.Marshal(resp.Data[2].Embedding)

	if !strings.Contains(string(second), "3") {
		t.Errorf("vector[2] (fallback) = %s", second)
	}
}

// TestParallelAllFail — все шарды упали → ошибка запроса.
func TestParallelAllFail(t *testing.T) {
	badA := ollamaSrv(t, http.StatusInternalServerError, `{"error":"a"}`)
	badB := ollamaSrv(t, http.StatusInternalServerError, `{"error":"b"}`)

	c := newCluster(t, config.EmbeddingModeParallel,
		config.EmbeddingProviderSpec{
			Name: "a", URL: badA.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		},
		config.EmbeddingProviderSpec{
			Name: "b", URL: badB.URL,
			Type:   config.EmbeddingTypeOpenAI,
			Models: []string{testEmbedModel},
		})

	_, err := c.Embed(context.Background(), reqEmbed("x", "y"))
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestNoProviderForModel — модель не найдена → sentinel.
func TestNoProviderForModel(t *testing.T) {
	srv := ollamaSrv(t, http.StatusOK, vecBody("1.", 1))

	c := newCluster(t, config.EmbeddingModeReliability,
		config.EmbeddingProviderSpec{
			Name: "a", URL: srv.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{"other-model"},
		})

	_, err := c.Embed(context.Background(), reqEmbed("x"))
	if !errors.Is(err, embedding.ErrNoProviderForModel) {
		t.Fatalf("err = %v", err)
	}
}

// TestOpenAIShuffledOrder — OpenAI-провайдер вернул data
// в перепутанном порядке → адаптер сортирует по index.
func TestOpenAIShuffledOrder(t *testing.T) {
	srv := openaiSrv(t, http.StatusOK,
		`{"data":[{"embedding":[2.0,2.0],"index":1},`+
			`{"embedding":[1.0,1.0],"index":0}],`+
			`"model":"bge-m3:latest"}`)

	c := newCluster(t, config.EmbeddingModeReliability,
		config.EmbeddingProviderSpec{
			Name: "a", URL: srv.URL,
			Type:   config.EmbeddingTypeOpenAI,
			Models: []string{testEmbedModel},
		})

	resp, err := c.Embed(context.Background(), reqEmbed("a", "b"))
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	first, _ := json.Marshal(resp.Data[0].Embedding)
	if !strings.Contains(string(first), "1") {
		t.Errorf("vector[0] = %s (want sorted by index)", first)
	}
}

// TestClusterDimensionsAndBase64 — dimensions + base64
// через кластер.
func TestClusterDimensionsAndBase64(t *testing.T) {
	srv := ollamaSrv(t, http.StatusOK,
		`{"embeddings":[[1,2,3,4]],"model":"bge-m3:latest"}`)

	c := newCluster(t, config.EmbeddingModeReliability,
		config.EmbeddingProviderSpec{
			Name: "a", URL: srv.URL,
			Type:   config.EmbeddingTypeOllama,
			Models: []string{testEmbedModel},
		})

	req := reqEmbed("x")
	req.EncodingFormat = "base64"
	dims := 2
	req.Dimensions = &dims

	resp, err := c.Embed(context.Background(), req)
	if err != nil {
		t.Fatalf("embed: %v", err)
	}

	var encoded string
	if err := json.Unmarshal(resp.Data[0].Embedding, &encoded); err != nil {
		t.Fatalf("base64 shape: %v", err)
	}

	// 2 float32 LE = 8 байт → base64 = 12 символов с padding.
	if len(encoded) != 12 {
		t.Errorf("base64 = %q (len %d)", encoded, len(encoded))
	}
}
