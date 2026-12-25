package ollama

// coverage_test.go — ветки ошибок generate/embed потоков,
// generic-контракт Embeddings (AUD-38 Phase 5).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// Тестовые модели и роль (goconst).
const (
	covEmbedModel = "nomic-embed-text"
	covEmbedFull  = "nomic-embed-text:latest"
	covUserRole   = "user"
)

func chatReq(stream bool) *providers.ChatRequest {
	return &providers.ChatRequest{
		Model:  llamaModel,
		Stream: stream,
		Messages: []providers.Message{{
			Role:    covUserRole,
			Content: "привет",
		}},
	}
}

func collectEvents(
	events <-chan providers.ProviderEvent,
) []providers.ProviderEvent {
	var out []providers.ProviderEvent

	for ev := range events {
		out = append(out, ev)
	}

	return out
}

// ---- completeStreaming: ветки ошибок ----

func TestCompleteStreamingBrokenChunk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte("{\"response\":\"ok\"}\n{oops\n"))
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	err := client.Complete(context.Background(), chatReq(true), events)
	if err == nil ||
		!strings.Contains(err.Error(), "decode ollama generate chunk") {
		t.Errorf("err = %v", err)
	}

	closed := collectEvents(events)
	if len(closed) == 0 || closed[len(closed)-1].Type != providers.EventError {
		t.Errorf("events = %+v", closed)
	}
}

func TestCompleteStreamingEmptyDoneReason(t *testing.T) {
	// done без done_reason и без счётчиков: finish_reason=stop,
	// usage отсутствует.
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(
				"{\"model\":\"m\",\"response\":\"hi\",\"done\":true}\n",
			))
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	if err := client.Complete(context.Background(), chatReq(true), events); err != nil {
		t.Fatalf("complete: %v", err)
	}

	evs := collectEvents(events)

	var final string

	for _, ev := range evs {
		if ev.Type == providers.EventRawSSE {
			final = ev.Raw
		}
	}

	if !strings.Contains(final, `"finish_reason":"stop"`) {
		t.Errorf("финальный чанк = %s", final)
	}

	if strings.Contains(final, `"usage"`) {
		t.Errorf("usage не должен появляться: %s", final)
	}
}

func TestCompleteStreamingUsageFromCounts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(
				"{\"model\":\"m\",\"response\":\"hi\",\"done\":true," +
					"\"done_reason\":\"length\",\"prompt_eval_count\":3," +
					"\"eval_count\":4}\n",
			))
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	if err := client.Complete(context.Background(), chatReq(true), events); err != nil {
		t.Fatalf("complete: %v", err)
	}

	var final string

	for ev := range events {
		if ev.Type == providers.EventRawSSE {
			final = ev.Raw
		}
	}

	if !strings.Contains(final, `"prompt_tokens":3`) ||
		!strings.Contains(final, `"completion_tokens":4`) ||
		!strings.Contains(final, `"total_tokens":7`) {
		t.Errorf("usage неверен: %s", final)
	}
}

// truncatedServer рвёт соединение посреди тела: клиент получает
// ошибку чтения, отличную от io.EOF.
func truncatedServer(body string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)

			hj, ok := w.(http.Hijacker)
			if !ok {
				return
			}

			conn, _, httpErr := hj.Hijack()
			if httpErr != nil {
				return
			}

			_, _ = conn.Write([]byte(body))
			_ = conn.Close()
		},
	))
}

func TestCompleteStreamingTruncatedStream(t *testing.T) {
	// Полная строка + обрыв соединения: следующая попытка
	// чтения вернёт ошибку, отличную от io.EOF.
	srv := truncatedServer("{\"response\":\"abc\"}\n")
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	err := client.Complete(context.Background(), chatReq(true), events)
	if err == nil ||
		!strings.Contains(err.Error(), "read ollama generate stream") {
		t.Errorf("err = %v", err)
	}

	collectEvents(events)
}

func TestCompleteStreamingEOFWithoutDone(t *testing.T) {
	// Поток завершился без done-события: это не ошибка.
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte("{\"response\":\"частично\"}\n"))
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	if err := client.Complete(context.Background(), chatReq(true), events); err != nil {
		t.Fatalf("complete: %v", err)
	}

	var done bool

	for ev := range events {
		if ev.Type == providers.EventDone {
			done = true
		}
	}

	if !done {
		t.Error("EventDone не эмитирован")
	}
}

func TestCompleteStreamingAPIKeyHeader(t *testing.T) {
	var gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte("{\"done\":true}\n"))
		},
	))
	defer srv.Close()

	cfg := config.Default()
	cfg.OllamaURL = srv.URL
	cfg.OllamaModel = llamaModel
	cfg.OllamaAPIKey = "ollama-key"

	client := New(cfg)
	events := make(chan providers.ProviderEvent, 16)

	if err := client.Complete(context.Background(), chatReq(true), events); err != nil {
		t.Fatalf("complete: %v", err)
	}

	collectEvents(events)

	if gotAuth != "Bearer ollama-key" {
		t.Errorf("Authorization = %q", gotAuth)
	}
}

func TestCompleteInvalidURLAndDoError(t *testing.T) {
	for _, stream := range []bool{true, false} {
		// Битый URL -> ошибка создания запроса.
		client := testClient(t, "://bad")
		events := make(chan providers.ProviderEvent, 4)

		err := client.Complete(context.Background(), chatReq(stream), events)
		if err == nil ||
			!strings.Contains(err.Error(), "create ollama generate request") {
			t.Errorf("stream=%v: err = %v", stream, err)
		}

		collectEvents(events)

		// Несуществующий адрес -> ошибка Do-запроса.
		client = testClient(t, "http://127.0.0.1:1")
		events = make(chan providers.ProviderEvent, 4)

		err = client.Complete(context.Background(), chatReq(stream), events)
		if err == nil ||
			!strings.Contains(err.Error(), "ollama generate request") {
			t.Errorf("stream=%v: err = %v", stream, err)
		}

		collectEvents(events)
	}
}

// ---- completeNonStreaming: ветки ошибок ----

func TestCompleteNonStreamingBrokenJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{oops"))
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	err := client.Complete(context.Background(), chatReq(false), events)
	if err == nil ||
		!strings.Contains(err.Error(), "decode ollama generate response") {
		t.Errorf("err = %v", err)
	}

	collectEvents(events)
}

func TestCompleteNonStreamingEmptyDoneReason(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(
				`{"model":"m","response":"hi","done":true}`,
			))
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)
	events := make(chan providers.ProviderEvent, 16)

	if err := client.Complete(context.Background(), chatReq(false), events); err != nil {
		t.Fatalf("complete: %v", err)
	}

	var raw string

	for ev := range events {
		if ev.Type == providers.EventRawSSE {
			raw = ev.Raw
		}
	}

	if !strings.Contains(raw, `"finish_reason":"stop"`) {
		t.Errorf("ответ = %s", raw)
	}

	if strings.Contains(raw, `"usage"`) {
		t.Errorf("usage не должен появляться: %s", raw)
	}
}

// ---- хелперы ----

func TestCModelEmptyAndSet(t *testing.T) {
	if got := cModel(&providers.ChatRequest{Model: ""}); got != "" {
		t.Errorf("cModel(empty) = %q", got)
	}

	if got := cModel(&providers.ChatRequest{Model: llamaModel}); got != llamaModel {
		t.Errorf("cModel(set) = %q", got)
	}
}

func TestBuildOllamaPromptAssistantRole(t *testing.T) {
	prompt := buildOllamaPrompt([]providers.Message{
		{Role: "assistant", Content: "предыдущий ответ"},
	})

	if !strings.HasPrefix(prompt, "Assistant: предыдущий ответ") {
		t.Errorf("prompt = %q", prompt)
	}
}

// ---- embedHTTP: ветки ошибок ----

func TestEmbedHTTPBranches(t *testing.T) {
	ctx := context.Background()

	// Битый URL -> ошибка создания запроса.
	client := testClient(t, "://bad")
	if _, err := client.embedHTTP(ctx, "m", []string{"x"}); err == nil {
		t.Error("битый URL: ошибка не возвращена")
	}

	// Несуществующий адрес -> ошибка Do.
	client = testClient(t, "http://127.0.0.1:1")
	if _, err := client.embedHTTP(ctx, "m", []string{"x"}); err == nil ||
		!strings.Contains(err.Error(), "ollama embed") {
		t.Errorf("err = %v", err)
	}

	// Битый JSON в ответе.
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("{oops"))
		},
	))
	defer srv.Close()

	client = testClient(t, srv.URL)
	if _, err := client.embedHTTP(ctx, "m", []string{"x"}); err == nil ||
		!strings.Contains(err.Error(), "ollama embed decode") {
		t.Errorf("err = %v", err)
	}
}

func TestEmbedAPIKeyHeader(t *testing.T) {
	var gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte(`{"embeddings":[[1.0]],"model":"m"}`))
		},
	))
	defer srv.Close()

	cfg := config.Default()
	cfg.OllamaURL = srv.URL
	cfg.OllamaEmbedModel = "nomic-embed"
	cfg.OllamaAPIKey = "ollama-key"

	client := New(cfg)

	if _, err := client.embedHTTP(
		context.Background(), "nomic-embed", []string{"x"},
	); err != nil {
		t.Fatalf("embedHTTP: %v", err)
	}

	if gotAuth != "Bearer ollama-key" {
		t.Errorf("Authorization = %q", gotAuth)
	}
}

// ---- Embeddings: generic-контракт ----

func embedServer(t *testing.T, body string) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/embed" {
				w.WriteHeader(http.StatusNotFound)

				return
			}

			_, _ = fmt.Fprint(w, body)
		},
	))

	return srv
}

const embedBody = `{"embeddings":[[1.0,2.0,3.0],[4.0,5.0,6.0]],` +
	`"model":"nomic-embed-text","prompt_eval_count":9}`

func TestEmbeddingsNilRequest(t *testing.T) {
	client := testClient(t, "http://127.0.0.1:1")

	if _, err := client.Embeddings(context.Background(), nil); err == nil ||
		!strings.Contains(err.Error(), "nil embeddings request") {
		t.Errorf("err = %v", err)
	}
}

func TestEmbeddingsBadInput(t *testing.T) {
	client := testClient(t, "http://127.0.0.1:1")

	req := &protocol.EmbeddingsRequest{
		Model: covEmbedModel,
		Input: json.RawMessage(`[1,2,3]`),
	}

	if _, err := client.Embeddings(context.Background(), req); err == nil {
		t.Error("битый input: ошибка не возвращена")
	}
}

func TestEmbeddingsFloatFormatAndUsage(t *testing.T) {
	srv := embedServer(t, embedBody)
	defer srv.Close()

	client := testClient(t, srv.URL)

	req := &protocol.EmbeddingsRequest{
		Model: covEmbedModel,
		Input: json.RawMessage(`"текрст"`),
	}

	resp, err := client.Embeddings(context.Background(), req)
	if err != nil {
		t.Fatalf("embeddings: %v", err)
	}

	if len(resp.Data) != 2 {
		t.Fatalf("data = %+v", resp.Data)
	}

	var vec []float64
	if err := json.Unmarshal(resp.Data[0].Embedding, &vec); err != nil {
		t.Fatalf("vector: %v", err)
	}

	if len(vec) != 3 || vec[0] != 1.0 {
		t.Errorf("vec = %v", vec)
	}

	if resp.Usage == nil || resp.Usage.PromptTokens != 9 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestEmbeddingsBase64AndDimensions(t *testing.T) {
	srv := embedServer(t, embedBody)
	defer srv.Close()

	client := testClient(t, srv.URL)

	dims := 2
	req := &protocol.EmbeddingsRequest{
		Model:          "nomic-embed-text",
		Input:          json.RawMessage(`["a","b"]`),
		EncodingFormat: "base64",
		Dimensions:     &dims,
	}

	resp, err := client.Embeddings(context.Background(), req)
	if err != nil {
		t.Fatalf("embeddings: %v", err)
	}

	// base64: embedding — строка; 2 float32 (после усечения)
	// = 8 байт -> 12 символов base64.
	var encoded string
	if err := json.Unmarshal(resp.Data[0].Embedding, &encoded); err != nil {
		t.Fatalf("base64 embedding: %v", err)
	}

	if len(encoded) != 12 {
		t.Errorf("encoded = %q (len %d), want 12", encoded, len(encoded))
	}
}

func TestEmbeddingsDimensionsTruncation(t *testing.T) {
	srv := embedServer(t, embedBody)
	defer srv.Close()

	client := testClient(t, srv.URL)

	dims := 2
	req := &protocol.EmbeddingsRequest{
		Model:      "nomic-embed-text",
		Input:      json.RawMessage(`"x"`),
		Dimensions: &dims,
	}

	resp, err := client.Embeddings(context.Background(), req)
	if err != nil {
		t.Fatalf("embeddings: %v", err)
	}

	var vec []float64
	if err := json.Unmarshal(resp.Data[0].Embedding, &vec); err != nil {
		t.Fatalf("vector: %v", err)
	}

	if len(vec) != 2 || vec[0] != 1.0 || vec[1] != 2.0 {
		t.Errorf("усечение не применено: %v", vec)
	}
}

func TestEmbeddingsDefaultModel(t *testing.T) {
	var gotModel string

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any

			_ = json.NewDecoder(r.Body).Decode(&body)

			gotModel, _ = body["model"].(string)

			_, _ = fmt.Fprint(w, `{"embeddings":[[0.0]],"model":"m"}`)
		},
	))
	defer srv.Close()

	client := testClient(t, srv.URL)

	req := &protocol.EmbeddingsRequest{
		Input: json.RawMessage(`"текст"`),
	}

	if _, err := client.Embeddings(context.Background(), req); err != nil {
		t.Fatalf("embeddings: %v", err)
	}

	if gotModel != covEmbedFull {
		t.Errorf("model = %q, want default", gotModel)
	}
}

func TestEmbeddingsPropagatesHTTPErrors(t *testing.T) {
	// Статусная ошибка.
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("model loading"))
		},
	))

	client := testClient(t, srv.URL)

	req := &protocol.EmbeddingsRequest{
		Model: covEmbedModel,
		Input: json.RawMessage(`"x"`),
	}

	_, err := client.Embeddings(context.Background(), req)
	if err == nil || !strings.Contains(err.Error(), "status 503") {
		t.Errorf("err = %v", err)
	}

	srv.Close()

	// Ошибка Do.
	client = testClient(t, "http://127.0.0.1:1")

	if _, err := client.Embeddings(context.Background(), req); err == nil {
		t.Error("ошибка Do не возвращена")
	}
}
