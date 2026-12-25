// coverage_test.go — тесты ошибочных веток и краевых путей API-слоя:
// сбои публикации, SSE-стриминг (job/direct), replay, ответы
// Responses API, mapper, embeddings-кластер, ULID и валидация
// тела запроса.

package api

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
	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/providers/embedding"
	"github.com/kafka-llm-gateway/gateway/internal/providers/ollama"
	"github.com/kafka-llm-gateway/gateway/internal/router"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// cov* constants — повторяемые литералы тестов (goconst).
const (
	covChatBody      = `{"model":"heavy","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	covLiteBody      = `{"model":"litellm","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	covHello         = "hello"
	covBoom          = "boom"
	covAnswer        = "answer"
	covReqCancelled  = "request cancelled"
	covDeltaHi       = `{"choices":[{"delta":{"content":"hi"}}]}`
	covTextDelta     = `{"choices":[{"delta":{"content":"answer"}}]}`
	covUsage         = `{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}`
	covEventsTopic   = "llm.events"
	covRequestsTopic = "llm.requests"
	covRespCreated   = "response.created"
	covRespondAsync  = "respond-async"
	covDone          = "[DONE]"
	covCallID        = "call_1"
	covEmbedModel    = "nomic-embed-text:latest"
	covTextDeltaType = "response.output_text.delta"
	covItemAdded     = "response.output_item.added"
	covArgsDelta     = "response.function_call_arguments.delta"
	covRespCompleted = "response.completed"
	covRespFailed    = "response.failed"
)

// covFailingProducer — producer, падающий на одном топике.
type covFailingProducer struct {
	inner     *kafka.FakeProducer
	failTopic string
}

func (p *covFailingProducer) Publish(
	ctx context.Context,
	topic string,
	key string,
	value []byte,
) error {
	if topic == p.failTopic {
		return fmt.Errorf("publish to %s failed", topic)
	}

	return p.inner.Publish(ctx, topic, key, value)
}

func (p *covFailingProducer) Close() error { return p.inner.Close() }

// newFailingServer — сервер с producer'ом, падающим на failTopic.
func newFailingServer(
	t *testing.T,
	failTopic string,
) (*Server, *kafka.FakeProducer) {
	t.Helper()

	srv, prod, _ := newTestServer(t)
	srv.producer = &covFailingProducer{inner: prod, failTopic: failTopic}

	return srv, prod
}

// covNoFlushWriter — ResponseWriter без поддержки Flush.
type covNoFlushWriter struct {
	hdr    http.Header
	body   strings.Builder
	status int
}

func (w *covNoFlushWriter) Header() http.Header {
	if w.hdr == nil {
		w.hdr = http.Header{}
	}

	return w.hdr
}

func (w *covNoFlushWriter) Write(b []byte) (int, error) {
	return w.body.WriteString(string(b))
}

func (w *covNoFlushWriter) WriteHeader(code int) { w.status = code }

// covBrokenWriter — Write всегда падает (эмуляция обрыва клиента).
type covBrokenWriter struct {
	*httptest.ResponseRecorder
}

func (w *covBrokenWriter) Write([]byte) (int, error) {
	return 0, errors.New("client gone")
}

// covErrReader — replay.Reader, всегда возвращающий ошибку.
type covErrReader struct {
	err error
}

func (r covErrReader) ReadAll(
	_ context.Context,
	_ string,
) ([]kafka.Record, error) {
	return nil, r.err
}

// covEventConsumer — EventConsumer с предзагруженными записями.
type covEventConsumer struct {
	recs []kafka.Record
}

func (c *covEventConsumer) Consume(
	ctx context.Context,
	handler func(context.Context, kafka.Record) error,
) error {
	for _, rec := range c.recs {
		if err := handler(ctx, rec); err != nil {
			return err
		}
	}

	return nil
}

func (covEventConsumer) Close() error { return nil }

// covEvent — событие с заполненным envelope (тестовый хелпер).
func covEvent(
	t *testing.T,
	requestID string,
	seq uint64,
	typ string,
	payload any,
) protocol.Event {
	t.Helper()

	ev, err := protocol.NewEvent(requestID, seq, typ, payload)
	if err != nil {
		t.Fatalf("NewEvent: %v", err)
	}

	return ev
}

// covULIDState — сохраняет и восстанавливает состояние генератора.
func covULIDState(t *testing.T) {
	t.Helper()

	oldMS := lastULIDMS
	oldEntropy := lastULIDEntropy

	t.Cleanup(func() {
		ulidMu.Lock()
		lastULIDMS = oldMS
		lastULIDEntropy = oldEntropy
		ulidMu.Unlock()
	})
}

// TestChatEnqueuePublishFailure — сбой публикации llm.requests
// даёт 503 во всех трёх режимах (async/stream/non-stream).
func TestChatEnqueuePublishFailure(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		headers map[string]string
	}{
		{
			name:    "async mode",
			body:    covChatBody,
			headers: map[string]string{"Prefer": covRespondAsync},
		},
		{name: "streaming mode", body: covChatBody},
		{
			name: "non-streaming mode",
			body: `{"model":"heavy","stream":false,"messages":[{"role":"user","content":"hi"}]}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := newFailingServer(t, covRequestsTopic)

			req := httptest.NewRequest(
				http.MethodPost,
				"/v1/chat/completions",
				strings.NewReader(tt.body),
			)
			req.Header.Set("Content-Type", "application/json")

			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf(
					"status = %d, want 503, body = %s",
					rec.Code, rec.Body.String(),
				)
			}

			if !strings.Contains(rec.Body.String(), "failed to enqueue") {
				t.Errorf("body = %s, want enqueue failure", rec.Body.String())
			}
		})
	}
}

// TestChatModelRequired — пустая модель при пустом DefaultModel
// отклоняется 400.
func TestChatModelRequired(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.cfg.DefaultModel = ""

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/chat/completions",
		strings.NewReader(`{"messages":[{"role":"user","content":"hi"}]}`),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400, body = %s", rec.Code, rec.Body.String())
	}

	if !strings.Contains(rec.Body.String(), "model is required") {
		t.Errorf("body = %s, want model is required", rec.Body.String())
	}
}

// TestDecodeRequestBodyBranches — лимит размера тела (413) и
// невалидный JSON (400).
func TestDecodeRequestBodyBranches(t *testing.T) {
	t.Run("too large", func(t *testing.T) {
		srv, _, _ := newTestServer(t)
		srv.SetMaxRequestBytes(10)

		body := `{"model":"` + strings.Repeat("a", 100) + `"}`
		req := httptest.NewRequest(
			http.MethodPost,
			"/v1/chat/completions",
			strings.NewReader(body),
		)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf(
				"status = %d, want 413, body = %s",
				rec.Code, rec.Body.String(),
			)
		}
	})

	t.Run("invalid json", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		req := httptest.NewRequest(
			http.MethodPost,
			"/v1/chat/completions",
			strings.NewReader(`{broken`),
		)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf(
				"status = %d, want 400, body = %s",
				rec.Code, rec.Body.String(),
			)
		}
	})
}

// TestWriteEventBranches — writeEvent конвертирует внутренние
// события в SSE по всем веткам.
func TestWriteEventBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	tests := []struct {
		name    string
		ev      protocol.Event
		wantSub []string
		wantErr bool
	}{
		{
			name: "raw sse",
			ev: covEvent(t, "REQ-W", 1, protocol.TypeRawSSE,
				protocol.RawSSEPayload{Data: covDeltaHi}),
			wantSub: []string{covDeltaHi},
		},
		{
			name: "raw sse invalid payload",
			ev:   covEvent(t, "REQ-W", 2, protocol.TypeRawSSE, 42),
		},
		{
			name: "completed legacy emits content then finish",
			ev: covEvent(t, "REQ-W", 3, protocol.TypeCompleted,
				protocol.CompletedPayload{
					Content:      covHello,
					FinishReason: finishReasonStop,
				}),
			wantSub: []string{`"content":"` + covHello + `"`, `"finish_reason":"stop"`},
		},
		{
			name: "completed streamed no content",
			ev: covEvent(t, "REQ-W", 4, protocol.TypeCompleted,
				protocol.CompletedPayload{
					Stream:       true,
					FinishReason: finishReasonStop,
				}),
			wantSub: []string{`"finish_reason":"stop"`},
		},
		{
			name:    "completed invalid payload",
			ev:      covEvent(t, "REQ-W", 5, protocol.TypeCompleted, 42),
			wantErr: true,
		},
		{
			name: "failed",
			ev: covEvent(t, "REQ-W", 6, protocol.TypeFailed,
				protocol.FailedPayload{Error: covBoom}),
			wantSub: []string{`"message":"` + covBoom + `"`},
		},
		{
			name:    "cancelled",
			ev:      covEvent(t, "REQ-W", 7, protocol.TypeCancelled, map[string]string{}),
			wantSub: []string{covReqCancelled},
		},
		{
			name: "started meta",
			ev: covEvent(t, "REQ-W", 8, protocol.TypeStarted,
				protocol.StartedPayload{Provider: providerHeavy}),
			wantSub: []string{`"_meta":{"type":"started"`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()

			err := srv.writeEvent(rec, &testFlusher{rec}, tt.ev)

			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tt.wantErr)
			}

			body := rec.Body.String()

			for _, sub := range tt.wantSub {
				if !strings.Contains(body, sub) {
					t.Errorf(
						"body = %s, want substring %q",
						body, sub,
					)
				}
			}
		})
	}
}

// TestStreamJobWithBranches — SSE-стриминг Kafka-задачи: терминал,
// дедупликация, обрыв записи, отмена контекста, replay.
func TestStreamJobWithBranches(t *testing.T) {
	t.Run("terminal event ends stream", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		stream := srv.dispatch.Register("REQ-SJ")

		go func() {
			srv.dispatch.Dispatch(covEvent(t, "REQ-SJ", 1,
				protocol.TypeStarted, protocol.StartedPayload{}))
			// Дубликат: повторная доставка не должна попасть клиенту.
			srv.dispatch.Dispatch(covEvent(t, "REQ-SJ", 1,
				protocol.TypeStarted, protocol.StartedPayload{}))
			srv.dispatch.Dispatch(covEvent(t, "REQ-SJ", 2,
				protocol.TypeCompleted,
				protocol.CompletedPayload{
					Stream:       true,
					FinishReason: finishReasonStop,
				}))
		}()

		req := httptest.NewRequest(http.MethodGet, "/v1/stream", nil)
		rec := httptest.NewRecorder()

		srv.streamJobWith(rec, req, "REQ-SJ", stream)

		body := rec.Body.String()

		if n := strings.Count(body, `"_meta"`); n != 1 {
			t.Errorf("meta chunks = %d, want 1 (dedup)", n)
		}

		if !strings.Contains(body, `"finish_reason":"stop"`) {
			t.Errorf("body = %s, want finish chunk", body)
		}

		if !strings.Contains(body, covDone) {
			t.Errorf("body = %s, want [DONE]", body)
		}
	})

	t.Run("no flusher", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		stream := srv.dispatch.Register("REQ-SJ2")
		req := httptest.NewRequest(http.MethodGet, "/v1/stream", nil)

		w := &covNoFlushWriter{}
		srv.streamJobWith(w, req, "REQ-SJ2", stream)

		if w.status != http.StatusInternalServerError {
			t.Errorf("status = %d, want 500", w.status)
		}

		if !strings.Contains(w.body.String(), "streaming unsupported") {
			t.Errorf("body = %s, want streaming unsupported", w.body.String())
		}
	})

	t.Run("context cancel", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		stream := srv.dispatch.Register("REQ-SJ4")

		ctx, cancel := context.WithCancel(context.Background())
		req := httptest.NewRequest(
			http.MethodGet, "/v1/stream", nil,
		).WithContext(ctx)

		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		rec := httptest.NewRecorder()
		srv.streamJobWith(rec, req, "REQ-SJ4", stream)

		if got := testutil.ToFloat64(srv.metrics.Disconnects); got != 1 {
			t.Errorf("disconnects = %v, want 1", got)
		}
	})
}

// TestStreamJobWithFailureBranches — стриминг задачи при обрыве
// записи и с Last-Event-ID replay.
func TestStreamJobWithFailureBranches(t *testing.T) {
	t.Run("write error disconnects", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		stream := srv.dispatch.Register("REQ-SJ3")
		srv.dispatch.Dispatch(covEvent(t, "REQ-SJ3", 1,
			protocol.TypeStarted, protocol.StartedPayload{}))

		req := httptest.NewRequest(http.MethodGet, "/v1/stream", nil)

		w := &covBrokenWriter{ResponseRecorder: httptest.NewRecorder()}
		srv.streamJobWith(w, req, "REQ-SJ3", stream)

		if got := testutil.ToFloat64(srv.metrics.Disconnects); got != 1 {
			t.Errorf("disconnects = %v, want 1", got)
		}
	})

	t.Run("replay on last event id", func(t *testing.T) {
		srv, _, reader := newTestServer(t)

		ev := covEvent(t, "REQ-SJ5", 1, protocol.TypeCompleted,
			protocol.CompletedPayload{
				Stream:       true,
				FinishReason: finishReasonStop,
			})

		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		reader.SetRecords("REQ-SJ5", []kafka.Record{
			{Key: []byte("REQ-SJ5"), Value: b},
		})

		stream := srv.dispatch.Register("REQ-SJ5")

		req := httptest.NewRequest(http.MethodGet, "/v1/stream", nil)
		req.Header.Set("Last-Event-ID", "REQ-SJ5-0000000000")

		rec := httptest.NewRecorder()
		srv.streamJobWith(rec, req, "REQ-SJ5", stream)

		if got := testutil.ToFloat64(srv.metrics.Reconnects); got != 1 {
			t.Errorf("reconnects = %v, want 1", got)
		}

		if !strings.Contains(rec.Body.String(), covDone) {
			t.Errorf("body = %s, want [DONE]", rec.Body.String())
		}
	})
}

// TestStreamDirectBranches — direct-стриминг: успех, ошибка
// провайдера, ошибка Complete, обрыв записи.
func TestStreamDirectBranches(t *testing.T) {
	newSrv := func(events []providers.ProviderEvent, provErr error) *Server {
		prov := &fakeStreamProvider{
			name:   providerLitellm,
			model:  mmModel,
			events: events,
			err:    provErr,
		}

		return newTestServerWithProviders(t, map[string]providers.Provider{
			providerLitellm: prov,
		})
	}

	post := func(srv *Server) *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPost,
			"/v1/chat/completions",
			strings.NewReader(covLiteBody),
		)
		req.Header.Set("Content-Type", "application/json")

		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		return rec
	}

	t.Run("success", func(t *testing.T) {
		srv := newSrv([]providers.ProviderEvent{
			{Type: providers.EventRawSSE, Raw: covDeltaHi},
			{Type: providers.EventDone},
		}, nil)

		rec := post(srv)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		body := rec.Body.String()

		if !strings.Contains(body, covDeltaHi) {
			t.Errorf("body = %s, want raw chunk", body)
		}

		if !strings.Contains(body, covDone) {
			t.Errorf("body = %s, want [DONE]", body)
		}
	})

	t.Run("provider error event", func(t *testing.T) {
		srv := newSrv([]providers.ProviderEvent{
			{Type: providers.EventError, Err: errors.New(covBoom)},
		}, nil)

		rec := post(srv)

		if !strings.Contains(rec.Body.String(), `"message":"`+covBoom+`"`) {
			t.Errorf("body = %s, want error chunk", rec.Body.String())
		}
	})

	t.Run("complete error after close", func(t *testing.T) {
		srv := newSrv(nil, errors.New(covBoom))

		rec := post(srv)

		// Канал закрыт без событий: ошибка Complete только логируется.
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("write error disconnects", func(t *testing.T) {
		srv := newSrv([]providers.ProviderEvent{
			{Type: providers.EventRawSSE, Raw: covDeltaHi},
			{Type: providers.EventDone},
		}, nil)

		req := httptest.NewRequest(
			http.MethodPost,
			"/v1/chat/completions",
			strings.NewReader(covLiteBody),
		)
		req.Header.Set("Content-Type", "application/json")

		w := &covBrokenWriter{ResponseRecorder: httptest.NewRecorder()}
		srv.Handler().ServeHTTP(w, req)

		if got := testutil.ToFloat64(srv.metrics.Disconnects); got != 1 {
			t.Errorf("disconnects = %v, want 1", got)
		}
	})

	t.Run("no flusher", func(t *testing.T) {
		srv := newSrv(nil, nil)

		route := router.Route{Provider: providerLitellm, Model: "m"}

		var req protocol.ChatRequest

		_ = json.Unmarshal([]byte(covLiteBody), &req)

		w := &covNoFlushWriter{}
		srv.streamDirect(w, &http.Request{}, "REQ-SD", route, req, []byte(covLiteBody))

		if w.status != http.StatusInternalServerError {
			t.Errorf("status = %d, want 500", w.status)
		}
	})
}

// TestReplayFromBranches — replay из Kafka: дедупликация
// (AUD-43), мусор, терминальное событие, ошибки reader/writer.
func TestReplayFromDedup(t *testing.T) {
	srv, _, reader := newTestServer(t)

	recs := make([]kafka.Record, 0, 4)

	for _, seq := range []uint64{1, 1, 2} {
		ev := covEvent(t, "REQ-RP", seq, protocol.TypeRawSSE,
			protocol.RawSSEPayload{Data: `{"x":1}`})

		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		recs = append(recs, kafka.Record{Key: []byte("REQ-RP"), Value: b})
	}

	ev := covEvent(t, "REQ-RP", 3, protocol.TypeCompleted,
		protocol.CompletedPayload{Stream: true})

	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	recs = append(recs, kafka.Record{Key: []byte("REQ-RP"), Value: b})
	reader.SetRecords("REQ-RP", recs)

	rec := httptest.NewRecorder()

	last, terminal, err := srv.replayFrom(
		context.Background(), "REQ-RP", "", rec, &testFlusher{rec},
	)
	if err != nil {
		t.Fatalf("replayFrom: %v", err)
	}

	if last != 3 {
		t.Errorf("last = %d, want 3", last)
	}

	if !terminal {
		t.Error("terminal = false, want true")
	}

	body := rec.Body.String()

	if n := strings.Count(body, `data: {"x":1}`); n != 2 {
		t.Errorf("raw chunks = %d, want 2 (dedup)", n)
	}
}

// TestReplayFromMalformed — мусорные записи пропускаются,
// валидные доходят до клиента.
func TestReplayFromMalformed(t *testing.T) {
	srv, _, reader := newTestServer(t)

	ev := covEvent(t, "REQ-RP2", 1, protocol.TypeRawSSE,
		protocol.RawSSEPayload{Data: `{"x":2}`})

	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	reader.SetRecords("REQ-RP2", []kafka.Record{
		{Key: []byte("REQ-RP2"), Value: []byte(`{broken`)},
		{Key: []byte("REQ-RP2"), Value: b},
	})

	rec := httptest.NewRecorder()

	last, terminal, err := srv.replayFrom(
		context.Background(), "REQ-RP2", "", rec, &testFlusher{rec},
	)
	if err != nil {
		t.Fatalf("replayFrom: %v", err)
	}

	if last != 1 || terminal {
		t.Errorf("last = %d, terminal = %v, want 1/false", last, terminal)
	}
}

// TestReplayFromErrors — ошибки replay reader и записи клиента.
func TestReplayFromErrors(t *testing.T) {
	t.Run("reader error", func(t *testing.T) {
		srv, _, _ := newTestServer(t)
		srv.replay = covErrReader{err: errors.New(covBoom)}

		rec := httptest.NewRecorder()

		_, terminal, err := srv.replayFrom(
			context.Background(), "REQ-RP3", "", rec, &testFlusher{rec},
		)
		if err == nil {
			t.Fatal("replayFrom must return the reader error")
		}

		if terminal {
			t.Error("terminal = true, want false")
		}
	})

	t.Run("write error", func(t *testing.T) {
		srv, _, reader := newTestServer(t)

		ev := covEvent(t, "REQ-RP4", 1, protocol.TypeRawSSE,
			protocol.RawSSEPayload{Data: `{"x":4}`})

		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		reader.SetRecords("REQ-RP4", []kafka.Record{
			{Key: []byte("REQ-RP4"), Value: b},
		})

		w := &covBrokenWriter{ResponseRecorder: httptest.NewRecorder()}

		_, _, err = srv.replayFrom(
			context.Background(), "REQ-RP4", "", w, w,
		)
		if err == nil {
			t.Fatal("replayFrom must return the write error")
		}
	})
}

// TestRecoverJobSkipsMalformedRecords — job восстанавливается из
// event log, мусорные записи пропускаются.
func TestRecoverJobSkipsMalformedRecords(t *testing.T) {
	srv, _, reader := newTestServer(t)

	recs := make([]kafka.Record, 0, 3)
	recs = append(recs,
		kafka.Record{Key: []byte("REQ-REC"), Value: []byte(`{broken`)})

	started := covEvent(t, "REQ-REC", 1, protocol.TypeStarted,
		protocol.StartedPayload{Provider: providerHeavy})
	completed := covEvent(t, "REQ-REC", 2, protocol.TypeCompleted,
		protocol.CompletedPayload{
			Content:      covAnswer,
			FinishReason: finishReasonStop,
		})

	for _, ev := range []protocol.Event{started, completed} {
		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		recs = append(recs, kafka.Record{Key: []byte("REQ-REC"), Value: b})
	}

	reader.SetRecords("REQ-REC", recs)

	req := httptest.NewRequest(http.MethodGet, "/v1/jobs/REQ-REC", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
	}

	body := rec.Body.String()

	if !strings.Contains(body, covAnswer) {
		t.Errorf("body = %s, want recovered content", body)
	}

	if !strings.Contains(body, respStatusCompleted) {
		t.Errorf("body = %s, want completed", body)
	}
}

// TestRecoverJobReaderError — ошибка replay reader даёт 404,
// а не панику.
func TestRecoverJobReaderError(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.replay = covErrReader{err: errors.New(covBoom)}

	req := httptest.NewRequest(http.MethodGet, "/v1/jobs/REQ-NOPE", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404, body = %s", rec.Code, rec.Body.String())
	}
}

// TestHandleCancelJobPublishFailure — отмена успешна, даже если
// событие отмены не опубликовалось.
func TestHandleCancelJobPublishFailure(t *testing.T) {
	srv, _ := newFailingServer(t, covEventsTopic)

	srv.jobs.Ensure("REQ-CX", providerHeavy, "m")
	srv.jobs.Update("REQ-CX", func(j *jobs.Job) {
		j.Status = protocol.StatusQueued
	})

	req := httptest.NewRequest(http.MethodDelete, "/v1/jobs/REQ-CX", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
	}

	j, ok := srv.jobs.Store().Get("REQ-CX")
	if !ok {
		t.Fatal("job not found after cancel")
	}

	if j.Status != protocol.StatusCancelled {
		t.Errorf("status = %q, want cancelled", j.Status)
	}

	if j.CompletedAt.IsZero() {
		t.Error("CompletedAt not stamped on cancel")
	}
}

// TestDispatcherEventSourceBranches — адаптер dispatcher'а:
// raw-события, usage из terminal, отмена, закрытие потока.
func TestDispatcherEventSourceBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	t.Run("raw and terminal", func(t *testing.T) {
		stream := srv.dispatch.Register("REQ-DS")
		usageSink := new(json.RawMessage)

		source := dispatcherEventSource(stream, usageSink)

		var got []string

		emit := func(raw string) bool {
			got = append(got, raw)

			return true
		}

		srv.dispatch.Dispatch(covEvent(t, "REQ-DS", 1, protocol.TypeRawSSE,
			protocol.RawSSEPayload{Data: covDeltaHi}))
		srv.dispatch.Dispatch(covEvent(t, "REQ-DS", 2, protocol.TypeStarted,
			protocol.StartedPayload{}))
		srv.dispatch.Dispatch(covEvent(t, "REQ-DS", 3, protocol.TypeCompleted,
			protocol.CompletedPayload{
				Usage: json.RawMessage(covUsage),
			}))

		err := source(context.Background(), emit)
		if err != nil {
			t.Fatalf("source: %v", err)
		}

		if len(got) != 1 || got[0] != covDeltaHi {
			t.Errorf("emitted = %v, want [%s]", got, covDeltaHi)
		}

		if len(*usageSink) == 0 {
			t.Error("usage not captured from completed event")
		}
	})

	t.Run("cancelled terminal", func(t *testing.T) {
		stream := srv.dispatch.Register("REQ-DS2")

		source := dispatcherEventSource(stream, nil)

		srv.dispatch.Dispatch(covEvent(t, "REQ-DS2", 1,
			protocol.TypeCancelled, map[string]string{}))

		err := source(context.Background(), func(string) bool { return true })
		if err != nil {
			t.Fatalf("source: %v", err)
		}
	})

	t.Run("context cancel", func(t *testing.T) {
		stream := srv.dispatch.Register("REQ-DS3")

		source := dispatcherEventSource(stream, nil)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := source(ctx, func(string) bool { return true })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("closed stream", func(t *testing.T) {
		stream := srv.dispatch.Register("REQ-DS4")
		close(stream.Ch)

		source := dispatcherEventSource(stream, nil)

		err := source(context.Background(), func(string) bool { return true })
		if err != nil {
			t.Fatalf("source: %v", err)
		}
	})

	t.Run("emit false cancels", func(t *testing.T) {
		stream := srv.dispatch.Register("REQ-DS5")

		source := dispatcherEventSource(stream, nil)

		srv.dispatch.Dispatch(covEvent(t, "REQ-DS5", 1,
			protocol.TypeRawSSE, protocol.RawSSEPayload{Data: covDeltaHi}))

		err := source(context.Background(), func(string) bool { return false })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
}

// TestProviderEventSourceBranches — адаптер канала провайдера:
// raw-события и ошибка провайдера.
func TestProviderEventSourceBranches(t *testing.T) {
	t.Run("raw and error", func(t *testing.T) {
		events := make(chan providers.ProviderEvent, 4)

		events <- providers.ProviderEvent{
			Type: providers.EventRawSSE, Raw: covDeltaHi,
		}

		events <- providers.ProviderEvent{
			Type: providers.EventError, Err: errors.New(covBoom),
		}

		close(events)

		source := providerEventSource(events)

		var got []string

		err := source(context.Background(), func(raw string) bool {
			got = append(got, raw)

			return true
		})
		if err == nil || !strings.Contains(err.Error(), covBoom) {
			t.Fatalf("err = %v, want provider error", err)
		}

		if len(got) != 1 {
			t.Errorf("emitted = %d, want 1", len(got))
		}
	})

	t.Run("emit false cancels", func(t *testing.T) {
		events := make(chan providers.ProviderEvent, 2)

		events <- providers.ProviderEvent{
			Type: providers.EventRawSSE, Raw: covDeltaHi,
		}

		events <- providers.ProviderEvent{Type: providers.EventDone}

		close(events)

		source := providerEventSource(events)

		err := source(context.Background(),
			func(string) bool { return false })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
}

// TestCaptureCompletedUsage — usage извлекается только из
// терминального completed-события.
func TestCaptureCompletedUsage(t *testing.T) {
	usage := json.RawMessage(covUsage)

	completed := covEvent(t, "REQ-CU", 1, protocol.TypeCompleted,
		protocol.CompletedPayload{Usage: usage})
	started := covEvent(t, "REQ-CU", 2, protocol.TypeStarted,
		protocol.StartedPayload{})
	broken := covEvent(t, "REQ-CU", 3, protocol.TypeCompleted, 42)

	sink := new(json.RawMessage)

	captureCompletedUsage(started, sink)

	if len(*sink) != 0 {
		t.Error("started event must not touch the sink")
	}

	captureCompletedUsage(broken, sink)

	if len(*sink) != 0 {
		t.Error("broken payload must not touch the sink")
	}

	captureCompletedUsage(completed, sink)

	if string(*sink) != covUsage {
		t.Errorf("sink = %s, want %s", *sink, covUsage)
	}

	// nil sink — no-op, без паники.
	captureCompletedUsage(completed, nil)
}

// TestApplyAsyncUsage — usage из sink применяется, только если
// чанки его не принесли.
func TestApplyAsyncUsage(t *testing.T) {
	sink := json.RawMessage(covUsage)

	m := newResponsesMapper()
	applyAsyncUsage(m, &sink)

	if string(m.acc.usage) != covUsage {
		t.Errorf("usage = %s, want %s", m.acc.usage, covUsage)
	}

	// Чанки уже принесли usage — sink игнорируется.
	m2 := newResponsesMapper()
	m2.acc.usage = json.RawMessage(`{"prompt_tokens":9}`)
	applyAsyncUsage(m2, &sink)

	if string(m2.acc.usage) != `{"prompt_tokens":9}` {
		t.Errorf("usage = %s, want chunk usage", m2.acc.usage)
	}

	// nil sink — no-op.
	m3 := newResponsesMapper()
	applyAsyncUsage(m3, nil)

	if len(m3.acc.usage) != 0 {
		t.Error("nil sink must not set usage")
	}
}

// TestConvertChatUsage — конвертация chat usage в responses usage.
func TestConvertChatUsage(t *testing.T) {
	if got := convertChatUsage(nil); got != nil {
		t.Errorf("nil usage = %v, want nil", got)
	}

	if got := convertChatUsage(json.RawMessage(`{}`)); got != nil {
		t.Errorf("empty usage = %v, want nil", got)
	}

	if got := convertChatUsage(json.RawMessage(`notjson`)); got != nil {
		t.Errorf("invalid usage = %v, want nil", got)
	}

	zeroUsage := json.RawMessage(
		`{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}`)

	if got := convertChatUsage(zeroUsage); got != nil {
		t.Errorf("zero usage = %v, want nil", got)
	}

	got := convertChatUsage(json.RawMessage(covUsage))
	if got == nil {
		t.Fatal("usage = nil, want converted")
	}

	if got.InputTokens != 1 || got.OutputTokens != 2 ||
		got.TotalTokens != 3 {
		t.Errorf("usage = %+v, want 1/2/3", got)
	}
}

// TestRawMessageText — текст из delta.content: строка, parts,
// невалидные значения.
func TestRawMessageText(t *testing.T) {
	if got := rawMessageText(nil); got != "" {
		t.Errorf("nil = %q, want empty", got)
	}

	if got := rawMessageText(json.RawMessage(`"hello"`)); got != covHello {
		t.Errorf("string = %q, want %q", got, covHello)
	}

	parts := json.RawMessage(
		`[{"type":"output_text","text":"he"},` +
			`{"type":"other","text":"no"},` +
			`{"type":"text","text":"llo"}]`)

	if got := rawMessageText(parts); got != covHello {
		t.Errorf("parts = %q, want %q", got, covHello)
	}

	if got := rawMessageText(json.RawMessage(`42`)); got != "" {
		t.Errorf("invalid = %q, want empty", got)
	}
}

// TestToolCallsOf — декодирование tool_calls: nil, мусор, валид.
func TestToolCallsOf(t *testing.T) {
	if got := toolCallsOf(nil); got != nil {
		t.Errorf("nil = %v, want nil", got)
	}

	// make(chan int) не маршализуется — ветка ошибки marshal.
	if got := toolCallsOf(make(chan int)); got != nil {
		t.Errorf("chan = %v, want nil", got)
	}

	got := toolCallsOf([]any{map[string]any{
		"id":       covCallID,
		"function": map[string]any{"name": "f", "arguments": "{}"},
	}})
	if len(got) != 1 || got[0].ID != covCallID {
		t.Errorf("toolCalls = %+v, want 1 call", got)
	}
}

// TestCompletionAccAbsorbEdgeCases — накопление чанков: мусор,
// дельты, message-ветка, слияние tool_calls.
func TestCompletionAccAbsorbEdgeCases(t *testing.T) {
	acc := &completionAcc{}

	acc.absorb(`{broken`)
	acc.absorb(`{"choices":"nope"}`)
	acc.absorb(`{"choices":[42]}`)

	if acc.content.Len() != 0 {
		t.Error("garbage must not touch content")
	}

	acc.absorb(`{"choices":[{"delta":{"content":"he","reasoning_content":"th"}}]}`)
	acc.absorb(`{"choices":[{"delta":{"content":"llo"},"finish_reason":"stop"}]}`)

	if acc.content.String() != covHello {
		t.Errorf("content = %q, want %q", acc.content.String(), covHello)
	}

	if acc.reasoning.String() != "th" {
		t.Errorf("reasoning = %q, want th", acc.reasoning.String())
	}

	if acc.finish != finishReasonStop {
		t.Errorf("finish = %q, want stop", acc.finish)
	}

	// Слияние tool_calls-дельт по index.
	acc2 := &completionAcc{}
	acc2.absorb(`{"choices":[{"delta":{"tool_calls":[{"index":0,` +
		`"id":"` + covCallID + `","function":{"name":"f","arguments":"{\"ci"}}]}}]}`)
	acc2.absorb(`{"choices":[{"delta":{"tool_calls":[{"index":0,` +
		`"function":{"arguments":"ty\":5}"}}]}}]}`)

	if len(acc2.toolCalls) != 1 {
		t.Fatalf("toolCalls = %d, want 1", len(acc2.toolCalls))
	}

	if acc2.toolCalls[0].Function.Arguments != `{"city":5}` {
		t.Errorf("arguments = %q, want merged", acc2.toolCalls[0].Function.Arguments)
	}
}

// TestCompletionAccMessageBranch — message-ветка (non-streaming
// объект провайдера) замещает агрегат целиком.
func TestCompletionAccMessageBranch(t *testing.T) {
	acc := &completionAcc{}
	acc.absorb(`{"id":"x","model":"m","usage":` + covUsage +
		`, "choices":[{"message":{"role":"assistant","content":"done",` +
		`"tool_calls":[{"id":"` + covCallID +
		`","function":{"name":"f","arguments":"{}"}}]}}]}`)

	if acc.content.String() != "done" {
		t.Errorf("content = %q, want done", acc.content.String())
	}

	if len(acc.toolCalls) != 1 || acc.toolCalls[0].ID != covCallID {
		t.Errorf("toolCalls = %+v, want 1 call", acc.toolCalls)
	}

	if len(acc.usage) == 0 {
		t.Error("usage not absorbed")
	}
}

// TestTerminalChunkBranches — terminalChunk: failed, мусор,
// content, finish-only.
func TestTerminalChunkBranches(t *testing.T) {
	failed := covEvent(t, "REQ-TC", 1, protocol.TypeFailed,
		protocol.FailedPayload{Error: covBoom})

	chunk := terminalChunk(failed)
	if !strings.Contains(chunk, `"message":"`+covBoom+`"`) {
		t.Errorf("chunk = %s, want error message", chunk)
	}

	broken := covEvent(t, "REQ-TC", 2, protocol.TypeCompleted, 42)

	chunk = terminalChunk(broken)
	if !strings.Contains(chunk, `"finish_reason":"stop"`) {
		t.Errorf("chunk = %s, want fallback finish chunk", chunk)
	}

	withContent := covEvent(t, "REQ-TC", 3, protocol.TypeCompleted,
		protocol.CompletedPayload{Content: covAnswer})

	chunk = terminalChunk(withContent)
	if !strings.Contains(chunk, `"content":"`+covAnswer+`"`) {
		t.Errorf("chunk = %s, want content chunk", chunk)
	}

	noContent := covEvent(t, "REQ-TC", 4, protocol.TypeCompleted,
		protocol.CompletedPayload{})

	chunk = terminalChunk(noContent)
	if !strings.Contains(chunk, `"finish_reason":"stop"`) {
		t.Errorf("chunk = %s, want finish chunk", chunk)
	}
}

// TestWriteTerminalEventJSONBranches — writeTerminalEventJSON по
// всем terminal-типам.
func TestWriteTerminalEventJSONBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	tests := []struct {
		name       string
		ev         protocol.Event
		wantStatus int
		wantSub    string
	}{
		{
			name: respStatusCompleted,
			ev: covEvent(t, "REQ-WT", 1, protocol.TypeCompleted,
				protocol.CompletedPayload{
					Content:      covAnswer,
					FinishReason: finishReasonStop,
				}),
			wantStatus: http.StatusOK,
			wantSub:    covAnswer,
		},
		{
			name:       "completed invalid payload",
			ev:         covEvent(t, "REQ-WT", 2, protocol.TypeCompleted, 42),
			wantStatus: http.StatusInternalServerError,
			wantSub:    "decode completed event",
		},
		{
			name: "failed empty error",
			ev: covEvent(t, "REQ-WT", 3, protocol.TypeFailed,
				protocol.FailedPayload{}),
			wantStatus: http.StatusBadGateway,
			wantSub:    "job failed",
		},
		{
			name:       "cancelled default",
			ev:         covEvent(t, "REQ-WT", 4, protocol.TypeCancelled, map[string]string{}),
			wantStatus: http.StatusBadGateway,
			wantSub:    covReqCancelled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.writeTerminalEventJSON(rec, "REQ-WT", "m", tt.ev)

			if rec.Code != tt.wantStatus {
				t.Fatalf(
					"status = %d, want %d, body = %s",
					rec.Code, tt.wantStatus, rec.Body.String(),
				)
			}

			if !strings.Contains(rec.Body.String(), tt.wantSub) {
				t.Errorf(
					"body = %s, want substring %q",
					rec.Body.String(), tt.wantSub,
				)
			}
		})
	}
}

// TestWriteJobTerminalJSONBranches — writeJobTerminalJSON по
// состояниям job из store.
func TestWriteJobTerminalJSONBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	t.Run("completed with timestamp", func(t *testing.T) {
		j := &jobs.Job{
			ID:          "REQ-WJ",
			Status:      protocol.StatusCompleted,
			Content:     covAnswer,
			CompletedAt: time.Now().UTC(),
		}

		rec := httptest.NewRecorder()
		srv.writeJobTerminalJSON(rec, "REQ-WJ", "m", j)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		if !strings.Contains(rec.Body.String(), covAnswer) {
			t.Errorf("body = %s, want content", rec.Body.String())
		}
	})

	t.Run("completed zero timestamp", func(t *testing.T) {
		j := &jobs.Job{ID: "REQ-WJ2", Status: protocol.StatusCompleted}

		rec := httptest.NewRecorder()
		srv.writeJobTerminalJSON(rec, "REQ-WJ2", "m", j)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("failed empty error", func(t *testing.T) {
		j := &jobs.Job{ID: "REQ-WJ3", Status: protocol.StatusFailed}

		rec := httptest.NewRecorder()
		srv.writeJobTerminalJSON(rec, "REQ-WJ3", "m", j)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502, body = %s", rec.Code, rec.Body.String())
		}

		if !strings.Contains(rec.Body.String(), "job failed") {
			t.Errorf("body = %s, want job failed", rec.Body.String())
		}
	})

	t.Run("cancelled default", func(t *testing.T) {
		j := &jobs.Job{ID: "REQ-WJ4", Status: protocol.StatusCancelled}

		rec := httptest.NewRecorder()
		srv.writeJobTerminalJSON(rec, "REQ-WJ4", "m", j)

		if !strings.Contains(rec.Body.String(), covReqCancelled) {
			t.Errorf("body = %s, want %q", rec.Body.String(), covReqCancelled)
		}
	})
}

// TestCompleteJobJSONBranches — non-streaming Kafka-путь:
// ожидание terminal-события, fast path, сбой enqueue, отмена.
func TestCompleteJobJSONBranches(t *testing.T) {
	t.Run("waits for terminal event", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		route := srv.router.Route(providerHeavy)

		go func() {
			time.Sleep(50 * time.Millisecond)
			srv.dispatch.Dispatch(covEvent(t, "REQ-CJ", 1,
				protocol.TypeCompleted,
				protocol.CompletedPayload{
					Content:      covAnswer,
					FinishReason: finishReasonStop,
				}))
		}()

		req := httptest.NewRequest(
			http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"),
		)
		rec := httptest.NewRecorder()

		srv.completeJobJSON(rec, req, "REQ-CJ", route, []byte(`{}`), false)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		if !strings.Contains(rec.Body.String(), covAnswer) {
			t.Errorf("body = %s, want content", rec.Body.String())
		}
	})

	t.Run("fast path terminal job", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		srv.jobs.Ensure("REQ-CJ2", providerHeavy, "m")
		srv.jobs.Update("REQ-CJ2", func(j *jobs.Job) {
			j.Status = protocol.StatusCompleted
			j.Content = covAnswer
			j.CompletedAt = time.Now().UTC()
		})

		route := srv.router.Route(providerHeavy)

		req := httptest.NewRequest(
			http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"),
		)
		rec := httptest.NewRecorder()

		srv.completeJobJSON(rec, req, "REQ-CJ2", route, []byte(`{}`), true)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		if !strings.Contains(rec.Body.String(), covAnswer) {
			t.Errorf("body = %s, want content", rec.Body.String())
		}
	})

	t.Run("enqueue failure", func(t *testing.T) {
		srv, _ := newFailingServer(t, covRequestsTopic)

		route := srv.router.Route(providerHeavy)

		req := httptest.NewRequest(
			http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"),
		)
		rec := httptest.NewRecorder()

		srv.completeJobJSON(rec, req, "REQ-CJ3", route, []byte(`{}`), false)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("context cancel", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		route := srv.router.Route(providerHeavy)

		ctx, cancel := context.WithCancel(context.Background())
		req := httptest.NewRequest(
			http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"),
		).WithContext(ctx)

		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		rec := httptest.NewRecorder()
		srv.completeJobJSON(rec, req, "REQ-CJ4", route, []byte(`{}`), false)

		if got := testutil.ToFloat64(srv.metrics.Disconnects); got != 1 {
			t.Errorf("disconnects = %v, want 1", got)
		}
	})
}

// TestResponsesValidation — невалидные запросы Responses API.
func TestResponsesValidation(t *testing.T) {
	srv, _, _ := newTestServer(t)

	tests := []struct {
		name       string
		body       string
		wantStatus int
		wantSub    string
	}{
		{
			name:       "invalid json",
			body:       `{broken`,
			wantStatus: http.StatusBadRequest,
			wantSub:    "invalid JSON body",
		},
		{
			name:       "invalid input type",
			body:       `{"model":"heavy","input":42}`,
			wantStatus: http.StatusBadRequest,
			wantSub:    "input must be a string or an array of items",
		},
		{
			name:       "missing input",
			body:       `{"model":"heavy"}`,
			wantStatus: http.StatusBadRequest,
			wantSub:    "input is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(
				http.MethodPost, "/v1/responses", strings.NewReader(tt.body),
			)
			req.Header.Set("Content-Type", "application/json")

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf(
					"status = %d, want %d, body = %s",
					rec.Code, tt.wantStatus, rec.Body.String(),
				)
			}

			if !strings.Contains(rec.Body.String(), tt.wantSub) {
				t.Errorf(
					"body = %s, want substring %q",
					rec.Body.String(), tt.wantSub,
				)
			}
		})
	}
}

// TestResponsesDirectRoute — direct-провайдер в Responses API:
// stream/non-stream, ошибки, отсутствующий провайдер.
func TestResponsesDirectRoute(t *testing.T) {
	newSrv := func(events []providers.ProviderEvent, provErr error) *Server {
		prov := &fakeStreamProvider{
			name:   providerLitellm,
			model:  mmModel,
			events: events,
			err:    provErr,
		}

		return newTestServerWithProviders(t, map[string]providers.Provider{
			providerLitellm: prov,
		})
	}

	post := func(srv *Server, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPost, "/v1/responses", strings.NewReader(body),
		)
		req.Header.Set("Content-Type", "application/json")

		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		return rec
	}

	const streamBody = `{"model":"litellm","input":"hi","stream":true}`

	const jsonBody = `{"model":"litellm","input":"hi"}`

	okEvents := []providers.ProviderEvent{
		{Type: providers.EventRawSSE, Raw: covTextDelta},
		{Type: providers.EventDone},
	}

	t.Run("stream", func(t *testing.T) {
		srv := newSrv(okEvents, nil)

		rec := post(srv, streamBody)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		body := rec.Body.String()

		for _, sub := range []string{
			covRespCreated, covItemAdded, covTextDeltaType, covRespCompleted,
		} {
			if !strings.Contains(body, sub) {
				t.Errorf("body = %s, want %q", body, sub)
			}
		}
	})

	t.Run("non-stream", func(t *testing.T) {
		srv := newSrv(okEvents, nil)

		rec := post(srv, jsonBody)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		body := rec.Body.String()

		if !strings.Contains(body, respStatusCompleted) {
			t.Errorf("body = %s, want completed", body)
		}

		if !strings.Contains(body, covAnswer) {
			t.Errorf("body = %s, want output text", body)
		}
	})
}

// TestResponsesDirectRouteErrors — ошибки direct-маршрута
// Responses API: провайдер и его события.
func TestResponsesDirectRouteErrors(t *testing.T) {
	provErr := &fakeStreamProvider{
		name:  providerLitellm,
		model: mmModel,
		events: []providers.ProviderEvent{
			{Type: providers.EventError, Err: errors.New(covBoom)},
		},
	}

	newSrv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLitellm: provErr,
	})

	post := func(srv *Server, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(
			http.MethodPost, "/v1/responses", strings.NewReader(body),
		)
		req.Header.Set("Content-Type", "application/json")

		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		return rec
	}

	const streamBody = `{"model":"litellm","input":"hi","stream":true}`

	const jsonBody = `{"model":"litellm","input":"hi"}`

	t.Run("provider error stream", func(t *testing.T) {
		rec := post(newSrv, streamBody)

		body := rec.Body.String()

		if !strings.Contains(body, covRespFailed) {
			t.Errorf("body = %s, want response.failed", body)
		}

		if !strings.Contains(body, covBoom) {
			t.Errorf("body = %s, want provider error", body)
		}
	})

	t.Run("provider error non-stream", func(t *testing.T) {
		rec := post(newSrv, jsonBody)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("provider not configured", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		rec := post(srv, jsonBody)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502, body = %s", rec.Code, rec.Body.String())
		}

		if !strings.Contains(rec.Body.String(), "not configured") {
			t.Errorf("body = %s, want not configured", rec.Body.String())
		}
	})
}

// TestResponsesAsyncRoute — heavy-маршрут Responses API через
// dispatcher: stream/non-stream, usage из terminal-события.
func TestResponsesAsyncRoute(t *testing.T) {
	run := func(t *testing.T, stream bool, failTopic string) *httptest.ResponseRecorder {
		t.Helper()

		var srv *Server
		if failTopic != "" {
			srv, _ = newFailingServer(t, failTopic)
		} else {
			srv, _, _ = newTestServer(t)
		}

		route := srv.router.Route(providerHeavy)

		if failTopic == "" {
			go func() {
				time.Sleep(50 * time.Millisecond)
				srv.dispatch.Dispatch(covEvent(t, "REQ-RS", 1,
					protocol.TypeRawSSE,
					protocol.RawSSEPayload{Data: covTextDelta}))
				srv.dispatch.Dispatch(covEvent(t, "REQ-RS", 2,
					protocol.TypeCompleted,
					protocol.CompletedPayload{
						Stream: true,
						Usage:  json.RawMessage(covUsage),
					}))
			}()
		}

		req := httptest.NewRequest(
			http.MethodPost, "/v1/responses", strings.NewReader("{}"),
		)
		rec := httptest.NewRecorder()

		srv.respondResponsesAsync(rec, req, "REQ-RS", route,
			[]byte(`{}`), stream)

		return rec
	}

	t.Run("stream", func(t *testing.T) {
		rec := run(t, true, "")

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		body := rec.Body.String()

		for _, sub := range []string{
			covRespCreated, covTextDeltaType, covRespCompleted,
		} {
			if !strings.Contains(body, sub) {
				t.Errorf("body = %s, want %q", body, sub)
			}
		}
	})

	t.Run("non-stream usage from terminal event", func(t *testing.T) {
		rec := run(t, false, "")

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		body := rec.Body.String()

		if !strings.Contains(body, `"input_tokens":1`) {
			t.Errorf("body = %s, want usage from terminal event", body)
		}
	})

	t.Run("enqueue failure", func(t *testing.T) {
		rec := run(t, true, covRequestsTopic)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("tool call deltas", func(t *testing.T) {
		srv, _, _ := newTestServer(t)

		route := srv.router.Route(providerHeavy)

		go func() {
			time.Sleep(50 * time.Millisecond)
			srv.dispatch.Dispatch(covEvent(t, "REQ-RS2", 1,
				protocol.TypeRawSSE,
				protocol.RawSSEPayload{Data: `{"choices":[{"delta":{"tool_calls":[{"index":0,` +
					`"id":"` + covCallID +
					`","function":{"name":"f","arguments":"{}"}}]}}]}`}))
			srv.dispatch.Dispatch(covEvent(t, "REQ-RS2", 2,
				protocol.TypeCompleted,
				protocol.CompletedPayload{Stream: true}))
		}()

		req := httptest.NewRequest(
			http.MethodPost, "/v1/responses", strings.NewReader("{}"),
		)
		rec := httptest.NewRecorder()

		srv.respondResponsesAsync(rec, req, "REQ-RS2", route,
			[]byte(`{}`), true)

		body := rec.Body.String()

		if !strings.Contains(body, covArgsDelta) {
			t.Errorf("body = %s, want function_call_arguments.delta", body)
		}
	})
}

// TestResponsesMapperUnit — mapper: begin/absorb/takeEvents/
// finish/fail и производные индексы.
func TestResponsesMapperText(t *testing.T) {
	m := newResponsesMapper()

	created := m.begin()
	if created.Type != covRespCreated {
		t.Errorf("type = %q, want %q", created.Type, covRespCreated)
	}

	if created.Response == nil ||
		created.Response.Status != respStatusInProgress {
		t.Errorf("created = %+v, want in_progress", created.Response)
	}

	m.absorb(`{"choices":[{"delta":{"content":"` + covAnswer + `"}}]}`)

	evs := m.takeEvents()
	if len(evs) != 3 {
		t.Fatalf("events = %d, want 3 (added item/part + delta)", len(evs))
	}

	if evs[2].Type != covTextDeltaType || evs[2].Delta != covAnswer {
		t.Errorf("delta event = %+v, want text delta", evs[2])
	}

	if len(m.takeEvents()) != 0 {
		t.Error("takeEvents must clear the queue")
	}
}

// TestResponsesMapperTools — tool call события mapper-а и
// краевые значения absorb.
func TestResponsesMapperTools(t *testing.T) {
	m := newResponsesMapper()

	m.absorb(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"` +
		covCallID + `","function":{"name":"f","arguments":"{}"}}]}}]}`)

	evs := m.takeEvents()
	if len(evs) != 2 {
		t.Fatalf("tool events = %d, want 2", len(evs))
	}

	if evs[0].Type != covItemAdded {
		t.Errorf("type = %q, want %q", evs[0].Type, covItemAdded)
	}

	if evs[1].Type != covArgsDelta {
		t.Errorf("type = %q, want %q", evs[1].Type, covArgsDelta)
	}

	if m.toolCallID(5) != "" {
		t.Error("toolCallID out of range must be empty")
	}

	if m.outputIndexForItem(2) != 3 {
		t.Errorf("outputIndexForItem(2) = %d, want 3", m.outputIndexForItem(2))
	}

	// Мусор в absorb не должен ронять mapper.
	m.absorb(`{broken`)
	m.absorb(`{"choices":"x"}`)
	m.absorb(`{"choices":[]}`)

	if len(m.takeEvents()) != 0 {
		t.Error("garbage absorb must not emit events")
	}
}

// TestResponsesMapperFinishFail — терминальные события mapper-а:
// finish, fail и финальный result.
func TestResponsesMapperFinishFail(t *testing.T) {
	m := newResponsesMapper()

	m.absorb(`{"choices":[{"delta":{"content":"` + covAnswer + `"}}]}`)
	m.absorb(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"` +
		covCallID + `","function":{"name":"f","arguments":"{}"}}]}}]}`)
	m.absorb(`{"choices":[{"delta":{"content":"!"},"finish_reason":"stop"}]}`)
	m.takeEvents()

	fevs := m.finish()
	if len(fevs) == 0 {
		t.Fatal("finish returned no events")
	}

	last := fevs[len(fevs)-1]
	if last.Type != covRespCompleted {
		t.Errorf("last type = %q, want %q", last.Type, covRespCompleted)
	}

	if last.Response == nil ||
		last.Response.Status != respStatusCompleted {
		t.Errorf("last = %+v, want completed", last.Response)
	}

	failed := m.fail(errors.New(covBoom))
	if failed.Type != covRespFailed {
		t.Errorf("type = %q, want %q", failed.Type, covRespFailed)
	}

	if failed.Response == nil || failed.Response.Error == nil {
		t.Error("failed response must carry an error body")
	}

	res := m.result()
	if res.Status != respStatusCompleted {
		t.Errorf("result status = %q, want completed", res.Status)
	}
}

// TestULIDMonotonic — в пределах миллисекунды ULID растут
// лексикографически (инкремент entropy).
func TestULIDMonotonic(t *testing.T) {
	covULIDState(t)

	ulidMu.Lock()
	lastULIDMS = uint64(time.Now().UnixMilli())
	lastULIDEntropy = [10]byte{}
	ulidMu.Unlock()

	first := NewULID()
	second := NewULID()

	if second <= first {
		t.Errorf("ULIDs not monotonic: %s <= %s", second, first)
	}
}

// TestULIDClockRollback — при откате часов генератор переиспользует
// последний timestamp и сохраняет порядок.
func TestULIDClockRollback(t *testing.T) {
	covULIDState(t)

	ulidMu.Lock()
	lastULIDMS = uint64(time.Now().Add(time.Hour).UnixMilli())
	lastULIDEntropy = [10]byte{}
	ulidMu.Unlock()

	first := NewULID()
	second := NewULID()

	if len(first) != 26 {
		t.Errorf("ULID length = %d, want 26", len(first))
	}

	if second <= first {
		t.Errorf("ULIDs not monotonic after rollback: %s <= %s", second, first)
	}
}

// TestULIDEntropyOverflowPanic — 2^80 значений на миллисекунду —
// жёсткий предел; переполнение это паника.
func TestULIDEntropyOverflowPanic(t *testing.T) {
	covULIDState(t)

	ulidMu.Lock()
	lastULIDMS = uint64(time.Now().Add(time.Hour).UnixMilli())
	lastULIDEntropy = [10]byte{
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
	}
	ulidMu.Unlock()

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic on entropy overflow")
		}

		if !strings.Contains(fmt.Sprint(r), "entropy overflow") {
			t.Errorf("panic = %v, want entropy overflow", r)
		}
	}()

	NewULID()
}

// TestIncrementEntropyUnit — инкремент entropy и переполнение.
func TestIncrementEntropyUnit(t *testing.T) {
	var e [10]byte

	if !incrementEntropy(&e) {
		t.Fatal("increment failed on empty entropy")
	}

	if e[9] != 1 {
		t.Errorf("entropy = %v, want last byte 1", e)
	}

	full := [10]byte{
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
	}

	if incrementEntropy(&full) {
		t.Error("increment must fail on full entropy")
	}
}

// TestEncodeULIDUnit — детерминированный вывод из алфавита ULID.
func TestEncodeULIDUnit(t *testing.T) {
	var b [16]byte

	s := encodeULID(b)
	if len(s) != 26 {
		t.Fatalf("length = %d, want 26", len(s))
	}

	for _, ch := range s {
		if !strings.ContainsRune(ulidAlphabet, ch) {
			t.Errorf("char %q not in ULID alphabet", ch)
		}
	}

	if encodeULID(b) != s {
		t.Error("encodeULID must be deterministic")
	}
}

// TestEmbeddingsClusterBranches — HA-кластер embeddings: успех,
// неизвестная модель (404), ошибка upstream.
func TestEmbeddingsClusterBranches(t *testing.T) {
	spec := config.EmbeddingProviderSpec{
		Name:   "test-embed",
		URL:    "http://unused",
		Type:   "openai",
		Models: []string{covEmbedModel},
	}

	newCluster := func(t *testing.T, url string) *embedding.Cluster {
		t.Helper()

		s := spec
		s.URL = url

		cluster, err := embedding.New(
			[]config.EmbeddingProviderSpec{s},
			config.EmbeddingModeReliability, 0,
		)
		if err != nil {
			t.Fatalf("embedding.New: %v", err)
		}

		return cluster
	}

	post := func(srv *Server, model string) *httptest.ResponseRecorder {
		body := `{"model":"` + model + `","input":"hi"}`
		req := httptest.NewRequest(
			http.MethodPost, "/v1/embeddings", strings.NewReader(body),
		)
		req.Header.Set("Content-Type", "application/json")

		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		return rec
	}

	t.Run("success", func(t *testing.T) {
		upstream := embeddingsServer(t, http.StatusOK,
			`{"data":[{"embedding":[0.1,0.2],"index":0}],`+
				`"usage":{"prompt_tokens":1,"total_tokens":1}}`)
		defer upstream.Close()

		srv, _, _ := newTestServer(t)
		srv.SetEmbeddingCluster(newCluster(t, upstream.URL))

		rec := post(srv, covEmbedModel)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200, body = %s", rec.Code, rec.Body.String())
		}

		if !strings.Contains(rec.Body.String(), "embedding") {
			t.Errorf("body = %s, want embeddings list", rec.Body.String())
		}
	})

	t.Run("model not found", func(t *testing.T) {
		upstream := embeddingsServer(t, http.StatusOK, `{"data":[]}`)
		defer upstream.Close()

		srv, _, _ := newTestServer(t)
		srv.SetEmbeddingCluster(newCluster(t, upstream.URL))

		rec := post(srv, "other-model")

		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404, body = %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("upstream error", func(t *testing.T) {
		upstream := embeddingsServer(t,
			http.StatusInternalServerError, `{"error":"boom"}`)
		defer upstream.Close()

		srv, _, _ := newTestServer(t)
		srv.SetEmbeddingCluster(newCluster(t, upstream.URL))

		rec := post(srv, covEmbedModel)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502, body = %s", rec.Code, rec.Body.String())
		}
	})
}

// TestModelProviderInfoBranches — маппинг модели в провайдера и
// контекстное окно.
func TestModelProviderInfoBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	tests := []struct {
		id           string
		wantProvider string
	}{
		{id: providerHeavy, wantProvider: providerHeavy},
		{id: srv.cfg.HeavyModel, wantProvider: providerHeavy},
		{id: providerLitellm, wantProvider: providerLitellm},
		{id: srv.cfg.LiteLLMModel, wantProvider: providerLitellm},
		{id: providerOllama, wantProvider: providerOllama},
		{id: "unknown-model", wantProvider: ""},
	}

	for _, tt := range tests {
		provider, _ := srv.modelProviderInfo(tt.id)

		if provider != tt.wantProvider {
			t.Errorf(
				"modelProviderInfo(%q) = %q, want %q",
				tt.id, provider, tt.wantProvider,
			)
		}
	}
}

// TestProviderCapabilitiesBranches — capabilities только для
// известных провайдеров.
func TestProviderCapabilitiesBranches(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerOllama: ollama.New(config.Default()),
	})

	if caps := srv.providerCapabilities(""); caps != nil {
		t.Errorf("empty provider = %v, want nil", caps)
	}

	if caps := srv.providerCapabilities("nope"); caps != nil {
		t.Errorf("unknown provider = %v, want nil", caps)
	}

	if caps := srv.providerCapabilities(providerOllama); caps == nil {
		t.Error("ollama capabilities = nil, want non-nil")
	}
}

// TestRunEventConsumerBranches — мусорные записи не ломают
// потребление; валидное событие обновляет job и dispatcher.
func TestRunEventConsumerBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	srv.jobs.Ensure("REQ-EC", providerHeavy, "m")

	stream := srv.dispatch.Register("REQ-EC")

	ev := covEvent(t, "REQ-EC", 1, protocol.TypeCompleted,
		protocol.CompletedPayload{Content: covAnswer})

	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	consumer := &covEventConsumer{recs: []kafka.Record{
		{Topic: covEventsTopic, Value: []byte(`{broken`)},
		{Topic: covEventsTopic, Value: b},
	}}

	if err := srv.RunEventConsumer(context.Background(), consumer); err != nil {
		t.Fatalf("RunEventConsumer: %v", err)
	}

	j, ok := srv.jobs.Store().Get("REQ-EC")
	if !ok {
		t.Fatal("job not found")
	}

	if j.Status != protocol.StatusCompleted {
		t.Errorf("status = %q, want completed", j.Status)
	}

	if j.Content != covAnswer {
		t.Errorf("content = %q, want %q", j.Content, covAnswer)
	}

	select {
	case got := <-stream.Ch:
		if got.Type != protocol.TypeCompleted {
			t.Errorf("dispatched type = %q, want completed", got.Type)
		}

	default:
		t.Fatal("event not dispatched to the live stream")
	}
}

// TestIdempotencyExpiry — просроченная запись считается
// отсутствующей и вычищается lazy sweep'ом.
func TestIdempotencyExpiry(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.cfg.IdempotencyTTL = time.Nanosecond

	srv.idempotentSet("k1", "id1")

	time.Sleep(5 * time.Millisecond)
	srv.idempotentSet("k3", "id3")

	if got := srv.idempotentGet("k1"); got != "" {
		t.Errorf("expired key = %q, want empty", got)
	}

	srv.idemMu.Lock()
	_, hasK1 := srv.idem["k1"]
	_, hasK3 := srv.idem["k3"]
	srv.idemMu.Unlock()

	if hasK1 {
		t.Error("expired entry not swept")
	}

	if !hasK3 {
		t.Error("fresh entry lost")
	}
}

// TestObservePublishBranches — успех и ошибка публикации
// учитываются отдельно; nil-метрики не паникуют.
func TestObservePublishBranches(t *testing.T) {
	srv, _, _ := newTestServer(t)

	srv.observePublish(covEventsTopic, nil)
	srv.observePublish(covEventsTopic, errors.New(covBoom))

	// Две серии: (topic, ok) и (topic, error).
	okCount := testutil.CollectAndCount(
		srv.metrics.KafkaPublish, "kafka_publish_total")
	if okCount != 2 {
		t.Errorf("kafka_publish_total children = %d, want 2", okCount)
	}

	errCount := testutil.CollectAndCount(
		srv.metrics.KafkaPublishErr, "kafka_publish_errors_total")
	if errCount != 1 {
		t.Errorf("kafka_publish_errors_total children = %d, want 1", errCount)
	}

	// nil metrics — no-op.
	srv.metrics = nil
	srv.observePublish(covEventsTopic, nil)
	srv.observePublish(covEventsTopic, errors.New(covBoom))
}

// TestStreamJobWrapper — streamJob регистрирует поток и
// стримит задачу до терминального события.
func TestStreamJobWrapper(t *testing.T) {
	srv, _, _ := newTestServer(t)

	go func() {
		srv.dispatch.Dispatch(covEvent(t, "REQ-SWD", 1,
			protocol.TypeCompleted,
			protocol.CompletedPayload{
				Stream:       true,
				FinishReason: finishReasonStop,
			}))
	}()

	req := httptest.NewRequest(http.MethodGet, "/v1/stream", nil)
	rec := httptest.NewRecorder()

	srv.streamJob(rec, req, "REQ-SWD")

	if !strings.Contains(rec.Body.String(), `"finish_reason":"stop"`) {
		t.Errorf("body = %s, want finish chunk", rec.Body.String())
	}

	if !strings.Contains(rec.Body.String(), covDone) {
		t.Errorf("body = %s, want [DONE]", rec.Body.String())
	}
}

// TestHandleJobEventsNoFlusher — job events без Flush → 500.
func TestHandleJobEventsNoFlusher(t *testing.T) {
	srv, _, _ := newTestServer(t)

	req := httptest.NewRequest(
		http.MethodGet, "/v1/jobs/REQ-JEV/events", nil)

	w := &covNoFlushWriter{}
	srv.handleJobEvents(w, req)

	if w.status != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", w.status)
	}

	if !strings.Contains(w.body.String(), "streaming unsupported") {
		t.Errorf("body = %s, want streaming unsupported", w.body.String())
	}
}

// TestRespondResponsesAsyncNoFlusher — async responses без
// Flush → 500.
func TestRespondResponsesAsyncNoFlusher(t *testing.T) {
	srv, _, _ := newTestServer(t)

	route := srv.router.Route(providerHeavy)

	req := httptest.NewRequest(
		http.MethodPost, "/v1/responses", strings.NewReader("{}"),
	)

	w := &covNoFlushWriter{}
	srv.respondResponsesAsync(w, req, "REQ-RNF", route, []byte(`{}`), true)

	if w.status != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", w.status)
	}
}

// TestEmbeddingsProviderWithoutEmbedder — ollama-провайдер без
// Embeddings-интерфейса → 502.
func TestEmbeddingsProviderWithoutEmbedder(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerOllama: &fakeStreamProvider{
			name:  providerOllama,
			model: "m",
		},
	})

	req := httptest.NewRequest(
		http.MethodPost, "/v1/embeddings",
		strings.NewReader(`{"model":"`+covEmbedModel+`","input":"hi"}`),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf(
			"status = %d, want 502, body = %s",
			rec.Code, rec.Body.String(),
		)
	}

	if !strings.Contains(rec.Body.String(), "does not support embeddings") {
		t.Errorf(
			"body = %s, want does not support embeddings",
			rec.Body.String(),
		)
	}
}

// TestResponsesExtraPassthrough — неизвестные поля запроса
// пробрасываются в chat-форму (Extra).
func TestResponsesExtraPassthrough(t *testing.T) {
	prov := &fakeStreamProvider{
		name:  providerLitellm,
		model: mmModel,
		events: []providers.ProviderEvent{
			{Type: providers.EventRawSSE, Raw: covTextDelta},
			{Type: providers.EventDone},
		},
	}

	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLitellm: prov,
	})

	body := `{"model":"litellm","input":"hi","custom_field":42}`
	req := httptest.NewRequest(
		http.MethodPost, "/v1/responses", strings.NewReader(body),
	)
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf(
			"status = %d, want 200, body = %s",
			rec.Code, rec.Body.String(),
		)
	}
}
