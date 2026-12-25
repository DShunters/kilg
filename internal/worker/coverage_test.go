// coverage_test.go — тесты ошибочных веток worker-пайплайна:
// дефолты New, события done/error в handleProviderEvent, сбои
// публикации на каждом шаге (started/completed/DLQ), heartbeat,
// пустой key записи, context отмены во время ожидания слота и
// генерации, работа без метрик.

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// cov* constants — повторяемые литералы тестов (goconst).
const (
	covFutureType    = "future_type"
	covEventsTopic   = "llm.events"
	covRequestsTopic = "llm.requests"
	covDLQTopic      = "llm.dlq"
	covLatePublish   = "late publish to llm.events failed"
)

// blockingProvider holds the stream open until released or ctx
// cancellation.
type blockingProvider struct {
	release chan struct{}
}

func (p *blockingProvider) Complete(
	ctx context.Context,
	_ *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	defer close(events)

	select {
	case <-p.release:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

// concurrentConsumer invokes the handler for every record in a
// separate goroutine (to exercise the worker semaphore).
type concurrentConsumer struct {
	recs []kafka.Record
}

func (c *concurrentConsumer) Consume(
	ctx context.Context,
	handler func(context.Context, kafka.Record) error,
) error {
	errs := make(chan error, len(c.recs))

	for _, rec := range c.recs {
		rec := rec

		go func() { errs <- handler(ctx, rec) }()
	}

	var firstErr error

	for range c.recs {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

func (concurrentConsumer) Close() error { return nil }

// lateFailingProducer starts failing publishes to one topic after
// the first successful one (to hit heartbeat/late-step failures
// while the earlier publishes succeed).
type lateFailingProducer struct {
	mu        sync.Mutex
	inner     *kafka.FakeProducer
	failTopic string
	fails     bool
}

func (p *lateFailingProducer) Publish(
	ctx context.Context,
	topic string,
	key string,
	value []byte,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if topic == p.failTopic {
		if p.fails {
			return fmt.Errorf("late publish to %s failed", topic)
		}

		p.fails = true
	}

	return p.inner.Publish(ctx, topic, key, value)
}

func (p *lateFailingProducer) Close() error { return p.inner.Close() }

// nthFailingProducer fails publishes to one topic starting from the
// Nth one (1-based), so earlier steps succeed.
type nthFailingProducer struct {
	mu        sync.Mutex
	inner     *kafka.FakeProducer
	failTopic string
	failFrom  int
	n         int
}

func (p *nthFailingProducer) Publish(
	ctx context.Context,
	topic string,
	key string,
	value []byte,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if topic == p.failTopic {
		p.n++

		if p.n >= p.failFrom {
			return fmt.Errorf("publish #%d to %s failed", p.n, topic)
		}
	}

	return p.inner.Publish(ctx, topic, key, value)
}

func (p *nthFailingProducer) Close() error { return p.inner.Close() }

// TestNewAppliesDefaults — non-positive workers/maxRetry fall back
// to the documented defaults (2/3).
func TestNewAppliesDefaults(t *testing.T) {
	prod := kafka.NewFakeProducer()
	prov := &fakeProvider{}

	tests := []struct {
		name         string
		workers      int
		maxRetry     int
		wantWorkers  int
		wantMaxRetry int
	}{
		{name: "zeros", workers: 0, maxRetry: 0, wantWorkers: 2, wantMaxRetry: 3},
		{name: "negatives", workers: -5, maxRetry: -1, wantWorkers: 2, wantMaxRetry: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := New(prod, prov, testTopics(), testMetrics(), testLogger(),
				tt.workers, tt.maxRetry, 0)

			if w.workers != tt.wantWorkers {
				t.Errorf("workers = %d, want %d", w.workers, tt.wantWorkers)
			}

			if w.maxRetry != tt.wantMaxRetry {
				t.Errorf("maxRetry = %d, want %d", w.maxRetry, tt.wantMaxRetry)
			}
		})
	}
}

// TestStreamProviderCompileCheckStub — the documented stub must
// satisfy StreamProvider and return nil.
func TestStreamProviderCompileCheckStub(t *testing.T) {
	var sp StreamProvider = &streamProviderCompileCheck{}

	err := sp.Complete(context.Background(), &providers.ChatRequest{},
		make(chan providers.ProviderEvent))
	if err != nil {
		t.Errorf("stub Complete = %v, want nil", err)
	}
}

// TestHandleProviderEventBranches — done/error events produce no
// records; unknown types with empty Raw are dropped; unknown types
// with Raw are published as raw_sse.
func TestHandleProviderEventBranches(t *testing.T) {
	prod := kafka.NewFakeProducer()

	w := newTestWorker(t, prod, &fakeProvider{}, 1, 1, 0)

	req := testRequest("REQ-1", "m")

	cases := []providers.ProviderEvent{
		{Type: providers.EventDone},
		{Type: providers.EventError, Err: errors.New("boom")},
		{Type: covFutureType, Raw: ""},
		{Type: covFutureType, Raw: `{"delta":"x"}`},
	}

	for _, ev := range cases {
		agg := &streamAggregation{}
		seq := &seqCounter{}

		err := w.handleProviderEvent(context.Background(), req, seq,
			agg, ev)
		if err != nil {
			t.Fatalf("handleProviderEvent(%q): %v", ev.Type, err)
		}
	}

	// Done/error/empty-raw must not publish; only the unknown-raw
	// case produces exactly one raw_sse record.
	events := eventValues(t, prod, covEventsTopic)

	if len(events) != 1 {
		t.Fatalf("events = %d, want 1 (only unknown raw)", len(events))
	}

	if events[0].Type != protocol.TypeRawSSE {
		t.Errorf("type = %q, want raw_sse", events[0].Type)
	}
}

// TestRunOnceBadPayload — a valid-JSON-but-not-chat payload fails
// every attempt (retryable) and lands in the DLQ after maxRetry.
func TestRunOnceBadPayload(t *testing.T) {
	prod := kafka.NewFakeProducer()
	prov := &fakeProvider{}

	w := newTestWorker(t, prod, prov, 1, 2, 0)

	req := testRequest("REQ-BAD", "m")
	// Валидный JSON, но не chat-объект: buildProviderRequest падает,
	// а DLQ-запись (с raw payload внутри) успешно маршализуется.
	req.Payload = json.RawMessage(`42`)

	err := w.process(context.Background(), req)
	if err != nil {
		t.Fatalf("process: %v", err)
	}

	events := eventValues(t, prod, covEventsTopic)

	if len(events) != 1 {
		t.Fatalf("events = %d, want 1 (failed)", len(events))
	}

	if events[0].Type != protocol.TypeFailed {
		t.Errorf("type = %q, want failed", events[0].Type)
	}

	if prov.callCount() != 0 {
		t.Errorf("provider calls = %d, want 0", prov.callCount())
	}

	fp := failedPayloadOf(t, events[0])
	if !fp.Retryable {
		t.Error("payload decode error must be retryable")
	}

	if fp.Attempt != 2 {
		t.Errorf("attempt = %d, want 2 (maxRetry exhausted)", fp.Attempt)
	}

	dlq := prod.RecordsFor(covDLQTopic)

	if len(dlq) != 1 {
		t.Fatalf("dlq records = %d, want 1", len(dlq))
	}

	var rec protocol.DLQRecord
	if err := json.Unmarshal(dlq[0].Value, &rec); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if rec.Attempt != 2 {
		t.Errorf("dlq attempt = %d, want 2", rec.Attempt)
	}
}

// TestRunOncePublishFailures — producer failures on llm.events and
// llm.completed surface as runOnce errors with step context.
func TestRunOncePublishFailures(t *testing.T) {
	script := []providers.ProviderEvent{
		rawEvent(`{"choices":[{"delta":{"content":"ok"}}]}`),
		{Type: providers.EventDone},
	}

	tests := []struct {
		name      string
		failTopic string
		wantSub   string
	}{
		{
			name: "started event", failTopic: covEventsTopic,
			wantSub: "publish started event",
		},
		{
			name: "completion record", failTopic: "llm.completed",
			wantSub: "publish completion",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inner := kafka.NewFakeProducer()
			prod := &failingProducer{inner: inner, failTopic: tt.failTopic}
			prov := &fakeProvider{script: script}

			w := newTestWorker(t, prod, prov, 1, 1, 0)

			err := w.runOnce(context.Background(),
				testRequest("REQ-PUB", "m"), 1, &seqCounter{})
			if err == nil {
				t.Fatal("runOnce must return the publish error")
			}

			if !strings.Contains(err.Error(), tt.wantSub) {
				t.Errorf("err = %v, want %q", err, tt.wantSub)
			}
		})
	}
}

// TestConsumeStreamCancelled — ctx cancellation during a silent
// generation aborts the stream with context.Canceled.
func TestConsumeStreamCancelled(t *testing.T) {
	prod := kafka.NewFakeProducer()

	prov := &fakeProvider{delay: 5 * time.Second}

	w := newTestWorker(t, prod, prov, 1, 1, 0)

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	consumer := &fakeConsumer{records: []kafka.Record{
		{Topic: covRequestsTopic, Key: []byte("REQ-CANCEL"),
			Value: mustJSON(t, testRequest("REQ-CANCEL", "m"))},
	}}

	err := w.Run(ctx, consumer)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// TestHeartbeatPublishFailure — a failing events topic after the
// started event surfaces the heartbeat publish error.
func TestHeartbeatPublishFailure(t *testing.T) {
	inner := kafka.NewFakeProducer()
	prod := &lateFailingProducer{inner: inner, failTopic: covEventsTopic}

	prov := &fakeProvider{delay: 200 * time.Millisecond}

	w := newTestWorker(t, prod, prov, 1, 1, 20*time.Millisecond)

	err := w.runOnce(context.Background(), testRequest("REQ-HB", "m"),
		1, &seqCounter{})
	if err == nil {
		t.Fatal("runOnce must fail on heartbeat publish error")
	}

	if !strings.Contains(err.Error(), covLatePublish) {
		t.Errorf("err = %v, want late publish failure", err)
	}
}

// TestPublishDLQMarshalFailure — an unmarshalable Original payload
// makes the DLQ record unsalvageable: the failure is logged, the
// llm.failed record still lands.
func TestPublishDLQMarshalFailure(t *testing.T) {
	prod := kafka.NewFakeProducer()
	prov := &fakeProvider{err: errors.New("boom")}

	w := newTestWorker(t, prod, prov, 1, 1, 0)

	req := testRequest("REQ-DLQ-BAD", "m")
	req.Payload = json.RawMessage(`{"messages":[{"role":"user"`)

	err := w.process(context.Background(), req)
	if err != nil {
		t.Fatalf("process: %v", err)
	}

	if n := len(prod.RecordsFor("llm.failed")); n != 1 {
		t.Errorf("llm.failed records = %d, want 1", n)
	}

	if n := len(prod.RecordsFor(covDLQTopic)); n != 0 {
		t.Errorf("llm.dlq records = %d, want 0 (marshal error)", n)
	}
}

// TestPublishDLQPublishFailure — a failing DLQ topic is logged, not
// fatal for the pipeline.
func TestPublishDLQPublishFailure(t *testing.T) {
	inner := kafka.NewFakeProducer()
	prod := &failingProducer{inner: inner, failTopic: covDLQTopic}
	prov := &fakeProvider{err: errors.New("boom")}

	w := newTestWorker(t, prod, prov, 1, 1, 0)

	err := w.process(context.Background(), testRequest("REQ-DLQ-ERR", "m"))
	if err != nil {
		t.Fatalf("process: %v", err)
	}

	if n := len(inner.RecordsFor("llm.failed")); n != 1 {
		t.Errorf("llm.failed records = %d, want 1", n)
	}
}

// TestHandleInvalidRequestPublishFailure — a record without a key
// gets a synthetic request id; a failing DLQ topic then propagates
// the error so the message is not marked.
func TestHandleInvalidRequestPublishFailure(t *testing.T) {
	inner := kafka.NewFakeProducer()
	prod := &failingProducer{inner: inner, failTopic: covDLQTopic}

	w := newTestWorker(t, prod, &fakeProvider{}, 1, 1, 0)

	rec := kafka.Record{
		Topic:     covRequestsTopic,
		Key:       nil,
		Value:     []byte(`{broken`),
		Partition: 3,
		Offset:    42,
	}

	err := w.handleInvalidRequest(context.Background(), rec,
		errors.New("parse failed"))
	if err == nil {
		t.Fatal("handleInvalidRequest must propagate the DLQ failure")
	}

	if !strings.Contains(err.Error(), covDLQTopic) {
		t.Errorf("err = %v, want dlq failure", err)
	}
}

// TestHandleInvalidRequestSyntheticID — without a key the DLQ
// record uses the topic/partition/offset id.
func TestHandleInvalidRequestSyntheticID(t *testing.T) {
	prod := kafka.NewFakeProducer()

	w := newTestWorker(t, prod, &fakeProvider{}, 1, 1, 0)

	rec := kafka.Record{
		Topic:     covRequestsTopic,
		Key:       nil,
		Value:     []byte(`{broken`),
		Partition: 1,
		Offset:    7,
	}

	err := w.handleInvalidRequest(context.Background(), rec,
		errors.New("parse failed"))
	if err != nil {
		t.Fatalf("handleInvalidRequest: %v", err)
	}

	dlq := prod.RecordsFor(covDLQTopic)

	if len(dlq) != 1 {
		t.Fatalf("dlq records = %d, want 1", len(dlq))
	}

	var dlqRec protocol.DLQRecord
	if err := json.Unmarshal(dlq[0].Value, &dlqRec); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if dlqRec.RequestID != "llm.requests/1/7" {
		t.Errorf("request_id = %q, want synthetic id", dlqRec.RequestID)
	}
}

// TestWorkerWithoutMetrics — the worker must run end-to-end with
// nil metrics (no panics, pipeline intact).
func TestWorkerWithoutMetrics(t *testing.T) {
	prod := kafka.NewFakeProducer()
	prov := &fakeProvider{script: successScript()}

	w := New(prod, prov, testTopics(), nil, testLogger(), 1, 1, 0)

	if err := w.process(context.Background(),
		testRequest("REQ-NOMETRICS", "m")); err != nil {
		t.Fatalf("process: %v", err)
	}

	events := eventValues(t, prod, covEventsTopic)

	if len(events) < 2 {
		t.Fatalf("events = %d, want >= 2", len(events))
	}

	if events[len(events)-1].Type != protocol.TypeCompleted {
		t.Errorf("last type = %q, want completed",
			events[len(events)-1].Type)
	}
}

// TestObserveTokensEdges — nil/malformed usage is ignored; both
// reasoning token formats are counted.
func TestObserveTokensEdges(t *testing.T) {
	w := newTestWorker(t, nil, &fakeProvider{}, 1, 1, 0)

	// nil and malformed usage must not panic.
	w.observeTokens(nil)
	w.observeTokens([]byte(`{broken`))

	w.observeTokens([]byte(
		`{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8,` +
			`"reasoning_tokens":2}`))

	w.observeTokens([]byte(
		`{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8,` +
			`"completion_tokens_details":{"reasoning_tokens":4}}`))

	if got := testutil.ToFloat64(w.metrics.TokensTotal.
		WithLabelValues("prompt")); got != 6 {
		t.Errorf("prompt tokens = %v, want 6", got)
	}

	if got := testutil.ToFloat64(w.metrics.ReasoningTokens); got != 6 {
		t.Errorf("reasoning tokens = %v, want 6", got)
	}
}

// TestRunSemaphoreWaitCancel — with a single worker slot, the
// second request waits on the semaphore; session cancellation
// releases it with context.Canceled.
func TestRunSemaphoreWaitCancel(t *testing.T) {
	prod := kafka.NewFakeProducer()
	prov := &blockingProvider{release: make(chan struct{})}

	w := newTestWorker(t, prod, prov, 1, 1, 0)

	ctx, cancel := context.WithCancel(context.Background())

	recs := []kafka.Record{
		{Topic: covRequestsTopic, Key: []byte("REQ-A"),
			Value: mustJSON(t, testRequest("REQ-A", "m"))},
		{Topic: covRequestsTopic, Key: []byte("REQ-B"),
			Value: mustJSON(t, testRequest("REQ-B", "m"))},
	}

	consumer := &concurrentConsumer{recs: recs}

	done := make(chan error, 1)

	go func() { done <- w.Run(ctx, consumer) }()

	// Let the first request take the slot; the second waits on the
	// semaphore. Cancellation releases the waiter, then the blocked
	// provider lets the first request finish.
	time.Sleep(100 * time.Millisecond)
	cancel()
	close(prov.release)

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

// TestLateEventsFailures — the events topic dies after the started
// publish: each later publish step surfaces its own error context.
func TestLateEventsFailures(t *testing.T) {
	tests := []struct {
		name    string
		script  []providers.ProviderEvent
		provErr error
		wantSub string
	}{
		{
			name: "raw event publish",
			script: []providers.ProviderEvent{
				rawEvent(`{"choices":[{"delta":{"content":"ok"}}]}`),
				{Type: providers.EventDone},
			},
			wantSub: covLatePublish,
		},
		{
			name: "unknown type publish",
			script: []providers.ProviderEvent{
				{Type: covFutureType, Raw: `{"x":1}`},
				{Type: providers.EventDone},
			},
			wantSub: covLatePublish,
		},
		{
			name:    "completed event publish",
			script:  []providers.ProviderEvent{{Type: providers.EventDone}},
			wantSub: covLatePublish,
		},
		{
			name:    "failed event publish",
			provErr: errors.New("boom"),
			wantSub: "publish failed event",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inner := kafka.NewFakeProducer()
			prod := &lateFailingProducer{
				inner: inner, failTopic: covEventsTopic,
			}

			prov := &fakeProvider{script: tt.script, err: tt.provErr}

			w := newTestWorker(t, prod, prov, 1, 1, 0)

			err := w.process(context.Background(),
				testRequest("REQ-LATE", "m"))
			if err == nil {
				t.Fatal("process must return the publish error")
			}

			if !strings.Contains(err.Error(), tt.wantSub) {
				t.Errorf("err = %v, want %q", err, tt.wantSub)
			}
		})
	}
}

// TestCompletedEventPublishFailure — the events topic dies exactly
// at the terminal completed publish: runOnce reports the step.
func TestCompletedEventPublishFailure(t *testing.T) {
	inner := kafka.NewFakeProducer()
	prod := &nthFailingProducer{
		inner: inner, failTopic: covEventsTopic, failFrom: 3,
	}

	script := []providers.ProviderEvent{
		rawEvent(`{"choices":[{"delta":{"content":"ok"}}]}`),
		{Type: providers.EventDone},
	}

	prov := &fakeProvider{script: script}

	w := newTestWorker(t, prod, prov, 1, 1, 0)

	// started=#1, raw=#2 succeed; completed=#3 fails. The subsequent
	// failed event (#4) fails too, so process surfaces the terminal
	// publish error.
	err := w.process(context.Background(), testRequest("REQ-LATE2", "m"))
	if err == nil {
		t.Fatal("process must return the publish error")
	}

	if !strings.Contains(err.Error(), "publish failed event") {
		t.Errorf("err = %v, want failed event publish error", err)
	}
}

// TestQueueMetricsObserved — a request with CreatedAt produces a
// queue-duration observation (AUD-34).
func TestQueueMetricsObserved(t *testing.T) {
	prod := kafka.NewFakeProducer()
	prov := &fakeProvider{script: successScript()}

	w := newTestWorker(t, prod, prov, 1, 1, 0)

	req := testRequest("REQ-QUEUE", "m")
	req.CreatedAt = time.Now().Add(-time.Second)

	if err := w.process(context.Background(), req); err != nil {
		t.Fatalf("process: %v", err)
	}

	n := testutil.CollectAndCount(
		w.metrics.QueueDur, "llm_queue_duration_seconds")

	if n != 1 {
		t.Errorf("queue duration samples = %d, want 1", n)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()

	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return data
}
