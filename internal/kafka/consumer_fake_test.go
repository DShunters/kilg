// SPDX-License-Identifier: Apache-2.0

package kafka

// consumer_fake_test.go — consumer-сценарии: юнит-проверки
// sessionHandler/consumeOnce на заглушках sarama-интерфейсов и
// полные session-циклы против stateful fake-брокера.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// --- заглушки sarama-интерфейсов consumer group ---

// fakeCGSession — ConsumerGroupSession-заглушка.
type fakeCGSession struct {
	ctx     context.Context
	marked  []*sarama.ConsumerMessage
	commits int
}

func (f *fakeCGSession) Claims() map[string][]int32 {
	return map[string][]int32{testTopic: {0}}
}

func (f *fakeCGSession) MemberID() string { return "fake-member" }

func (f *fakeCGSession) GenerationID() int32 { return 1 }

func (f *fakeCGSession) MarkOffset(string, int32, int64, string) {}

func (f *fakeCGSession) Commit() { f.commits++ }

func (f *fakeCGSession) ResetOffset(string, int32, int64, string) {}

func (f *fakeCGSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
	f.marked = append(f.marked, msg)
}

func (f *fakeCGSession) Context() context.Context { return f.ctx }

// fakeCGClaim — ConsumerGroupClaim-заглушка.
type fakeCGClaim struct {
	messages chan *sarama.ConsumerMessage
}

func (f *fakeCGClaim) Topic() string              { return testTopic }
func (f *fakeCGClaim) Partition() int32           { return 0 }
func (f *fakeCGClaim) InitialOffset() int64       { return 0 }
func (f *fakeCGClaim) HighWaterMarkOffset() int64 { return 0 }
func (f *fakeCGClaim) Messages() <-chan *sarama.ConsumerMessage {
	return f.messages
}

// fakeCG — ConsumerGroup-заглушка: перехватывает handler.
type fakeCG struct {
	handler sarama.ConsumerGroupHandler
	topics  []string
	err     error
}

func (f *fakeCG) Consume(
	_ context.Context,
	topics []string,
	handler sarama.ConsumerGroupHandler,
) error {
	f.topics = topics
	f.handler = handler

	return f.err
}

func (f *fakeCG) Errors() <-chan error { return nil }
func (f *fakeCG) Close() error         { return nil }

func (f *fakeCG) Pause(map[string][]int32)  {}
func (f *fakeCG) Resume(map[string][]int32) {}
func (f *fakeCG) PauseAll()                 {}
func (f *fakeCG) ResumeAll()                {}

// --- юнит-тесты sessionHandler ---

// TestSessionHandlerSetupCleanup — Setup/Cleanup возвращают nil.
func TestSessionHandlerSetupCleanup(t *testing.T) {
	h := &sessionHandler{}

	if err := h.Setup(nil); err != nil {
		t.Errorf("Setup: %v", err)
	}

	if err := h.Cleanup(nil); err != nil {
		t.Errorf("Cleanup: %v", err)
	}
}

// TestSessionHandlerConsumeClaimSuccess — сообщения обрабатываются,
// MarkMessage вызывается; после закрытия канала — nil.
func TestSessionHandlerConsumeClaimSuccess(t *testing.T) {
	var handled []Record

	h := &sessionHandler{
		handler: func(_ sarama.ConsumerGroupSession, rec *sarama.ConsumerMessage) error {
			handled = append(handled, Record{
				Topic:     rec.Topic,
				Key:       rec.Key,
				Value:     rec.Value,
				Offset:    rec.Offset,
				Partition: rec.Partition,
			})

			return nil
		},
	}

	messages := make(chan *sarama.ConsumerMessage, 2)
	messages <- &sarama.ConsumerMessage{
		Topic: testTopic, Key: []byte("k1"), Value: []byte("v1"), Offset: 7,
	}

	messages <- &sarama.ConsumerMessage{
		Topic: testTopic, Key: []byte("k2"), Value: []byte("v2"), Offset: 8,
	}

	close(messages)

	session := &fakeCGSession{ctx: context.Background()}
	claim := &fakeCGClaim{messages: messages}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim: %v", err)
	}

	if len(handled) != 2 {
		t.Fatalf("handled = %d, want 2", len(handled))
	}

	if handled[0].Offset != 7 || string(handled[0].Key) != "k1" {
		t.Errorf("record = %+v", handled[0])
	}

	// Голый sessionHandler не вызывает MarkMessage — это делает
	// обёртка consumeOnce (см. TestConsumeOncePassesHandlerAndTopic).
	if len(session.marked) != 0 {
		t.Errorf("marked = %d, want 0", len(session.marked))
	}
}

// TestSessionHandlerConsumeClaimHandlerError — ошибка handler'а
// прерывает claim без MarkMessage.
func TestSessionHandlerConsumeClaimHandlerError(t *testing.T) {
	sentinel := errors.New("boom")

	h := &sessionHandler{
		handler: func(sarama.ConsumerGroupSession, *sarama.ConsumerMessage) error {
			return sentinel
		},
	}

	messages := make(chan *sarama.ConsumerMessage, 1)
	messages <- &sarama.ConsumerMessage{Topic: testTopic}

	session := &fakeCGSession{ctx: context.Background()}
	claim := &fakeCGClaim{messages: messages}

	err := h.ConsumeClaim(session, claim)
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want sentinel", err)
	}

	if len(session.marked) != 0 {
		t.Errorf("marked = %d, want 0", len(session.marked))
	}
}

// TestSessionHandlerConsumeClaimContextDone — отмена session ctx
// прерывает claim.
func TestSessionHandlerConsumeClaimContextDone(t *testing.T) {
	h := &sessionHandler{
		handler: func(sarama.ConsumerGroupSession, *sarama.ConsumerMessage) error {
			t.Error("handler must not be called")

			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Пустой открытый канал: select обязан выбрать ctx.Done().
	messages := make(chan *sarama.ConsumerMessage)

	session := &fakeCGSession{ctx: ctx}
	claim := &fakeCGClaim{messages: messages}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim: %v", err)
	}
}

// TestConsumeOncePassesHandlerAndTopic — consumeOnce передаёт
// топик и handler в сессию; обёртка маппит ConsumerMessage в Record.
func TestConsumeOncePassesHandlerAndTopic(t *testing.T) {
	c := NewConsumer([]string{unusedBrokerAddr}, "grp", testTopic, "earliest")

	fake := &fakeCG{}

	var got Record

	appHandler := func(_ context.Context, rec Record) error {
		got = rec

		return nil
	}

	if err := c.consumeOnce(context.Background(), fake, appHandler); err != nil {
		t.Fatalf("consumeOnce: %v", err)
	}

	if len(fake.topics) != 1 || fake.topics[0] != testTopic {
		t.Errorf("topics = %v, want [%s]", fake.topics, testTopic)
	}

	h, ok := fake.handler.(*sessionHandler)
	if !ok {
		t.Fatalf("handler type = %T", fake.handler)
	}

	session := &fakeCGSession{ctx: context.Background()}

	messages := make(chan *sarama.ConsumerMessage, 1)
	messages <- &sarama.ConsumerMessage{
		Topic: testTopic, Key: []byte("k"), Value: []byte("v"),
		Offset: 3, Partition: 1,
	}

	close(messages)

	claim := &fakeCGClaim{messages: messages}

	if err := h.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("ConsumeClaim: %v", err)
	}

	if len(session.marked) != 1 {
		t.Fatalf("marked = %d, want 1", len(session.marked))
	}

	checkMappedRecord(t, got)
}

// checkMappedRecord проверяет, что обёртка consumeOnce маппит
// ConsumerMessage в Record без потерь полей.
func checkMappedRecord(t *testing.T, rec Record) {
	t.Helper()

	if rec.Topic != testTopic ||
		string(rec.Key) != "k" ||
		string(rec.Value) != "v" ||
		rec.Offset != 3 ||
		rec.Partition != 1 {
		t.Errorf("record = %+v", rec)
	}
}

// TestConsumeOnceError — ошибка сессии возвращается наружу.
func TestConsumeOnceError(t *testing.T) {
	c := NewConsumer([]string{unusedBrokerAddr}, "grp", testTopic, "earliest")

	sentinel := errors.New("session down")

	fake := &fakeCG{err: sentinel}

	err := c.consumeOnce(context.Background(), fake, func(context.Context, Record) error {
		return nil
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v", err)
	}
}

// --- юнит-тесты конфигурации consumer ---

// TestApplyConsumerTimeouts — таймауты применяются только при d > 0.
func TestApplyConsumerTimeouts(t *testing.T) {
	cfg := sarama.NewConfig()
	defaults := sarama.NewConfig()

	applyConsumerTimeouts(cfg, 0)

	if cfg.Net.ReadTimeout != defaults.Net.ReadTimeout {
		t.Error("zero timeout must keep sarama default")
	}

	applyConsumerTimeouts(cfg, 7*time.Second)

	if cfg.Net.ReadTimeout != 7*time.Second {
		t.Errorf("ReadTimeout = %v", cfg.Net.ReadTimeout)
	}

	if cfg.Net.WriteTimeout != 7*time.Second {
		t.Errorf("WriteTimeout = %v", cfg.Net.WriteTimeout)
	}
}

// TestSetFetchLimits — лимиты применяются только при n > 0.
func TestSetFetchLimits(t *testing.T) {
	cfg := sarama.NewConfig()

	defaults := cfg.Consumer.Fetch.Default

	setFetchLimits(cfg, 0)
	setFetchLimits(cfg, -5)

	if cfg.Consumer.Fetch.Default != defaults {
		t.Error("non-positive limit must keep sarama default")
	}

	setFetchLimits(cfg, 4096)

	if cfg.Consumer.Fetch.Default != 4096 {
		t.Errorf("Fetch.Default = %d", cfg.Consumer.Fetch.Default)
	}

	if cfg.Consumer.Fetch.Max != 4096 {
		t.Errorf("Fetch.Max = %d", cfg.Consumer.Fetch.Max)
	}
}

// TestConsumerCloseNoOp — Closeconsumer — no-op.
func TestConsumerCloseNoOp(t *testing.T) {
	c := NewConsumer([]string{unusedBrokerAddr}, "grp", testTopic, "earliest")

	if err := c.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// TestConsumerConsumeBadTLS — ошибка TLS-конфигурации.
func TestConsumerConsumeBadTLS(t *testing.T) {
	c := NewConsumer([]string{unusedBrokerAddr}, "grp", testTopic, "earliest")
	c.SetTLS(TLSConfig{Enabled: true, CAFile: badCAFile})

	err := c.Consume(context.Background(), func(context.Context, Record) error {
		return nil
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestConsumerConsumeBadBroker — ошибка создания consumer group.
func TestConsumerConsumeBadBroker(t *testing.T) {
	c := NewConsumer([]string{badBrokerAddr}, "grp", testTopic, "earliest")

	err := c.Consume(context.Background(), func(context.Context, Record) error {
		return nil
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestConsumerConsumeCanceledContext — отменённый ctx: сессия не
// стартует, Consume возвращает nil. Брокер валиден, т.к. Consume
// создаёт consumer group до проверки ctx.
func TestConsumerConsumeCanceledContext(t *testing.T) {
	fb := newFakeBroker(t)

	c := NewConsumer(fb.Brokers(), "grp", testTopic, "earliest")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	handled := 0

	err := c.Consume(ctx, func(context.Context, Record) error {
		handled++

		return nil
	})
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}

	if handled != 0 {
		t.Errorf("handled = %d, want 0", handled)
	}
}

// --- сценарии против fake-брокера ---

// TestConsumerConsumeFakeBroker — полная session: join, assignment,
// чтение записей, отмена ctx, LeaveGroup.
func TestConsumerConsumeFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)

	fb.addRecord(testTopic, "req-1", `{"n":1}`)
	fb.addRecord(testTopic, "req-2", `{"n":2}`)

	c := NewConsumer(fb.Brokers(), "test-group", testTopic, "earliest")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu      sync.Mutex
		got     []Record
		release = make(chan struct{})
	)

	handler := func(_ context.Context, rec Record) error {
		mu.Lock()

		got = append(got, rec)
		n := len(got)
		mu.Unlock()

		if n == 2 {
			close(release)
			cancel()
		}

		return nil
	}

	done := make(chan error, 1)

	go func() { done <- c.Consume(ctx, handler) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Consume timed out")
	}

	<-release

	mu.Lock()
	defer mu.Unlock()

	if len(got) != 2 {
		t.Fatalf("records = %d, want 2", len(got))
	}

	if string(got[0].Value) != `{"n":1}` || string(got[1].Value) != `{"n":2}` {
		t.Errorf("values = %q, %q", got[0].Value, got[1].Value)
	}
}

// TestConsumerConsumeHandlerErrorRetries — ошибка handler'а завершает
// session; Consume переподключается и перечитывает запись.
func TestConsumerConsumeHandlerErrorRetries(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "req-1", "payload")

	c := NewConsumer(fb.Brokers(), "retry-group", testTopic, "earliest")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu       sync.Mutex
		attempts int
	)

	handler := func(_ context.Context, _ Record) error {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()

		if n == 1 {
			return errors.New("first attempt fails")
		}

		cancel()

		return nil
	}

	done := make(chan error, 1)

	go func() { done <- c.Consume(ctx, handler) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Consume timed out")
	}

	mu.Lock()
	defer mu.Unlock()

	if attempts < 2 {
		t.Fatalf("attempts = %d, want >= 2 (retry after session error)", attempts)
	}
}

// TestConsumerConsumeCanceledDuringReconnectWait — отмена ctx во
// время ожидания переподключения прерывает Consume без ошибки.
func TestConsumerConsumeCanceledDuringReconnectWait(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "req-1", "payload")

	c := NewConsumer(fb.Brokers(), "wait-group", testTopic, "earliest")

	ctx, cancel := context.WithCancel(context.Background())

	handler := func(context.Context, Record) error {
		return errors.New("always fails")
	}

	done := make(chan error, 1)

	go func() { done <- c.Consume(ctx, handler) }()

	// Claim-ошибка завершает session (ErrSessionConsumeClaimExited);
	// ctx отменяем, пока sarama переподключается к новой session.
	time.Sleep(300 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Consume timed out")
	}
}

// TestConsumerConsumeJoinErrorReconnect — ошибка JoinGroup (не
// покрывается internal retry sarama) возвращает session ошибкой;
// Consume ждёт 2 секунды перед переподключением. Отмена ctx во
// время ожидания прерывает цикл переподключений.
func TestConsumerConsumeJoinErrorReconnect(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.joinErrCode = sarama.ErrInvalidRequest

	c := NewConsumer(fb.Brokers(), "join-err-group", testTopic, "earliest")

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- c.Consume(ctx, func(context.Context, Record) error { return nil })
	}()

	// Первая session падает сразу; вторая — через 2-секундный таймер.
	// Отменяем ctx во время ожидания второй переподключения.
	time.Sleep(2500 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Consume timed out")
	}
}

// TestConsumerConsumeAutoCommit — auto-commit коммитит offsets
// в broker state.
func TestConsumerConsumeAutoCommit(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "req-1", "v1")

	c := NewConsumer(fb.Brokers(), "commit-group", testTopic, "earliest")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumed := make(chan struct{}, 1)

	handler := func(_ context.Context, _ Record) error {
		select {
		case consumed <- struct{}{}:
		default:
		}

		return nil
	}

	done := make(chan error, 1)

	go func() { done <- c.Consume(ctx, handler) }()

	// Ждём хотя бы одно сообщение и первый auto-commit (интервал 1с).
	select {
	case <-consumed:
	case <-time.After(10 * time.Second):
		t.Fatal("no message consumed")
	}

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		if off, ok := fb.committedOffset("commit-group", testTopic, 0); ok && off >= 1 {
			break
		}

		time.Sleep(100 * time.Millisecond)
	}

	off, ok := fb.committedOffset("commit-group", testTopic, 0)
	if !ok {
		t.Fatal("offsets not committed")
	}

	if off < 1 {
		t.Errorf("committed offset = %d, want >= 1", off)
	}

	cancel()

	<-done
}
