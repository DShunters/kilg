// SPDX-License-Identifier: Apache-2.0

package kafka

// client_fake_test.go — сценарии client/admin-уровня против
// stateful fake-брокера (fake_broker_test.go).

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// TestNewClientFakeBroker — NewClient + metadata roundtrip.
func TestNewClientFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)

	client, err := NewClient(fb.Brokers())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	defer client.Close()

	topics, err := client.Topics()
	if err != nil {
		t.Fatalf("Topics: %v", err)
	}

	found := false

	for _, name := range topics {
		if name == testTopic {
			found = true
		}
	}

	if !found {
		t.Errorf("topics = %v, want %s", topics, testTopic)
	}
}

// TestNewClientWithRewriteFakeBroker — rewrite-спека не ломает
// подключение к fake-брокеру.
func TestNewClientWithRewriteFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)

	client, err := NewClientWithRewrite(fb.Brokers(), "127.0.0.1:1=127.0.0.1:2")
	if err != nil {
		t.Fatalf("NewClientWithRewrite: %v", err)
	}

	defer client.Close()
}

// TestNewClientWithTLSFakeBroker — TLS-конфиг проходит apply;
// без TLS-брокера проверяем только успешное создание клиента
// (plaintext fake-брокер), т.е. tlsCfg.apply не мешает.
func TestNewClientWithTLSFakeBrokerDisabledTLS(t *testing.T) {
	fb := newFakeBroker(t)

	client, err := NewClientWithTLS(fb.Brokers(), "", TLSConfig{})
	if err != nil {
		t.Fatalf("NewClientWithTLS: %v", err)
	}

	defer client.Close()
}

// TestNewClientBadBroker — ошибка создания клиента.
func TestNewClientBadBroker(t *testing.T) {
	_, err := NewClient([]string{badBrokerAddr})
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestClusterInfoFakeBroker — успешный зонд: брокеры и топики.
func TestClusterInfoFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 2)

	snap, err := ClusterInfo(fb.Brokers(), TLSConfig{}, 0)
	if err != nil {
		t.Fatalf("ClusterInfo: %v", err)
	}

	if len(snap.Brokers) != 1 {
		t.Fatalf("brokers = %v, want 1", snap.Brokers)
	}

	if !snap.Brokers[0].Connected {
		t.Error("broker must be connected")
	}

	if snap.Brokers[0].ID != 1 {
		t.Errorf("broker id = %d", snap.Brokers[0].ID)
	}

	found := false

	for _, name := range snap.Topics {
		if name == testTopic {
			found = true
		}
	}

	if !found {
		t.Errorf("topics = %v, want %s", snap.Topics, testTopic)
	}
}

// TestEnsureTopicsFakeBroker — создание топиков через admin.
func TestEnsureTopicsFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)

	topics := Topics{
		Requests:  testTopic,
		Events:    eventsTopic,
		Completed: completedTopic,
		Failed:    failedTopic,
		DLQ:       dlqTopic,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := EnsureTopics(ctx, fb.Brokers(), topics, 3, 1); err != nil {
		t.Fatalf("EnsureTopics: %v", err)
	}

	got := fb.topicNames()

	if len(got) != len(topics.All()) {
		t.Fatalf("topics created = %v, want %v", got, topics.All())
	}

	// Повторный вызов: все топики уже существуют — skip-ветка.
	if err := EnsureTopics(ctx, fb.Brokers(), topics, 3, 1); err != nil {
		t.Fatalf("EnsureTopics second call: %v", err)
	}
}

// TestEnsureTopicsBadBroker — ошибка admin-клиента.
func TestEnsureTopicsBadBroker(t *testing.T) {
	err := EnsureTopics(
		context.Background(),
		[]string{badBrokerAddr},
		Topics{Requests: "t"},
		1,
		1,
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestEnsureTopicsCanceledContext — отменённый ctx прерывает цикл.
func TestEnsureTopicsCanceledContext(t *testing.T) {
	fb := newFakeBroker(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := EnsureTopics(ctx, fb.Brokers(), Topics{Requests: "t"}, 1, 1)
	if err == nil {
		t.Fatal("expected context error")
	}
}

// TestEnsureTopicMaxBytesFakeBroker — поднятие max.message.bytes
// и идемпотентность повторного вызова.
func TestEnsureTopicMaxBytesFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)

	topics := Topics{
		Requests:  testTopic,
		Events:    eventsTopic,
		Completed: completedTopic,
		Failed:    failedTopic,
		DLQ:       dlqTopic,
	}

	for _, name := range topics.All() {
		fb.ensureTopic(name, 1)
	}

	ctx := context.Background()
	target := int64(10 * 1024 * 1024)

	if err := EnsureTopicMaxBytes(ctx, fb.Brokers(), topics, target, "", TLSConfig{}); err != nil {
		t.Fatalf("EnsureTopicMaxBytes: %v", err)
	}

	for _, name := range topics.All() {
		// Конфиг должен быть записан в состояние брокера.
		fb.mu.Lock()
		v := fb.topics[name].configs[maxMessageBytesKey]
		fb.mu.Unlock()

		if v != "10485760" {
			t.Errorf("%s: %s = %q", name, maxMessageBytesKey, v)
		}
	}

	// Повторный вызов — идемпотентен (значение уже достаточно).
	if err := EnsureTopicMaxBytes(ctx, fb.Brokers(), topics, target, "", TLSConfig{}); err != nil {
		t.Fatalf("EnsureTopicMaxBytes second: %v", err)
	}
}

// TestEnsureTopicMaxBytesCanceledContext — отменённый ctx.
func TestEnsureTopicMaxBytesCanceledContext(t *testing.T) {
	fb := newFakeBroker(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := EnsureTopicMaxBytes(ctx, fb.Brokers(), Topics{Requests: "t"}, 1024, "", TLSConfig{})
	if err == nil {
		t.Fatal("expected context error")
	}
}

// TestEnsureTopicMaxBytesUnknownTopicSkipped — топик без описания
// (error code) пропускается.
func TestEnsureTopicMaxBytesUnknownTopicSkipped(t *testing.T) {
	fb := newFakeBroker(t)
	// Топик намеренно не создан: DescribeConfigs вернёт error code.

	err := EnsureTopicMaxBytes(
		context.Background(),
		fb.Brokers(),
		Topics{Requests: "missing"},
		1024,
		"",
		TLSConfig{},
	)
	if err != nil {
		t.Fatalf("EnsureTopicMaxBytes: %v", err)
	}
}

// TestNewClientWithTLSBadTLS — ошибка применения TLS-конфига.
func TestNewClientWithTLSBadTLS(t *testing.T) {
	fb := newFakeBroker(t)

	_, err := NewClientWithTLS(fb.Brokers(), "", TLSConfig{
		Enabled: true,
		CAFile:  badCAFile,
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestEnsureTopicsWithTLSBadTLS — ошибка применения TLS-конфига
// admin-клиента.
func TestEnsureTopicsWithTLSBadTLS(t *testing.T) {
	err := EnsureTopicsWithTLS(
		context.Background(),
		[]string{badBrokerAddr},
		Topics{Requests: "t"},
		1,
		1,
		"",
		TLSConfig{Enabled: true, CAFile: badCAFile},
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestEnsureTopicsCreateError — ошибка создания топика (отличная
// от ErrTopicAlreadyExists) прерывает EnsureTopics.
func TestEnsureTopicsCreateError(t *testing.T) {
	fb := newFakeBroker(t)
	fb.createErrCode = sarama.ErrInvalidRequest

	err := EnsureTopics(
		context.Background(),
		fb.Brokers(),
		Topics{Requests: "brand-new-topic"},
		1,
		1,
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestEnsureTopicMaxBytesBadTLS — ошибка применения TLS-конфига.
func TestEnsureTopicMaxBytesBadTLS(t *testing.T) {
	err := EnsureTopicMaxBytes(
		context.Background(),
		[]string{badBrokerAddr},
		Topics{Requests: "t"},
		1024,
		"",
		TLSConfig{Enabled: true, CAFile: badCAFile},
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestEnsureTopicMaxBytesBadBroker — ошибка admin-клиента.
func TestEnsureTopicMaxBytesBadBroker(t *testing.T) {
	err := EnsureTopicMaxBytes(
		context.Background(),
		[]string{badBrokerAddr},
		Topics{Requests: "t"},
		1024,
		"",
		TLSConfig{},
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestEnsureTopicMaxBytesAlterError — ошибка AlterConfig прерывает
// поднятие max.message.bytes.
func TestEnsureTopicMaxBytesAlterError(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.alterErrCode = sarama.ErrInvalidRequest

	err := EnsureTopicMaxBytes(
		context.Background(),
		fb.Brokers(),
		Topics{Requests: testTopic},
		10*1024*1024,
		"",
		TLSConfig{},
	)
	if err == nil {
		t.Fatal("expected error")
	}
}
