// SPDX-License-Identifier: Apache-2.0

package kafka

// producer_fake_test.go — producer-сценарии против stateful
// fake-брокера плюс ветки ошибок конструкторов.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// TestNewProducerFakeBroker — полный цикл: конструктор, Publish,
// Close против fake-брокера.
func TestNewProducerFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic("llm.requests", 1)

	p, err := NewProducer(fb.Brokers())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err = p.Publish(ctx, "llm.requests", "req-1", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	if err = p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNewProducerVariantsFakeBroker — делегаты NewProducerWithRewrite
// и NewProducerWithTLS работают против fake-брокера.
func TestNewProducerVariantsFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic("llm.requests", 1)

	ctx := context.Background()

	p1, err := NewProducerWithRewrite(fb.Brokers(), "127.0.0.1:1=127.0.0.1:2")
	if err != nil {
		t.Fatalf("NewProducerWithRewrite: %v", err)
	}

	if err = p1.Publish(ctx, "llm.requests", "k", []byte("v")); err != nil {
		t.Fatalf("Publish rewrite: %v", err)
	}

	if err = p1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	p2, err := NewProducerWithTLS(fb.Brokers(), "", TLSConfig{})
	if err != nil {
		t.Fatalf("NewProducerWithTLS: %v", err)
	}

	if err = p2.Publish(ctx, "llm.requests", "k", []byte("v")); err != nil {
		t.Fatalf("Publish tls: %v", err)
	}

	if err = p2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNewProducerWithOptionsFakeBroker — полный набор опций
// (MaxMessageBytes, RequestTimeout) против fake-брокера.
func TestNewProducerWithOptionsFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic("llm.requests", 1)

	p, err := NewProducerWithOptions(fb.Brokers(), ProducerOptions{
		MaxMessageBytes: 4 * 1024 * 1024,
		RequestTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewProducerWithOptions: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err = p.Publish(ctx, "llm.requests", "k", []byte("v")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	if err = p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNewProducerBadBroker — ошибка создания async producer.
func TestNewProducerBadBroker(t *testing.T) {
	bad := []string{badBrokerAddr}

	if _, err := NewProducer(bad); err == nil {
		t.Error("NewProducer: expected error")
	}

	if _, err := NewProducerWithRewrite(bad, ""); err == nil {
		t.Error("NewProducerWithRewrite: expected error")
	}

	if _, err := NewProducerWithTLS(bad, "", TLSConfig{}); err == nil {
		t.Error("NewProducerWithTLS: expected error")
	}

	if _, err := NewProducerWithOptions(bad, ProducerOptions{}); err == nil {
		t.Error("NewProducerWithOptions: expected error")
	}
}

// TestPublishBrokerError — ошибка broker-а возвращётся из Publish.
func TestPublishBrokerError(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic("poison", 1)
	fb.produceErrCode = sarama.ErrInvalidMessage

	p, err := NewProducer(fb.Brokers())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = p.Publish(ctx, "poison", "k", []byte("v"))
	if err == nil {
		t.Fatal("expected publish error")
	}

	if !errors.Is(err, sarama.ErrInvalidMessage) {
		t.Errorf("err = %v, want ErrInvalidMessage", err)
	}
}

// TestPublishContextCanceled — отмена ctx во время ожидания
// подтверждения возвращает ctx.Err().
func TestPublishContextCanceled(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic("llm.requests", 1)
	// Задержка ответа produce: ctx отменяется раньше.
	fb.produceDelay = 500 * time.Millisecond

	p, err := NewProducer(fb.Brokers())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err = p.Publish(ctx, "llm.requests", "k", []byte("v"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want DeadlineExceeded", err)
	}
}

// TestProducerCloseWithoutPublish — Close сразу после создания
// (без in-flight сообщений).
//
// Повторный Close не вызываем: sarama asyncProducer не идемпотентен
// (второй shutdown шлёт сообщение в закрытый канал).
func TestProducerCloseWithoutPublish(t *testing.T) {
	fb := newFakeBroker(t)

	p, err := NewProducer(fb.Brokers())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	if err = p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNewProducerWithOptionsBadTLS — ошибка применения
// TLS-конфига в NewProducerWithOptions.
func TestNewProducerWithOptionsBadTLS(t *testing.T) {
	fb := newFakeBroker(t)

	_, err := NewProducerWithOptions(fb.Brokers(), ProducerOptions{
		TLS: TLSConfig{Enabled: true, CAFile: badCAFile},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}
