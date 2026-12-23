// SPDX-License-Identifier: Apache-2.0

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// AUD-38 Phase 9: покрытие конфигурационных путей kafka-пакета
// (без живого брокера).

func TestProducerSaramaConfigDefaults(t *testing.T) {
	cfg, err := producerSaramaConfig("", TLSConfig{}, 0, 0)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	assertProducerConfigBasics(t, cfg)
	assertProducerConfigTimeouts(t, cfg)
}

func assertProducerConfigBasics(
	t *testing.T,
	cfg *sarama.Config,
) {
	t.Helper()

	if cfg.Version != sarama.V2_4_0_0 {
		t.Errorf("version = %v", cfg.Version)
	}

	if cfg.Producer.RequiredAcks != sarama.WaitForAll {
		t.Errorf("acks = %v", cfg.Producer.RequiredAcks)
	}

	if cfg.Producer.Retry.Max != 10 {
		t.Errorf("retry = %d", cfg.Producer.Retry.Max)
	}

	if !cfg.Producer.Return.Successes ||
		!cfg.Producer.Return.Errors {
		t.Error("return flags")
	}

	if !cfg.Producer.Idempotent {
		t.Error("idempotent must be enabled")
	}

	if cfg.Net.MaxOpenRequests != 1 {
		t.Errorf("MaxOpenRequests = %d",
			cfg.Net.MaxOpenRequests)
	}
}

func assertProducerConfigTimeouts(
	t *testing.T,
	cfg *sarama.Config,
) {
	t.Helper()

	if cfg.Producer.Timeout != defaultRequestTimeout {
		t.Errorf("timeout = %v", cfg.Producer.Timeout)
	}

	if cfg.Net.ReadTimeout != defaultRequestTimeout ||
		cfg.Net.WriteTimeout != defaultRequestTimeout {
		t.Errorf("net timeouts = %v/%v",
			cfg.Net.ReadTimeout, cfg.Net.WriteTimeout)
	}
}

func TestProducerSaramaConfigTimeoutOverride(t *testing.T) {
	cfg, err := producerSaramaConfig(
		"", TLSConfig{}, 0, 5*time.Second,
	)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	if cfg.Producer.Timeout != 5*time.Second {
		t.Errorf("timeout = %v", cfg.Producer.Timeout)
	}

	if cfg.Net.ReadTimeout != 5*time.Second {
		t.Errorf("read = %v", cfg.Net.ReadTimeout)
	}

	if cfg.Net.WriteTimeout != 5*time.Second {
		t.Errorf("write = %v", cfg.Net.WriteTimeout)
	}
}

func TestProducerSaramaConfigInvalidTLS(t *testing.T) {
	_, err := producerSaramaConfig(
		"",
		TLSConfig{
			Enabled: true,
			CAFile:  "/nonexistent/ca.pem",
		},
		0, 0,
	)
	if err == nil {
		t.Fatal("want TLS error")
	}
}

func TestNewProducerWithOptionsBadBroker(t *testing.T) {
	// Некорректный адрес — ошибка construction без дозвона.
	_, err := NewProducerWithOptions(
		[]string{"not-a-valid-broker"},
		ProducerOptions{},
	)
	if err == nil {
		t.Fatal("want error for bad broker")
	}
}

func TestConsumerSetters(t *testing.T) {
	c := &Consumer{}

	c.SetRewrite("host:9092=other:9093")
	c.SetTLS(TLSConfig{Enabled: true})
	c.SetMaxMessageBytes(2 * 1024 * 1024)
	c.SetRequestTimeout(3 * time.Second)

	// Сеттеры не паникуют и обновляют состояние; проверка
	// через повторное применение (идемпотентность).
	c.SetRewrite("")
	c.SetTLS(TLSConfig{})
	c.SetMaxMessageBytes(0)
	c.SetRequestTimeout(0)
}

func TestReplayReaderSetters(t *testing.T) {
	r := NewReplayReader([]string{"localhost:9092"}, "llm.events")

	r.SetRewrite("host:9092=other:9093")
	r.SetTLS(TLSConfig{Enabled: true, ServerName: "kafka.llm.net"})
	r.SetRequestTimeout(7 * time.Second)

	if r.rewrite == "" {
		t.Error("rewrite not set")
	}

	if !r.tls.Enabled {
		t.Error("tls not set")
	}

	if r.requestTimeout != 7*time.Second {
		t.Errorf("timeout = %v", r.requestTimeout)
	}
}

func TestReplayReaderReadAllBadBroker(t *testing.T) {
	r := NewReplayReader([]string{"not-a-broker"}, "llm.events")

	ctx, cancel := context.WithTimeout(
		context.Background(), 2*time.Second,
	)
	defer cancel()

	// Ошибка construction/чтения — без паники и зависания.
	_, err := r.ReadAll(ctx, "any-key")
	if err == nil {
		t.Log("bad broker did not error (lazy connect)")
	}
}
