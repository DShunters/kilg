// SPDX-License-Identifier: Apache-2.0

package kafka

// lag_fake_test.go — сценарии LagExporter против stateful
// fake-брокера плюс ветки Close/конструктора и ошибок скрейпа.

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestNewLagExporterFakeBroker — конструктор против fake-брокера;
// Close освобождает admin (ветка closer.Close()).
func TestNewLagExporterFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)

	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "test_lag_fake"},
		[]string{labelTopic, labelPartition},
	)

	exporter, err := NewLagExporter(
		fb.Brokers(),
		"",
		TLSConfig{},
		"lag-group",
		[]string{testTopic},
		gauge,
		slog.Default(),
	)
	if err != nil {
		t.Fatalf("NewLagExporter: %v", err)
	}

	if err = exporter.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNewLagExporterBadTLS — ошибка TLS-конфигурации.
func TestNewLagExporterBadTLS(t *testing.T) {
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "test_lag_bad_tls"},
		[]string{labelTopic, labelPartition},
	)

	_, err := NewLagExporter(
		[]string{unusedBrokerAddr},
		"",
		TLSConfig{Enabled: true, CAFile: badCAFile},
		"lag-group",
		[]string{testTopic},
		gauge,
		slog.Default(),
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestNewLagExporterBadBroker — ошибка создания клиента.
func TestNewLagExporterBadBroker(t *testing.T) {
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "test_lag_bad_broker"},
		[]string{labelTopic, labelPartition},
	)

	_, err := NewLagExporter(
		[]string{badBrokerAddr},
		"",
		TLSConfig{},
		"lag-group",
		[]string{testTopic},
		gauge,
		slog.Default(),
	)
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestLagExporterRunFakeBroker — периодический скрейп: lag
// вычисляется по committed offsets группы; Run завершается
// по отмене ctx.
func TestLagExporterRunFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "k1", "v1")
	fb.addRecord(testTopic, "k2", "v2")
	// Группа закоммитила offset 0 => lag = 2 - 0 = 2.
	fb.seedCommitted("lag-group", testTopic, 0, 0)

	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "test_lag_run"},
		[]string{labelTopic, labelPartition},
	)

	exporter, err := NewLagExporter(
		fb.Brokers(),
		"",
		TLSConfig{},
		"lag-group",
		[]string{testTopic},
		gauge,
		slog.Default(),
	)
	if err != nil {
		t.Fatalf("NewLagExporter: %v", err)
	}

	defer exporter.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	exporter.Run(ctx, 50*time.Millisecond)

	// Run вышел по отмене ctx; gauge содержит lag.
	if got := testutil.ToFloat64(gauge.WithLabelValues(testTopic, "0")); got != 2 {
		t.Errorf("lag = %v, want 2", got)
	}
}

// TestLagExporterCloseWithoutCloser — admin без Close(): Close
// возвращает nil (ветка !ok).
func TestLagExporterCloseWithoutCloser(t *testing.T) {
	exporter, _ := newTestLagExporter(
		&fakeLagClient{
			partitions: map[string][]int32{testTopic: {0}},
			offsets:    map[string]int64{testTopic: 5},
		},
		&fakeLagAdmin{resp: &sarama.OffsetFetchResponse{}},
	)

	if err := exporter.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// TestLagExporterScrapeTopicPartitionsError — ошибка Partitions:
// gauge не тронут.
func TestLagExporterScrapeTopicPartitionsError(t *testing.T) {
	exporter, gauge := newTestLagExporter(
		&fakeLagClient{err: errors.New("partitions boom")},
		&fakeLagAdmin{resp: &sarama.OffsetFetchResponse{}},
	)

	exporter.scrapeTopic(testTopic, &sarama.OffsetFetchResponse{})

	if n := testutil.CollectAndCount(gauge); n != 0 {
		t.Errorf("gauge samples = %d, want 0", n)
	}
}

// TestLagExporterScrapeTopicWatermarkError — ошибка GetOffset:
// partition пропускается, gauge не тронут.
func TestLagExporterScrapeTopicWatermarkError(t *testing.T) {
	exporter, gauge := newTestLagExporter(
		&fakeLagClient{
			partitions: map[string][]int32{testTopic: {0}},
			offsetErr:  errors.New("watermark boom"),
		},
		&fakeLagAdmin{resp: &sarama.OffsetFetchResponse{}},
	)

	exporter.scrapeTopic(testTopic, &sarama.OffsetFetchResponse{})

	if n := testutil.CollectAndCount(gauge); n != 0 {
		t.Errorf("gauge samples = %d, want 0", n)
	}
}

// TestComputeLagMissingTopic — в ответе нет блока топика:
// lag считается равным 0.
func TestComputeLagMissingTopic(t *testing.T) {
	resp := &sarama.OffsetFetchResponse{}

	if got := computeLag(resp, testTopic, 0, 100); got != 0 {
		t.Errorf("lag = %d, want 0", got)
	}
}
