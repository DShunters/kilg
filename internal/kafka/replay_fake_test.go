// SPDX-License-Identifier: Apache-2.0

package kafka

// replay_fake_test.go — сценарии ReplayReader.ReadAll против
// stateful fake-брокера и ветки ошибок.

import (
	"context"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// TestReplayReaderReadAllFakeBroker — чтение всех записей по ключу
// из начала топика.
func TestReplayReaderReadAllFakeBroker(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)

	fb.addRecord(testTopic, "job-1", "v1")
	fb.addRecord(testTopic, "other", "skip-me")
	fb.addRecord(testTopic, "job-1", "v2")
	fb.addRecord(testTopic, "job-2", "other-key")

	r := NewReplayReader(fb.Brokers(), testTopic)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recs, err := r.ReadAll(ctx, "job-1")
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if len(recs) != 2 {
		t.Fatalf("records = %d, want 2", len(recs))
	}

	if string(recs[0].Value) != "v1" || string(recs[1].Value) != "v2" {
		t.Errorf("values = %q, %q", recs[0].Value, recs[1].Value)
	}

	if recs[0].Offset != 0 || recs[1].Offset != 2 {
		t.Errorf("offsets = %d, %d, want 0, 2", recs[0].Offset, recs[1].Offset)
	}
}

// TestReplayReaderReadAllCanceledContext — отменённый ctx прерывает
// чтение partition (ReadAll ошибки goroutine не возвращает).
func TestReplayReaderReadAllCanceledContext(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "job-1", "v1")
	// Задержка fetch: сообщение не успевает прийти до ctx.Done,
	// выборка в select детерминирована.
	fb.fetchDelay = 500 * time.Millisecond

	r := NewReplayReader(fb.Brokers(), testTopic)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	recs, err := r.ReadAll(ctx, "job-1")
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if len(recs) != 0 {
		t.Errorf("records = %d, want 0", len(recs))
	}
}

// TestReplayReaderReadAllGetOffsetError — ошибка GetOffset (ListOffsets)
// прерывает чтение partition; ReadAll ошибки goroutine не возвращает.
func TestReplayReaderReadAllGetOffsetError(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "job-1", "v1")
	fb.listOffsetsErr = sarama.ErrUnknownTopicOrPartition

	r := NewReplayReader(fb.Brokers(), testTopic)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recs, err := r.ReadAll(ctx, "job-1")
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if len(recs) != 0 {
		t.Errorf("records = %d, want 0", len(recs))
	}
}

// TestReplayReaderReadAllBadTLS — ошибка TLS-конфигурации.
func TestReplayReaderReadAllBadTLS(t *testing.T) {
	r := NewReplayReader([]string{unusedBrokerAddr}, testTopic)
	r.SetTLS(TLSConfig{Enabled: true, CAFile: badCAFile})

	_, err := r.ReadAll(context.Background(), "job-1")
	if err == nil {
		t.Fatal("expected error")
	}
}

// TestReplayReaderReadAllRequestTimeout — SetRequestTimeout
// применяется в ReadAll.
func TestReplayReaderReadAllRequestTimeout(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)

	r := NewReplayReader(fb.Brokers(), testTopic)
	r.SetRequestTimeout(5 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recs, err := r.ReadAll(ctx, "missing-key")
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if len(recs) != 0 {
		t.Errorf("records = %d, want 0", len(recs))
	}
}

// TestReplayReaderReadAllIdleTimeout — записи есть, но fetch
// запаздывает дольше idle-таймера: readPartition завершается по
// ветке timeout.C (partition «догнал»).
func TestReplayReaderReadAllIdleTimeout(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)
	fb.addRecord(testTopic, "job-1", "v1")
	// Задержка больше idle-таймера (300ms): select детерминированно
	// выбирает timeout.C до прихода сообщений.
	fb.fetchDelay = 500 * time.Millisecond

	r := NewReplayReader(fb.Brokers(), testTopic)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	recs, err := r.ReadAll(ctx, "job-1")
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if len(recs) != 0 {
		t.Errorf("records = %d, want 0", len(recs))
	}
}

// TestReplayReaderReadAllPartitionsError — неизвестный топик:
// client.Partitions возвращает ошибку.
func TestReplayReaderReadAllPartitionsError(t *testing.T) {
	fb := newFakeBroker(t)
	fb.ensureTopic(testTopic, 1)

	r := NewReplayReader(fb.Brokers(), "no-such-topic")

	_, err := r.ReadAll(context.Background(), "job-1")
	if err == nil {
		t.Fatal("expected error")
	}
}
