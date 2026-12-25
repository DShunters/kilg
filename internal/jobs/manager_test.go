package jobs

import (
	"encoding/json"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

func TestManagerApplyLifecycle(t *testing.T) {
	m := NewManager(NewMemoryStore(0))
	m.Ensure("REQ", "heavy", "model")

	// queued
	ev, _ := protocol.NewEvent("REQ", 0, protocol.TypeQueued, map[string]string{})
	m.Apply(ev)

	j, _ := m.Store().Get("REQ")
	if j.Status != protocol.StatusQueued {
		t.Errorf("status = %q", j.Status)
	}

	// started
	ev, _ = protocol.NewEvent("REQ", 1, protocol.TypeStarted, map[string]string{})
	m.Apply(ev)

	j, _ = m.Store().Get("REQ")
	if j.Status != protocol.StatusRunning {
		t.Errorf("status = %q", j.Status)
	}

	// completed
	ev, _ = protocol.NewEvent("REQ", 2, protocol.TypeCompleted, protocol.CompletedPayload{
		FinishReason: "stop", Content: "hi", Reasoning: "think", ReasoningAvailable: true,
	})

	terminal := m.Apply(ev)
	if !terminal {
		t.Error("expected terminal after completed")
	}

	j, _ = m.Store().Get("REQ")
	if j.Status != protocol.StatusCompleted {
		t.Errorf("status = %q", j.Status)
	}

	if j.Content != "hi" || j.Reasoning != "think" {
		t.Errorf("content/reasoning = %q/%q", j.Content, j.Reasoning)
	}

	if j.Sequence != 2 {
		t.Errorf("sequence = %d", j.Sequence)
	}
}

func TestManagerMonotonicSequence(t *testing.T) {
	m := NewManager(NewMemoryStore(0))
	m.Ensure("REQ", "heavy", "model")
	m.Apply(mustEvent("REQ", 5, protocol.TypeContent))
	m.Apply(mustEvent("REQ", 3, protocol.TypeContent)) // out of order, lower

	j, _ := m.Store().Get("REQ")
	if j.Sequence != 5 {
		t.Errorf("sequence should stay at max: %d", j.Sequence)
	}
}

// TestManagerTerminalStatusProtection проверяет state machine
// терминальных статусов (AUD-01/C4): поздние события не «откатывают»
// финальный статус job'а.
func TestManagerTerminalStatusProtection(t *testing.T) {
	t.Run("cancelled not overwritten by completed", func(t *testing.T) {
		m := NewManager(NewMemoryStore(0))
		m.Ensure("REQ", "heavy", "model")
		m.Apply(mustEvent("REQ", 1, protocol.TypeStarted))
		m.Apply(mustEvent("REQ", 2, protocol.TypeCancelled))

		ev := mustEvent("REQ", 3, protocol.TypeCompleted)
		ev.Payload = mustJSON(t, protocol.CompletedPayload{
			Content: "late answer",
		})
		m.Apply(ev)

		j, _ := m.Store().Get("REQ")
		if j.Status != protocol.StatusCancelled {
			t.Errorf("status = %q, want cancelled", j.Status)
		}

		if j.Content != "" {
			t.Errorf("content = %q, want empty (event must not apply)",
				j.Content)
		}
		// Метаданные обновляются даже при заблокированном переходе.
		if j.Sequence != 3 {
			t.Errorf("sequence = %d, want 3", j.Sequence)
		}
	})

	t.Run("completed not overwritten by started", func(t *testing.T) {
		m := NewManager(NewMemoryStore(0))
		m.Ensure("REQ", "heavy", "model")
		m.Apply(mustEvent("REQ", 1, protocol.TypeStarted))
		m.Apply(mustEvent("REQ", 2, protocol.TypeCompleted))
		m.Apply(mustEvent("REQ", 3, protocol.TypeStarted))

		j, _ := m.Store().Get("REQ")
		if j.Status != protocol.StatusCompleted {
			t.Errorf("status = %q, want completed", j.Status)
		}
	})

	t.Run("completed not overwritten by failed", func(t *testing.T) {
		m := NewManager(NewMemoryStore(0))
		m.Ensure("REQ", "heavy", "model")
		m.Apply(mustEvent("REQ", 1, protocol.TypeStarted))
		m.Apply(mustEvent("REQ", 2, protocol.TypeCompleted))
		m.Apply(mustEvent("REQ", 3, protocol.TypeFailed))

		j, _ := m.Store().Get("REQ")
		if j.Status != protocol.StatusCompleted {
			t.Errorf("status = %q, want completed", j.Status)
		}
	})

	t.Run("failed CAN be overwritten by completed (retry)", func(t *testing.T) {
		m := NewManager(NewMemoryStore(0))
		m.Ensure("REQ", "heavy", "model")
		m.Apply(mustEvent("REQ", 1, protocol.TypeStarted))
		m.Apply(mustEvent("REQ", 2, protocol.TypeFailed))

		ev := mustEvent("REQ", 3, protocol.TypeCompleted)
		ev.Payload = mustJSON(t, protocol.CompletedPayload{
			Content: "after retry",
		})
		m.Apply(ev)

		j, _ := m.Store().Get("REQ")
		if j.Status != protocol.StatusCompleted {
			t.Errorf("status = %q, want completed", j.Status)
		}

		if j.Content != "after retry" {
			t.Errorf("content = %q, want 'after retry'", j.Content)
		}
	})

	t.Run("queued/started after completed ignored", func(t *testing.T) {
		m := NewManager(NewMemoryStore(0))
		m.Ensure("REQ", "heavy", "model")
		m.Apply(mustEvent("REQ", 1, protocol.TypeStarted))
		m.Apply(mustEvent("REQ", 2, protocol.TypeCompleted))
		m.Apply(mustEvent("REQ", 3, protocol.TypeQueued))

		j, _ := m.Store().Get("REQ")
		if j.Status != protocol.StatusCompleted {
			t.Errorf("status = %q, want completed", j.Status)
		}
	})
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()

	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return b
}

func mustEvent(id string, seq uint64, typ string) protocol.Event {
	ev, _ := protocol.NewEvent(id, seq, typ, map[string]string{})
	return ev
}

// TestApplyDuplicateEventsWatermark — AUD-43: повторная доставка
// сообщений worker'а (rebalance/redelivery) не должна искажать
// счётчики и статус job'а: watermark по sequence отсекает дубли.
func TestApplyDuplicateEventsWatermark(t *testing.T) {
	m := NewManager(NewMemoryStore(0))

	m.Ensure("req-1", "litellm", "test-model")

	ev := func(seq uint64, typ string) protocol.Event {
		return protocol.Event{
			RequestID: "req-1",
			Sequence:  seq,
			Type:      typ,
		}
	}

	first := []protocol.Event{
		ev(0, protocol.TypeQueued),
		ev(1, protocol.TypeStarted),
		ev(2, protocol.TypeContent),
		ev(3, protocol.TypeCompleted),
	}

	for _, e := range first {
		m.Apply(e)
	}

	j, ok := m.Store().Get("req-1")
	if !ok {
		t.Fatal("job missing")
	}

	eventsBefore, seqBefore, statusBefore := j.Events, j.Sequence,
		j.Status

	// Повторная доставка: те же sequence в ином порядке.
	second := []protocol.Event{
		ev(0, protocol.TypeQueued),
		ev(2, protocol.TypeContent),
		ev(3, protocol.TypeCompleted),
	}

	for _, e := range second {
		m.Apply(e)
	}

	j, _ = m.Store().Get("req-1")

	if j.Events != eventsBefore {
		t.Errorf("Events = %d, want %d", j.Events, eventsBefore)
	}

	if j.Sequence != seqBefore {
		t.Errorf("Sequence = %d, want %d", j.Sequence, seqBefore)
	}

	if j.Status != statusBefore {
		t.Errorf("Status = %s, want %s", j.Status, statusBefore)
	}
}
