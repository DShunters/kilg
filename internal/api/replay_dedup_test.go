// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// TestReplayFromDeduplicatesDuplicateEvents — AUD-43: повторная
// доставка (rebalance/redelivery) могла записать в llm.events
// дубликаты с теми же sequence; replay обязан выдать каждый
// sequence ровно один раз.
func TestReplayFromDeduplicatesDuplicateEvents(t *testing.T) {
	srv, _, reader := newTestServer(t)

	mk := func(seq uint64, typ string) kafka.Record {
		b, err := json.Marshal(protocol.Event{
			RequestID: "req-1",
			Sequence:  seq,
			Type:      typ,
			EventID: fmt.Sprintf(
				"req-1-%010d", seq,
			),
		})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		return kafka.Record{Value: b}
	}

	reader.SetRecords("req-1", []kafka.Record{
		mk(1, protocol.TypeContent),
		mk(1, protocol.TypeContent), // дубль из повторной доставки
		mk(2, protocol.TypeCompleted),
	})

	rec := httptest.NewRecorder()
	flusher := &testFlusher{rec}

	last, terminal, err := srv.replayFrom(
		context.Background(), "req-1", "", flusher, flusher,
	)
	if err != nil {
		t.Fatalf("replayFrom: %v", err)
	}

	if !terminal || last != 2 {
		t.Fatalf("terminal = %v, last = %d", terminal, last)
	}

	body := rec.Body.String()

	// SSE id имеет формат "<request_id>-<sequence 10 цифр>".
	if n := strings.Count(body, "req-1-0000000001"); n != 1 {
		t.Errorf(
			"sequence 1 occurrences = %d, want 1, body=%s",
			n, body,
		)
	}

	if n := strings.Count(body, "req-1-0000000002"); n != 1 {
		t.Errorf(
			"sequence 2 occurrences = %d, want 1, body=%s",
			n, body,
		)
	}
}
