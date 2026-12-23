// leak_test.go — аудит утечек (AUD-37): runtime-проверка
// горутин под нагрузкой. Direct-streaming путь: 200 конкурентных
// запросов; после завершения горутин должно вернуть к базовому
// уровню (handler-машины на запрос не «зависают»).
//
// Асинхронный путь (worker/event consumer) — один долговременный
// goroutine на процесс, покрывается существующими тестами;
// job store — bounded (internal/jobs eviction tests).

package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// leakProvider — минимальный стриминг-провайдер для нагрузки.
type leakProvider struct{}

func (leakProvider) Name() string  { return providerLitellm }
func (leakProvider) Model() string { return "test-model" }

func (leakProvider) Complete(
	ctx context.Context,
	_ *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	// Контракт Provider.Complete: канал закрывается по
	// завершению/ошибке стрима (как у реальных провайдеров).
	defer close(events)

	for _, raw := range []string{
		`data: {"choices":[{"delta":{"content":"hi"}}]}`,
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`,
	} {
		select {
		case events <- providers.ProviderEvent{
			Type: providers.EventRawSSE, Raw: raw,
		}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	select {
	case events <- providers.ProviderEvent{Type: providers.EventDone}:
	case <-ctx.Done():
		return ctx.Err()
	}

	return nil
}

// TestNoGoroutineLeakUnderLoad — 200 запросов, goroutines в норме.
func TestNoGoroutineLeakUnderLoad(t *testing.T) {
	srv := newTestServerWithProviders(t, map[string]providers.Provider{
		providerLitellm: leakProvider{},
	})

	// Warmup: первый запрос может создать пулы/кэш — не в baseline.
	if code := doChatOnce(srv); code != http.StatusOK {
		t.Fatalf("warmup: status = %d", code)
	}

	runtime.GC()
	time.Sleep(300 * time.Millisecond)

	base := runtime.NumGoroutine()

	var wg sync.WaitGroup

	failures := 0

	var mu sync.Mutex

	for i := 0; i < 200; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			if code := doChatOnce(srv); code != http.StatusOK {
				mu.Lock()
				failures++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	if failures > 0 {
		t.Fatalf("%d/200 requests failed", failures)
	}

	runtime.GC()
	time.Sleep(500 * time.Millisecond)

	after := runtime.NumGoroutine()

	// Допуск +10: фоновые пулы net/http могут задерживать
	// освобождение; рост в сотни — явная утечка.
	if after > base+10 {
		t.Errorf("possible goroutine leak: base=%d after=%d", base, after)
	}
}

// doChatOnce — один streaming-запрос через полный handler-стек.
func doChatOnce(srv *Server) int {
	body := `{"model":"litellm","stream":true,` +
		`"messages":[{"role":"user","content":"hi"}]}`

	req := httptest.NewRequest(
		http.MethodPost, "/v1/chat/completions", strings.NewReader(body),
	)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	_, _ = io.Copy(io.Discard, rec.Body)

	return rec.Code
}
