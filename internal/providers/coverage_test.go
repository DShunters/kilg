package providers

// coverage_test.go — ветки ошибок OpenAIClient (Complete /
// CompleteSync), стрим-таймауты и хелперы.

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const covTestModel = "test-model"

func TestClientNameAndModel(t *testing.T) {
	client := newTestClient("http://127.0.0.1:1", covTestModel, "",
		time.Second, time.Second)

	if client.Name() != "openai" {
		t.Errorf("name = %q", client.Name())
	}

	if client.Model() != covTestModel {
		t.Errorf("model = %q", client.Model())
	}
}

// ---- CompleteSync: ветки ошибок ----

func TestCompleteSyncNilRequest(t *testing.T) {
	client := newTestClient("http://127.0.0.1:1", "m", "",
		time.Second, time.Second)

	_, err := client.CompleteSync(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "nil chat request") {
		t.Errorf("err = %v", err)
	}
}

func TestCompleteSyncInvalidURL(t *testing.T) {
	client := newTestClient("://bad", "m", "",
		time.Second, time.Second)

	_, err := client.CompleteSync(context.Background(),
		&ChatRequest{Model: "m"})
	if err == nil ||
		!strings.Contains(err.Error(), "create provider request") {
		t.Errorf("err = %v", err)
	}
}

func TestCompleteSyncDoError(t *testing.T) {
	client := newTestClient("http://127.0.0.1:1", "m", "",
		time.Second, time.Second)

	_, err := client.CompleteSync(context.Background(),
		&ChatRequest{Model: "m"})
	if err == nil || !strings.Contains(err.Error(), "provider request") {
		t.Errorf("err = %v", err)
	}
}

func TestCompleteSyncBrokenJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("{oops"))
		}))
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "",
		time.Second, time.Second)

	_, err := client.CompleteSync(context.Background(),
		&ChatRequest{Model: "m"})
	if err == nil ||
		!strings.Contains(err.Error(), "decode provider response") {
		t.Errorf("err = %v", err)
	}
}

// ---- Complete: ветки ошибок ----

func TestCompleteAPIKeyHeader(t *testing.T) {
	var gotAuth string

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		}))
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "secret-key",
		time.Second, time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: true}, events)
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}

	collectEvents(t, events)

	if gotAuth != "Bearer secret-key" {
		t.Errorf("authorization = %q", gotAuth)
	}
}

func TestCompleteInvalidURL(t *testing.T) {
	client := newTestClient("://bad", "m", "",
		time.Second, time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: true}, events)
	if err == nil ||
		!strings.Contains(err.Error(), "create provider request") {
		t.Errorf("err = %v", err)
	}

	collectEvents(t, events)
}

func TestCompleteDoError(t *testing.T) {
	client := newTestClient("http://127.0.0.1:1", "m", "",
		time.Second, time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: true}, events)
	if err == nil || !strings.Contains(err.Error(), "provider request") {
		t.Errorf("err = %v", err)
	}

	collectEvents(t, events)
}

func TestCompleteStatusError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"boom"}}`))
		}))
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "",
		time.Second, time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: true}, events)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Errorf("err = %v", err)
	}

	got := collectEvents(t, events)
	if len(got) != 1 || got[0].Type != EventError {
		t.Errorf("events = %+v", got)
	}
}

func TestCompleteNonStreamingBrokenJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("{oops"))
		}))
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "",
		time.Second, time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: false}, events)
	if err == nil ||
		!strings.Contains(err.Error(), "decode provider response") {
		t.Errorf("err = %v", err)
	}

	collectEvents(t, events)
}

func TestCompleteNonStreamingNoChoices(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"choices":[]}`))
		}))
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "",
		time.Second, time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: false}, events)
	if err == nil ||
		!strings.Contains(err.Error(), "no choices") {
		t.Errorf("err = %v", err)
	}

	collectEvents(t, events)
}

func TestCompleteStreamingGenerationTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")

			fl := w.(http.Flusher)

			// Заголовки и первый чанк отправлены; затем тишина
			// дольше GenerationTimeout.
			_, _ = w.Write([]byte("data: {\"first\":true}\n\n"))

			fl.Flush()

			time.Sleep(600 * time.Millisecond)
		}))
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "",
		5*time.Second, 150*time.Millisecond)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: true}, events)
	if err == nil ||
		!strings.Contains(err.Error(), "generation timeout") {
		t.Errorf("err = %v", err)
	}

	collectEvents(t, events)
}

// truncatedSrv рвёт соединение посреди SSE-потока: стрим
// завершается ошибкой чтения, отличной от io.EOF.
func truncatedSrv() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				return
			}

			conn, _, hijackErr := hj.Hijack()
			if hijackErr != nil {
				return
			}

			_, _ = conn.Write([]byte(
				"HTTP/1.1 200 OK\r\n" +
					"Content-Type: text/event-stream\r\n" +
					"Content-Length: 100\r\n\r\n" +
					"data: {\"partial\":true}\n",
			))
			_ = conn.Close()
		}))
}

func TestCompleteStreamingReadError(t *testing.T) {
	srv := truncatedSrv()
	defer srv.Close()

	client := newTestClient(srv.URL, "m", "",
		2*time.Second, 5*time.Second)

	events := make(chan ProviderEvent, 4)

	err := client.Complete(context.Background(),
		&ChatRequest{Model: "m", Stream: true}, events)
	if err == nil || !strings.Contains(err.Error(), "read stream") {
		t.Errorf("err = %v", err)
	}

	collectEvents(t, events)
}

func TestReadSSEDataLeadingBlankLine(t *testing.T) {
	// Пустая строка до первого data: — пропускается.
	reader := bufio.NewReader(
		strings.NewReader("\ndata: payload\n\n"),
	)

	data, err := readSSEData(reader)
	if err != nil {
		t.Fatalf("readSSEData: %v", err)
	}

	if data != "payload" {
		t.Errorf("data = %q", data)
	}
}

// ---- хелперы ----

func TestParseRetryAfterHTTPDate(t *testing.T) {
	// Будущая HTTP-дата -> положительная задержка.
	future := time.Now().Add(time.Minute).UTC().Format(http.TimeFormat)

	if d := parseRetryAfter(future); d <= 0 || d > time.Minute {
		t.Errorf("retry-after = %v", d)
	}

	// Мусор -> 0.
	if d := parseRetryAfter("not-a-date"); d != 0 {
		t.Errorf("retry-after = %v", d)
	}
}

func TestIdleResetAfterFire(t *testing.T) {
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()

	// Дожидаемся срабатывания: Stop вернёт false, нужен drain.
	time.Sleep(10 * time.Millisecond)

	idleReset(timer, 10*time.Millisecond)

	select {
	case <-timer.C:
	case <-time.After(time.Second):
		t.Fatal("таймер не перезапустился")
	}
}

func TestMapDeveloperRoleBranches(t *testing.T) {
	// Нет ключа messages — без изменений.
	obj := map[string]json.RawMessage{
		"model": json.RawMessage(`"m"`),
	}
	mapDeveloperRole(obj)

	// Нестандартная форма messages (объект вместо массива).
	obj = map[string]json.RawMessage{
		"messages": json.RawMessage(`{"role":"user"}`),
	}
	mapDeveloperRole(obj)

	// role не строка — сообщение пропускается.
	obj = map[string]json.RawMessage{
		"messages": json.RawMessage(`[{"role":42,"content":"hi"}]`),
	}
	mapDeveloperRole(obj)
}

func TestBuildNonStreamingBodyNil(t *testing.T) {
	if _, err := buildNonStreamingBody(nil, Capabilities{}); err == nil {
		t.Fatal("ожидалась ошибка для nil-запроса")
	}
}
