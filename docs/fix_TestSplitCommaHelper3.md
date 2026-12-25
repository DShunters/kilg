Ошибка означает:

```text
"github.com/.../config" imported and not used
s.config undefined
```

Самый минимальный вариант — добавить `config.Config` в `Server` и сохранить `cfg` в уже существующем `NewServer`. Импорт `config` в `chat.go` для этого не нужен.

## 1. Измени `Server`

Найди структуру `Server`, вероятно в `internal/api/server.go`:

```go
type Server struct {
	producer kafka.Producer
	topics   kafka.Topics
	router   *router.Router
	jobs     *jobs.Manager
	dispatch *streaming.Dispatcher
	reader   kafka.Reader
	metrics  *observability.Metrics
	log      *slog.Logger

	// ...
}
```

Добавь поле конфигурации:

```go
type Server struct {
	config config.Config

	producer kafka.Producer
	topics   kafka.Topics
	router   *router.Router
	jobs     *jobs.Manager
	dispatch *streaming.Dispatcher
	reader   kafka.Reader
	metrics  *observability.Metrics
	log      *slog.Logger

	// ...
}
```

И добавь импорт:

```go
"github.com/kafka-llm-gateway/gateway/internal/config"
```

Важно: `config` нужен в файле, где объявлен `Server`, а не в `chat.go`. Если `chat.go` не использует `config.Config` напрямую, импорт из него нужно удалить.

## 2. Сохрани `cfg` в `NewServer`

У тебя вызов уже правильный:

```go
srv := api.NewServer(
	cfg,
	producer,
	topics,
	rt,
	jm,
	dispatch,
	replay,
	metrics,
	log,
	provs,
)
```

Проверь реализацию конструктора. Она должна сохранить конфигурацию:

```go
func NewServer(
	cfg config.Config,
	producer kafka.Producer,
	topics kafka.Topics,
	rt *router.Router,
	jm *jobs.Manager,
	dispatch *streaming.Dispatcher,
	reader kafka.Reader,
	metrics *observability.Metrics,
	log *slog.Logger,
	providers map[string]providers.Provider,
) *Server {
	return &Server{
		config:    cfg,
		producer:  producer,
		topics:    topics,
		router:    rt,
		jobs:      jm,
		dispatch:  dispatch,
		reader:    reader,
		metrics:   metrics,
		log:       log,
		providers: providers,
	}
}
```

Если у тебя `reader` называется `replay`, это неважно — главное, чтобы аргументы и поля соответствовали фактической структуре.

## 3. Удали ненужный импорт из `chat.go`

В `internal/api/chat.go` удали:

```go
"github.com/kafka-llm-gateway/gateway/internal/config"
```

В `chat.go` оставь только реально используемые импорты:

```go
import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/jobs"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
	"github.com/kafka-llm-gateway/gateway/internal/router"
	"github.com/kafka-llm-gateway/gateway/internal/streaming"
)
```

`config` используется через тип поля `Server`, поэтому импорт должен находиться в файле с объявлением `Server`. Go требует использовать каждый импорт; неиспользуемый импорт является ошибкой компиляции. [gofaq](https://www.gofaq.org/en/fix-imported-and-not-used-in-go/)

## 4. Валидация в `chat.go`

Оставь такой код:

```go
if len(req.Messages) == 0 {
	writeJSONError(w, http.StatusBadRequest, "messages is required")
	return
}

if strings.TrimSpace(req.Model) == "" {
	req.Model = s.config.DefaultModel
}

req.Model = strings.TrimSpace(req.Model)

if req.Model == "" {
	writeJSONError(w, http.StatusBadRequest, "model is required")
	return
}
```

Порядок правильный:

1. JSON уже распарсен.
2. Проверяются сообщения.
3. Если модель не указана, берётся `s.config.DefaultModel`.
4. Если default тоже пустой, возвращается `400`.

## 5. Минимальная схема изменений

### `internal/config/config.go`

```go
type Config struct {
	HTTPAddr       string
	WorkerHTTPAddr string
	APIKeys        []string
	DefaultModel   string

	// ...
}
```

```go
func Default() Config {
	return Config{
		HTTPAddr:       ":8080",
		WorkerHTTPAddr: ":8081",
		DefaultModel:   "heavy",

		// ...
	}
}
```

```go
func Load() Config {
	c := Default()

	c.HTTPAddr = getEnv("HTTP_ADDR", c.HTTPAddr)
	c.WorkerHTTPAddr = getEnv("WORKER_HTTP_ADDR", c.WorkerHTTPAddr)
	c.DefaultModel = getEnv("DEFAULT_MODEL", c.DefaultModel)

	// ...
	return c
}
```

### `internal/api/server.go`

```go
import (
	// ...
	"github.com/kafka-llm-gateway/gateway/internal/config"
)
```

```go
type Server struct {
	config config.Config

	// остальные поля
}
```

```go
func NewServer(
	cfg config.Config,
	// остальные аргументы
) *Server {
	return &Server{
		config: cfg,
		// остальные поля
	}
}
```

### `internal/api/chat.go`

```go
import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	// без internal/config
)
```

## 6. Проверка

После изменений:

```bash
gofmt -w internal/config/config.go \
  internal/api/server.go \
  internal/api/chat.go
```

Проверь сборку:

```bash
go test ./internal/api
go test ./...
```

Проверь переопределение:

```bash
DEFAULT_MODEL=litellm go test ./internal/config -run 'TestLoad'
```

И запрос без `model`:

```bash
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{
    "messages": [
      {
        "role": "user",
        "content": "Расскажи историю про программиста и котов."
      }
    ]
  }'
```

В данном варианте `main.go` менять не нужно: `cfg` уже передаётся в `api.NewServer`. Нужно только не потерять его внутри конструктора и добавить поле `config` в `Server`.-offsetof


# TEST 


Проблема в том, что тест ожидает старую политику:

```go
missing model -> 400
```

А после добавления default-модели сервер делает:

```go
req.Model = s.config.DefaultModel
```

`newTestServer()` вызывает:

```go
cfg := config.Default()
```

Если в `config.Default()`:

```go
DefaultModel: "heavy",
```

то запрос без `model` становится запросом к `heavy`. Поэтому он не возвращает `400`, а переходит в streaming и зависает до таймаута. `ResponseRecorder` получает статус `200`, потому что streaming-код успевает вызвать `WriteHeader(http.StatusOK)`. После записи заголовков поменять HTTP status уже нельзя. [pkg.go](https://pkg.go.dev/net/http/httptest)

## Если default-модель разрешена

Тогда исправь тест: отсутствие `model` должно проверять успешную обработку, а не ошибку валидации.

Для async-режима это можно проверить без зависания:

```go
func TestChatValidation(t *testing.T) {
	srv, _, _ := newTestServer(t)

	tests := []struct {
		name string
		body string
		want int
	}{
		{
			name: "missing messages",
			body: `{"model":"heavy"}`,
			want: http.StatusBadRequest,
		},
		{
			name: "missing model uses default",
			body: `{"messages":[{"role":"user","content":"hi"}]}`,
			want: http.StatusAccepted,
		},
		{
			name: "empty messages",
			body: `{"model":"heavy","messages":[]}`,
			want: http.StatusBadRequest,
		},
		{
			name: "invalid json",
			body: `{invalid}`,
			want: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(
				http.MethodPost,
				"/v1/chat/completions",
				strings.NewReader(tt.body),
			)
			req.Header.Set("Content-Type", "application/json")

			if tt.name == "missing model uses default" {
				req.Header.Set("Prefer", "respond-async")
			}

			rec := httptest.NewRecorder()

			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tt.want {
				t.Fatalf(
					"status = %d, want %d, body = %s",
					rec.Code,
					tt.want,
					rec.Body.String(),
				)
			}
		})
	}
}
```

Но лучше не проверять имя subtest для логики. Добавь поле `async`:

```go
func TestChatValidation(t *testing.T) {
	srv, _, _ := newTestServer(t)

	tests := []struct {
		name  string
		body  string
		async bool
		want  int
	}{
		{
			name: "missing messages",
			body: `{"model":"heavy"}`,
			want: http.StatusBadRequest,
		},
		{
			name:  "missing model uses default",
			body:  `{"messages":[{"role":"user","content":"hi"}]}`,
			async: true,
			want:  http.StatusAccepted,
		},
		{
			name: "empty messages",
			body: `{"model":"heavy","messages":[]}`,
			want: http.StatusBadRequest,
		},
		{
			name: "invalid json",
			body: `{invalid}`,
			want: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(
				http.MethodPost,
				"/v1/chat/completions",
				strings.NewReader(tt.body),
			)
			req.Header.Set("Content-Type", "application/json")

			if tt.async {
				req.Header.Set("Prefer", "respond-async")
			}

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tt.want {
				t.Fatalf(
					"status = %d, want %d, body = %s",
					rec.Code,
					tt.want,
					rec.Body.String(),
				)
			}
		})
	}
}
```

## Проверь default-модель в test server

В `newTestServer` должно быть:

```go
func newTestServer(t *testing.T) (*Server, *kafka.FakeProducer, *kafka.FakeReader) {
	t.Helper()

	cfg := config.Default()
	cfg.DefaultModel = "heavy"

	// ...
}
```

Или достаточно, чтобы `config.Default()` возвращал:

```go
DefaultModel: "heavy",
```

Для теста можно дополнительно проверить тело ответа:

```go
var accepted protocol.JobAccepted
if err := json.Unmarshal(rec.Body.Bytes(), &accepted); err != nil {
	t.Fatalf("unmarshal response: %v", err)
}

if accepted.Status != protocol.StatusQueued {
	t.Errorf("status = %q, want %q",
		accepted.Status,
		protocol.StatusQueued,
	)
}
```

## Если ты хочешь оставить старый тест

Если требование всё-таки такое:

```text
model обязателен всегда
```

тогда не нужно подставлять `DefaultModel` в `handleChat`. Оставь:

```go
if strings.TrimSpace(req.Model) == "" {
	writeJSONError(w, http.StatusBadRequest, "model is required")
	return
}
```

А `DefaultModel` не используй для HTTP-запросов.

## Рекомендуемый вариант

Раз ты явно хочешь разрешить запросы без `model`, правильная модель поведения такая:

```text
messages отсутствует -> 400
model отсутствует -> использовать config.DefaultModel
model и DefaultModel отсутствуют -> 400
async без model -> 202
sync без model -> обычный streaming response
```

Для текущего теста самый простой фикс:

```diff
- {"missing model", `{"messages":[{"role":"user","content":"hi"}]}`, http.StatusBadRequest},
+ {"missing model uses default", `{"messages":[{"role":"user","content":"hi"}]}`, http.StatusAccepted},
```

и для этого subtest обязательно добавь:

```go
req.Header.Set("Prefer", "respond-async")
```

Иначе синхронный heavy route будет ждать события Kafka/worker, из-за чего тест снова упрётся в таймаут.
