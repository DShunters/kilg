# KILG — Полная документация проекта

> **Статус:** рабочая система (MVP), ранняя стадия.
> **Дата документа:** 2026-10-27.
> Документ описывает проект **в текущем виде кода** (коммит `c4fd0ec`), а не в целевом виде из PLAN.md.
> Отклонения текущего состояния от плана — см. [ANALYSIS.md](ANALYSIS.md).

---

## 1. Назначение

**KILG (Kafka Interference LLM Gateway)** — клиент-серверная Go-система, предоставляющая
OpenAI-compatible API поверх нескольких LLM-провайдеров. Обмен запросами между HTTP-клиентом
и тяжёлым LLM-провайдером идёт через **Kafka как надёжный посредник**, что должно позволять:

* выполнять тяжёлые reasoning-запросы продолжительностью 30+ минут;
* не терять запрос/ответ при сетевых сбоях, рестартах Gateway или Worker;
* выдавать результат клиенту по стандартному OpenAI-совместимому API (SSE streaming).

Клиент не знает про Kafka: он работает только с HTTP API Gateway.

Целевая архитектура детально описана в [PLAN.md](../PLAN.md) и [ARCHITECTURE.md](../ARCHITECTURE.md).
Текущая реализация — **MVP-срез** (см. §4 «Что реализовано / чего нет»).

---

## 2. Компоненты системы

```text
                          ┌─────────────────────┐
                          │       CLIENT        │
                          │ OpenAI / llama.cpp  │
                          └──────────┬──────────┘
                                     │ HTTP / SSE
                                     ▼
                    ┌────────────────────────────────┐
                    │         GO GATEWAY             │
                    │  cmd/gateway                   │
                    │  • HTTP API (OpenAI compat)    │
                    │  • Bearer auth (opt.)          │
                    │  • Router (model → provider)   │
                    │  • Job Manager (in-memory)     │
                    │  • SSE Dispatcher + Replay     │
                    │  • Kafka producer + consumer   │
                    └──────┬───────────────────┬─────┘
                           │                   │
                heavy-путь │                   │ direct-путь (litellm / ollama)
                           ▼                   ▼
   ┌───────────────────────────────┐      ┌──────────┐  ┌─────────┐  ┌──────────────┐
   │            Kafka              │      │ LiteLLM  │  │ Ollama  │  │ (HTTP direct) │
   │ llm.requests  (задания)       │      └──────────┘  └─────────┘  └──────────────┘
   │ llm.events    (event log)     │
   │ llm.completed (durable result)│
   │ llm.failed    (терминальные)  │
   │ llm.dlq       (ошибки)        │
   └───────────────┬───────────────┘
                   │ consumer group: heavy-llm-worker
                   ▼
   ┌───────────────────────────────┐
   │      HEAVY WORKER (Go)        │
   │  cmd/worker                   │
   │  • Kafka consumer (задания)   │
   │  • HTTP POST к LLM            │
   │    (OpenAI-compatible,        │
   │     stream=false)             │
   │  • publish llm.events/        │
   │    llm.completed/llm.failed   │
   └───────────────┬───────────────┘
                   ▼
           Heavy LLM (llama.cpp,
           OpenAI-compatible API)
```

### 2.1. Gateway (`cmd/gateway`)

HTTP-сервер OpenAI-compatible API. Отвечает за:

* валидацию запроса и генерацию `request_id` (ULID, монотонный, `internal/api/ulid.go`);
* маршрутизацию `model` → провайдер (`internal/router`);
* публикацию задания в `llm.requests` + `queued`-событие (sequence 0) в `llm.events`;
* потребление `llm.events` (consumer group `gateway`), обновление состояния jobs
  (`jobs.Apply`) и доставку событий в live SSE-потоки (`streaming.Dispatcher`);
* replay по `Last-Event-ID` и восстановление состояния job из Kafka (`recoverJob`);
* прямые (non-Kafka) вызовы LiteLLM/Ollama провайдеров;
* Bearer-аутентификацию (если заданы `API_KEYS`), CORS, логирование, Prometheus-метрики.

### 2.2. Heavy Worker (`cmd/worker`)

Отдельный Go-процесс:

* потребляет `llm.requests` (consumer group `heavy-llm-worker`);
* делает **non-streaming** HTTP-запрос к heavy LLM (`OpenAIClient.CompleteSync`);
* публикует `started` (seq 1) → `completed` (seq 2, с полным текстом ответа) в `llm.events`
  и агрегат в `llm.completed`; при ошибке — `failed` (seq 2) + `llm.failed` (+ `llm.dlq`);
* ретраит transient-ошибки (до `HEAVY_MAX_RETRY`), concurrency ограничен семафором
  (`HEAVY_WORKERS`);
* имеет собственный HTTP-сервер со `/health` и `/metrics` (`WORKER_HTTP_ADDR`).

**Важно:** смещение Kafka помечается (`MarkMessage`) **только после** успешной публикации
терминальных событий — at-least-once семантика, см. §5.4.

### 2.3. Провайдеры

| Логическое имя | Реализация | Путь | Конфиг |
|---|---|---|---|
| `heavy` | `internal/providers/heavy` | Kafka → Worker → LLM | `OPENAI_BASE_URL`, `OPENAI_MODEL`, `OPENAI_KEY` |
| `litellm` | `internal/providers/litellm` | Gateway → LiteLLM (прямой) | `LITELLM_URL`, `LITELLM_MODEL`, `LITELLM_API_KEY` |
| `ollama` | `internal/providers/ollama` | Gateway → Ollama (прямой) | `OLLAMA_URL`, `OLLAMA_MODEL`, `OLLAMA_EMBED_MODEL`, `OLLAMA_API_KEY` |

* `heavy` и `litellm` используют общий `providers.OpenAIClient`
  (`internal/providers/openai_client.go`): connect/header/idle/generation таймауты,
  passthrough исходного JSON-тела (`Extra`), streaming (SSE) и non-streaming (JSON) режимы.
* `ollama` использует нативные эндпоинты: chat → `POST /api/generate` (NDJSON → OpenAI-chunks),
  embeddings → `POST /api/embed` (OpenAI-совместимый ответ).

Маршрутизация — детерминированная по имени модели (`internal/router/router.go`):
`heavy` (или физический id heavy-модели) → heavy (async, через Kafka);
`litellm`/`ollama` (или их физические id) → прямой вызов;
**неизвестная модель → heavy** (дurable-исполнение с моделью из запроса).

---

## 3. HTTP API Gateway

### 3.1. Эндпоинты

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/v1/chat/completions` | Основной endpoint (streaming SSE, async mode, idempotency) |
| GET | `/v1/chat/completions/{id}` | Статус/информация о job (алиас `GET /v1/jobs/{id}`) |
| DELETE | `/v1/chat/completions/{id}` | Отмена job (алиас `DELETE /v1/jobs/{id}`) |
| GET | `/v1/chat/completions/{id}/messages` | SSE-replay событий job (алиас `GET /v1/jobs/{id}/events`) |
| GET | `/v1/models` | Список моделей (алиасы + физические имена) |
| GET | `/v1/models/{id}` | Информация о модели |
| POST | `/v1/embeddings` | Embeddings (только Ollama-провайдер) |
| GET | `/v1/jobs` | Список jobs (in-memory, после рестарта пуст) |
| GET | `/v1/jobs/{id}` | Статус job; при отсутствии — восстановление из Kafka |
| GET | `/v1/jobs/{id}/events` | Разовый replay событий (поддержка `Last-Event-ID`) |
| DELETE | `/v1/jobs/{id}` | Отмена job |
| GET | `/health`, `/v1/health` | Health (открыт без auth) |
| GET | `/ready` | Readiness (открыт без auth) |
| GET | `/metrics` | Prometheus (открыт без auth) |

### 3.2. Аутентификация

* Если `API_KEYS` непустой — требуется `Authorization: Bearer <key>` (точное совпадение).
* Если `API_KEYS` пустой — **аутентификация полностью отключена** (по умолчанию).
* `/health`, `/ready`, `/metrics`, `/v1/health` всегда открыты.
* CORS: `Access-Control-Allow-Origin: *` на все эндпоинты.

### 3.3. Формат ответа `/v1/chat/completions`

**Важно (текущее поведение):** Gateway **всегда** отвечает SSE
(`Content-Type: text/event-stream`), независимо от значения `stream` в запросе:

* Kafka-путь (heavy): события `queued`/`started` приходят как meta-чанки
  `{"id":..., "object":"chat.completion.chunk","_meta":{"type":...,"sequence":N}}`;
  `completed` превращается в content-чанк + finish-чанк; затем `data: [DONE]`.
* Direct-путь (litellm/ollama): raw SSE upstream пересылается как есть
  (или JSON completion преобразуется в 1–2 чанка); затем `data: [DONE]`.

Каждое SSE-событие получает `id: <request_id>-<00000000NN>` (sequence с нулевым паддингом),
что позволяет клиенту использовать `Last-Event-ID` для replay.

Отсутствие `stream: false → JSON` (стандартное поведение OpenAI) — известный отклонение,
см. ANALYSIS.md (C2).

### 3.4. Async mode, Idempotency, Replay

* **Async mode:** заголовок `Prefer: respond-async` → Gateway публикует задание и сразу
  отвечает `202 Accepted` с `{"id": ..., "object":"chat.completion.job", "status": "queued"}`.
  Дальнейшее чтение — через `GET /v1/jobs/{id}` / `GET /v1/jobs/{id}/events`.
* **Idempotency-Key:** повторяющийся ключ возвращает тот же `request_id` и не публикует
  задание повторно (в пределах одного процесса Gateway, in-memory map).
* **Replay / reconnect:** `Last-Event-ID` (в POST или в jobs-events) → Gateway читает
  `llm.events` с начала топика и пересылает события с `sequence > <последний>`; для POST
  после replay продолжается live-поток.

---

## 4. Что реализовано / чего нет (MVP-срез)

### Реализовано

* Go-модуль, два бинария (gateway, worker), env-конфигурация, slog-логирование, graceful shutdown (SIGTERM, 30s).
* OpenAI-compatible API: chat completions (SSE), models, health/ready, metrics, jobs, embeddings (Ollama).
* Kafka-топика (5 шт.), авто-создание (`KAFKA_AUTO_CREATE`), producer `acks=all` + idempotent + retries.
* Consumer groups: `gateway` (llm.events), `heavy-llm-worker` (llm.requests),
  `KAFKA_CONSUMER_START` earliest/latest, advertised-address rewrite (`KAFKA_ADDRESS_REWRITE`).
* Job-менеджер (in-memory) + восстановление job из event log (`recoverJob`).
* SSE dispatcher с ограниченным буфером на поток; медленный клиент не блокирует worker
  (события остаются в Kafka, replay доступен).
* Worker: синхронная обработка (MarkMessage только после публикации результата),
  ретраи, DLQ, terminal `failed`, in-memory семафор конкурентности.
* Non-streaming heavy-ответ доставляется клиенту в SSE-чанках с полным content.
* Прямые провайдеры LiteLLM (OpenAI-совместимый) и Ollama (нативный `/api/generate`,
  `/api/embed`), включая streaming.
* ULID request_id, `sequence`, `event_id`, `Idempotency-Key`, `Prefer: respond-async`,
  `Last-Event-ID`, raw passthrough upstream SSE на direct-пути.
* Swagger-спецификация (docs/swagger.json, docs/docs.go) + `make docs`.
* Unit-тесты: 76 тест-функций (api — 35 в server_test.go; jobs, kafka-fake, protocol,
  router, streaming, observability, config, ulid).

### Не реализовано (MVP-ограничения)

* **Streaming heavy-генерации через Kafka** — worker всегда `stream=false`; в `llm.events`
  всего 3 события (queued/started/completed). Промежуточные чанки и
  `reasoning_content` на heavy-пути **не сохраняются** (см. ANALYSIS C1).
* Heartbeat-события в процессе долгой генерации (конфиг `HEAVY_HEARTBEAT` принимается, но игнорируется).
* Реальная отмена: worker не потребляет `llm.events`, поэтому `cancelled` не доходит до LLM (ANALYSIS C4).
* JSON-ответ для `stream: false` (всегда SSE, ANALYSIS C2).
* Живой tail для `GET /v1/jobs/{id}/events` (сейчас — разовый replay с `[DONE]`).
* `POST /v1/jobs` как отдельный эндпоинт (async доступен только через `Prefer` header).
* Персистентное хранилище job-state (in-memory; после рестарта список пуст).
* Метрики, зарегистрированы, но не заполняются: `kafka_consumer_lag`, `llm_queue_duration_seconds`,
  `llm_tokens_total`, `llm_reasoning_tokens_total`, `llm_output_tokens_total`.
* Rate limiting, лимит размера тела запроса, JWT-токены.
* OpenTelemetry/трейсинг, многоброкерная Kafka-конфигурация из приложения.
* Полное соответствие OpenAI-спеке: в synth-чанках нет `created`/`model`,
  `usage` не пересылается клиенту на Kafka-пути.

---

## 5. Внутренний протокол

### 5.1. Топика Kafka

| Топик | Ключ | Назначение |
|---|---|---|
| `llm.requests` | `request_id` | Очередь заданий Gateway → Worker |
| `llm.events` | `request_id` | Event log генерации (Worker → Gateway; replay; source of truth) |
| `llm.completed` | `request_id` | Дюрэбл-агрегат результата (downstream-сервисы; Gateway не читает) |
| `llm.failed` | `request_id` | Терминальные ошибки |
| `llm.dlq` | `request_id` | Невалидные/исчерпавшие ретраи задания |

Топики: 3 партиции (конфиг `KAFKA_PARTITIONS`), replication 1 (`KAFKA_REPLICATION`),
обычный retention (без компакции — компакция недопустима для event log, PLAN §58).

### 5.2. Event envelope (`internal/protocol/events.go`)

```go
type Event struct {
    EventID   string          `json:"event_id"`   // "<request_id>-<sequence, 10 цифр>"
    RequestID string          `json:"request_id"`
    Sequence  uint64          `json:"sequence"`
    Type      string          `json:"type"`
    Provider  string          `json:"provider,omitempty"`
    Model     string          `json:"model,omitempty"`
    Timestamp time.Time       `json:"timestamp"`
    Payload   json.RawMessage `json:"payload"`
}
```

Типы событий: `queued`, `started`, `reasoning`, `content`, `tool_call`, `usage`,
`heartbeat`, `completed`, `failed`, `cancelled`, `raw_sse`, `unknown`.
Терминальные: `completed`, `failed`, `cancelled`.

Текущая нумерация sequence в heavy-пути: `0 = queued` (Gateway), `1 = started` (Worker),
`2 = completed|failed` (Worker). `cancelled` публикуется Gateway с `lastSequence+1` —
см. анализ по коллизиям (ANALYSIS C4).

### 5.3. Задание (`llm.requests`)

```go
type Request struct {
    RequestID      string
    Provider       string        // "heavy" | ...
    Model          string        // авторитетное имя модели (worker не доверяет payload)
    CreatedAt      time.Time
    Attempt        int
    IdempotencyKey string
    Payload        json.RawMessage // нормализованный chat-запрос клиента
}
```

### 5.4. Delivery semantics

* Producer: `RequiredAcks=WaitForAll` (acks=all), `Idempotent=true`,
  `Retry.Max=10`, `Net.MaxOpenRequests=1` (обязательное условие sarama idempotence),
  `Producer.Timeout=30s`. `Publish` блокирует до подтверждения брокера.
* Consumer: sarama consumer group; `MarkMessage` только после успешной обработки
  (worker: после публикации terminal-событий); авто-коммит offset 1s;
  при ошибке handler'а сессия завершается, сообщение будет доставлено повторно
  (at-least-once). Повторная доставка возможна → дедупликация по
  `request_id + sequence` (в live-потоке); в replay-пути дедупликация неполная
  (ANALYSIS H2).

### 5.5. Таймауты провайдеров

| Таймаут | Heavy | LiteLLM | Ollama |
|---|---|---|---|
| connect+TLS | 10s | 10s | 10s |
| response header | 60s | 2m | 2m |
| idle (между чанками) | `HEAVY_LLM_IDLE_TIMEOUT` (10m) | 10m | — |
| generation | `HEAVY_LLM_TIMEOUT` (2h) | `LITELLM_TIMEOUT` (5m) | `OLLAMA_TIMEOUT` (5m) |

`http.Client.Timeout` сознательно не ставится — генерация ограничивается контекстом.

---

## 6. Конфигурация

Полный справочник переменных окружения — [CONFIG.md](CONFIG.md).
Файл примера: [example.env](../example.env) (реальный `.env` в .gitignore).

---

## 7. Наблюдаемость

* Логирование: `log/slog` (текст), уровень `LOG_LEVEL`; correlation по `request_id`.
* Метрики Prometheus: `/metrics` у gateway и worker.
  Заполняются: `llm_requests_total{provider,status}`, `llm_requests_active`,
  `llm_requests_failed_total{provider}`, `llm_generation_duration_seconds{provider}`,
  `kafka_publish_total{topic,result}`, `kafka_publish_errors_total{topic}`,
  `llm_client_disconnects_total`, `llm_reconnects_total`, `llm_replayed_events_total`.
  **Зарегистрированы, но не заполняются:** `llm_queue_duration_seconds`,
  `llm_tokens_total`, `llm_reasoning_tokens_total`, `llm_output_tokens_total`,
  `kafka_consumer_lag` (ANALYSIS H6).

---

## 8. Сборка, запуск, тесты

```bash
make install        # зависимости: swag, moq, golangci-lint
make build-mac      # bin/gateway-kilg-darwin-amd64, bin/worker-kilg-darwin-amd64
make build-linux    # bin/*-kilg-linux-amd64
make docs           # swagger: docs/docs.go, docs/swagger.json, docs/swagger.yaml
make test           # go test -timeout 30s ./...
make test-race      # полный прогон с race + coverage.out
make lint           # golangci-lint (см. .golangci.yml)
make vet / make fmt
make run / make start / make stop
```

**Текущее состояние проверок (2026-10-27):** `go build ./...` — OK;
`go test ./...` — **FAIL** (2 пакета не компилируются как test-бинари, 1 тест падает);
`go vet ./...` — FAIL на тех же пакетах; `golangci-lint` — typecheck-ошибка в
`internal/providers` (тесты). Подробности — ANALYSIS.md §3.

---

## 9. Структура кода

```text
cmd/
├── gateway/main.go        # wiring: config, metrics, kafka, router, providers, HTTP, consumer
└── worker/main.go         # wiring: config, metrics, heavy provider, worker, HTTP health/metrics

internal/
├── api/                   # HTTP gateway
│   ├── server.go          # mux, auth, CORS, logging
│   ├── chat.go            # POST /v1/chat/completions, SSE writeEvent, idempotency
│   ├── jobs.go            # /v1/jobs*, cancel, recoverJob
│   ├── models.go          # /v1/models*, /health, /ready, /metrics
│   ├── consumer.go        # RunEventConsumer: llm.events → jobs.Apply + Dispatcher
│   ├── replay.go          # replayFrom / Last-Event-ID
│   ├── embeddings.go      # /v1/embeddings (Ollama)
│   ├── ulid.go            # монотонный ULID
│   ├── util.go, server_test.go, ulid_test.go
├── config/config.go       # env-конфигурация + дефолты
├── jobs/manager.go        # Job, MemoryStore, Manager (Apply — event → state)
├── kafka/                 # абстракции sarama
│   ├── producer.go        # EventProducer (acks=all, idempotent), EventConsumer (group)
│   ├── replay.go          # ReplayReader: полный скан топика по ключу
│   ├── topics.go          # EnsureTopics (admin)
│   ├── client.go, dialer.go (address rewrite), fake.go (test fakes)
├── observability/         # slog-логгер, Prometheus-метрики
├── protocol/              # events.go (Event, Request, Completion, Failure, DLQ), openai.go
├── providers/             # общий интерфейс + OpenAIClient
│   ├── heavy/client.go    # heavy (CompleteSync для worker)
│   ├── litellm/client.go
│   └── ollama/client.go   # /api/generate, /api/embed
├── router/router.go       # model → provider (deterministic)
├── streaming/             # dispatcher.go (request_id → Stream), sse.go (write/SSE parse)
└── worker/worker.go       # consumer → CompleteSync → events (retries, DLQ)
```

Зависимости: `github.com/IBM/sarama v1.60.2`, `prometheus/client_golang`, `swaggo/swag`,
`golang.org/x/net` (proxy.Dialer для rewrite). Go 1.25.

---

## 10. Связанные документы

| Документ | Назначение |
|---|---|
| [ANALYSIS.md](ANALYSIS.md) | **Результаты анализа: замечания, критические проблемы, соответствие PLAN** |
| [CONFIG.md](CONFIG.md) | Справочник конфигурации (env) |
| [BACKLOG.md](BACKLOG.md) | Рабочий бэклог задач (исторический, частично устарел) |
| ../PLAN.md | Целевой план разработки |
| ../ARCHITECTURE.md | Целевая архитектура, инварианты INV-001…INV-010 |
| ../ROADMAP.md | Актуализированный roadmap |
| kafka3.md / kafka4.md / kafka5.md / ollama6.md | Исторические конспекты рефакторинга |
| docs.go / swagger.json / swagger.yaml | Сгенерированная swagger-спецификация (`make docs`) |

## 11. Качество: покрытие, гонки, уязвимости, узкие места

Срез 2026-12-25 (финальная верификация перед релизным коммитом).

### 11.1 Покрытие тестов (`go test -cover ./...`)

Все 22 пакета ≥90% statements; «no test files» не осталось:

| Пакет | % | Пакет | % |
|---|---|---|---|
| cmd/gateway | 93.1 | internal/providers | 93.5 |
| cmd/worker | 91.1 | internal/providers/heavy | 100 |
| cmd/videoask | 93.3 | internal/providers/litellm | 100 |
| docs | 100 | internal/providers/ollama | 94.8 |
| internal/api | 96.3 | internal/providers/embedding | 95.3 |
| internal/config | 97.0 | internal/restart | 100 |
| internal/jobs | 95.3 | internal/router | 97.3 |
| internal/kafka | 97.3 | internal/streaming | 91.9 |
| internal/observability | 100 | internal/ui | 98.6 |
| internal/protocol | 97.7 | internal/videoask | 98.0 |
| internal/providermetrics | 99.5 | internal/worker | 97.2 |

Остаток <100% — доказуемо недостижимые ветки: Go-ошибки sarama
(конструкция клиента/админа, закрытие каналов, гонка select в
`Publish`), `os.Exit`-ветки main (убивают тестовый процесс),
`syscall.Exec` (образ заменяется до записи профиля), marshal-ошибки
на валидных структурах. Детали — в комментариях к тестам пакетов.

### 11.2 Прогон верификации

- `make test` — ok все пакеты;
- `go test -race ./...` — 0 DATA RACE;
- `govulncheck ./...` — **0 уязвимостей**: ни в коде, ни в импортах,
  ни в модулях (после апгрейда x/net→0.64, x/crypto→0.60,
  x/mod→0.42 и пина `toolchain go1.26.12`);
- `golangci-lint run ./...` — 44 замечания, все предбазовые
  (line-length/cyclop в исторических файлах), новых нет;
- зомби-процессы: 0 defunct до/после `make stop`/`start`;
- коннекты: `Producer.Close`/`lagExp.Close` вызываются в обоих
  main; consumer-group закрывается внутри `Consume`; leak-тест
  AUD-37 зелёный под race.

### 11.3 Узкие и проблемные места (честный список)

1. **`make stop` убивает процессы по имени бинарника**, не по пути:
   `make stop` в одном checkout сносит gateway/worker другого
   checkout'а (kilg ↔ go-kilg), т.к. pgrep-паттерн матчит
   `*-kilg-darwin-amd64` в любом каталоге. Обход: запускать stop из
   того дерева, где стек нужен; будущее исправление — скоупинг
   паттерна по `$(CURDIR)/bin` (сознательно не сделано: AGENTS.md
   документирует текущий паттерн).
2. **`docs/` был целиком в `.gitignore`**: сгенерированные swagger
   (`docs.go`, `swagger.json`, `swagger.yaml`) и тест пакета не
   попадали в репозиторий. Исправлено: игнор снят, артефакты
   трекаются, `make clean` их больше не удаляет.
3. **sarama v1.60.2: `asyncProducer.Close` не идемпотентен** —
   второй Close паникует на закрытый канал; в коде один Close на
   producer (зафиксировано тестом).
4. **Idempotency-Key живёт только в памяти gateway**: рестарт
   обнуляет карту, ретрай клиента с тем же ключом после рестарта
   создаст второй request. Рекомендации — KAFKA_RELIABILITY.md §8.
5. **Ребаланс Kafka — eager RoundRobin (stop-the-world)**: ин-флет
   LLM-запросы прерываются при revoke и повторяются с нуля; окно
   дублей ≤1s (autocommit). Рекомендации по CooperativeSticky /
   static membership / commit-after-terminal — KAFKA_RELIABILITY.md §8.
6. **Kafka не в HA-режиме** (replication=1): acks=all сейчас =
   ACK единственной реплики. При переходе на HA обязательны
   `min.insync.replicas=2`, `replication=3`, выключенный
   `unclean.leader.election.enable`.
7. **go directive 1.26.0 + `toolchain go1.26.12`**: разработчики с
   go < 1.26 получают авто-скачивание тулчейна (GOTOOLCHAIN=auto);
   это цена закрытия stdlib-уязвимостей govulncheck.
8. **Fake-брокеры в тестах** (`cmd/*/fake_broker_test.go`,
   `internal/kafka/fake_broker_test.go`) эмулируют wire-протокол,
   но не все KError-ветки sarama; интеграционные сценарии с реальным
   брокером (testcontainers) — рекомендация R10 KAFKA_RELIABILITY.md.

# END

Финальный отчёт:

## Проверки (финальный прогон)
- **`make test`**: 22/22 пакета `ok`, ноль `FAIL`, ноль «no test files» — в обоих деревьях;
- **Покрытие ≥90% у всех пакетов** (было: 5 пакетов 0%, kafka 38.6%, остальные 70–89%):

| Минимум | Максимум |
|---|---|
| cmd/worker 91.1% | docs, restart, observability, heavy, litellm — **100%** |
| streaming 91.9% | providermetrics 99.5%, ui 98.6%, videoask 98.0% |
| cmd/* 91–93% | api 96.3%, worker 97.2%, kafka 97.3%, protocol 97.7%, router 97.3%, config 97.0%, jobs 95.3%, embedding 95.3%, ollama 94.8%, providers 93.5% |

  Остаток <100% — доказуемо недостижимые ветки (Go-ошибки sarama, `os.Exit`, `syscall.Exec`, marshal-ошибки на валидных структурах), перечислены в [docs/PROJECT.md §11](docs/PROJECT.md);
- **race**: `go test -race ./...` — 0 DATA RACE (все новые тесты, включая fake-брокеры и end-to-end main() с SIGINT);
- **утечки/коннекты**: leak-тест AUD-37 под race зелёный; `Producer.Close`/`lagExp.Close` вызываются в обоих main; consumer-group закрывается внутри `Consume`;
- **зомби-процессы**: 0 defunct до/после stop/start циклов;
- **уязвимости**: `govulncheck ./...` — **0** (код + импорты + модули). Для этого: апгрейд x/net→0.64, x/crypto→0.60, x/mod→0.42 (+x/text, x/tools), go directive 1.26.0 и пин `toolchain go1.26.12` (на голом 1.26.0 govulncheck давал 31 stdlib-срабатывание — пин их закрыл);
- **линтер**: 44 замечания = baseline−1, новых нет; проверки секретов/IP из AGENTS.md — пусто.

## Финальные коммиты (оба дерева чистые)
- kilg: `ca7e326` fix(api,jobs) AUD-43 дедуп → `122039c` test покрытие ≥90% + fake-брокер → `b60b5fd` chore deps/go 1.26/гигиена репо;
- go-kilg: `fc43dde` docs → `df4c947` test → `5c54c70` chore (код AUD-43 там уже был в `a04d02f`);
- стек go-kilg пересобран и перезапущен, `/v1/models` отвечает.

## Узкие проблемные места (зафиксированы в [PROJECT.md §11.3](docs/PROJECT.md))
1. `make stop` убивает процессы **по имени бинарника** — сносит gateway/worker другого checkout'а (мой stop в kilg снёс твой go-kilg-стек, я вернул); будущее исправление — скоупинг по `$(CURDIR)/bin`;
2. `docs/` был целиком в `.gitignore` — generated swagger и тест пакета не попадали в репо; игнор снят, артефакты и ранее скрытые `docs/*.md` теперь трекаются;
3. sarama v1.60.2: второй `asyncProducer.Close` паникует (неидемпотентен) — в коде один Close;
4. Idempotency-Key только в памяти: рестарт gateway обнуляет карту;
5. eager RoundRobin rebalance: stop-the-world, ин-флет LLM-запросы прерываются и повторяются с нуля, окно дублей ≤1s (рекомендации R1–R3 в [KAFKA_RELIABILITY.md](docs/KAFKA_RELIABILITY.md));
6. Kafka не HA: при переходе обязательны `min.insync.replicas=2`, `replication=3`, off `unclean.leader.election`;
7. go 1.26: разработчики со старым Go получают toolchain auto-download;
8. fake-брокеры не эмулируют все KError-ветки sarama — интеграционные testcontainers-тесты остаются рекомендацией.
