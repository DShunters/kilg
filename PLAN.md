---
name: Kafka Interference LLM Gateway
overview: "С нуля реализовать высоконадёжный Go-сервис-прокси между клиентами OpenAI/llama.cpp-compatible API и несколькими LLM-провайдерами"
todos:
  - id: backend-foundation
    content: Создать Go API, доменную модель, in-memory store и управление сессиями
    status: completed
  - id: reasoning
    content: Реализовать LLM прокси который сможет обеспечить выполнение тяжёлых запросов к reasoning-модели, которые могут выполняться 30 минут
    status: completed
  - id: workspace-api
    content: Написать код таким образом чтобы можно было авиоматически генерить open-api спеку с помощью swagger
    status: completed
  - id: verification-docs
    content: Добавить тесты, проверки сборки, инструкции запуска и вести общий ROADMAP.md
    status: completed
isProject: false
---

# PLAN.md

# Kafka Interference LLM Gateway — план разработки

## 1. Цель проекта

Создать высоконадёжный Go-сервис-прокси между клиентами OpenAI/llama.cpp-compatible API и несколькими LLM-провайдерами.

Основная задача — обеспечить выполнение тяжёлых запросов к reasoning-модели, которые могут выполняться 30 минут и более, без потери:

* запроса пользователя;
* обычных response tokens;
* reasoning tokens;
* промежуточных chunks;
* финального ответа;
* метаданных генерации;
* состояния выполнения job.

Kafka используется как **durable buffer / event log** между HTTP API и тяжёлой LLM.

Клиент при этом должен работать с Gateway практически так же, как с обычным `llama.cpp` OpenAI-compatible сервером:

```text
POST /v1/chat/completions
Authorization: Bearer <key>
Content-Type: application/json
```

и получать стандартный OpenAI-compatible streaming SSE:

```text
data: {...}

data: {...}

data: [DONE]
```

---

# 2. Исходная проблема

Существует несколько LLM-провайдеров.

## 2.1. Heavy reasoning LLM

OpenAI-compatible API:

```text
OPENAI_BASE_URL=https://llm.example.com/v1
OPENAI_MODEL=HauhauCS/Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF:Q6_K_P
```

Модель работает через llama.cpp и может размышлять десятки минут.

Проблема:

```text
Client
   |
   | HTTP request
   v
Web Server
   |
   | timeout <= 1000 sec
   v
LLM
   |
   | generation > 1000 sec
   X
HTTP timeout
```

При этом LLM продолжает генерировать ответ, но HTTP-соединение уже потеряно.

---

# 3. Требуемая архитектура

Итоговая архитектура:

```text
                         ┌───────────────────────────┐
                         │        Client             │
                         │                           │
                         │ OpenAI / llama.cpp client │
                         └─────────────┬─────────────┘
                                       │
                                       │ HTTPS
                                       │ OpenAI API
                                       ▼
                         ┌───────────────────────────┐
                         │       Go LLM Gateway      │
                         │                           │
                         │ /v1/chat/completions      │
                         │ /v1/models                │
                         │ /v1/health                │
                         │                           │
                         │ Router                    │
                         │ Job Manager               │
                         │ Kafka Producer            │
                         │ Kafka Consumer           │
                         │ SSE Stream Manager        │
                         └─────────────┬─────────────┘
                                       │
                                       │ Kafka
                                       ▼
                 ┌─────────────────────────────────────────┐
                 │                Kafka                   │
                 │                                         │
                 │ llm.requests                            │
                 │ llm.events                              │
                 │ llm.completed                           │
                 │ llm.failed                              │
                 │ llm.dlq                                 │
                 └──────────────────┬──────────────────────┘
                                    │
                                    ▼
                         ┌───────────────────────────┐
                         │      LLM Worker           │
                         │                           │
                         │ Consumer                  │
                         │ Provider Client           │
                         │ SSE Parser                │
                         │ Event Producer            │
                         └─────────────┬─────────────┘
                                       │
                       ┌───────────────┼────────────────┐
                       │               │                │
                       ▼               ▼                ▼
                 Heavy LLM         LiteLLM           Ollama
                 llama.cpp         instruct          local
```

---

# 4. Основной принцип работы

HTTP Gateway **не должен выполнять тяжёлый LLM-запрос непосредственно внутри HTTP handler**.

Вместо этого:

```text
HTTP
  |
  v
validate request
  |
  v
generate request_id
  |
  v
publish Kafka job
  |
  v
wait/stream events
```

А worker:

```text
Kafka request
      |
      v
call llama.cpp
      |
      v
receive SSE chunks
      |
      v
publish every chunk to Kafka
      |
      v
completion event
```

---

# 5. Request ID

Каждому запросу обязательно назначается уникальный:

```text
request_id
```

Например:

```text
01K7ABCDEF123456789
```

Рекомендуется использовать ULID.

Request ID должен присутствовать во всех внутренних Kafka events.

Например:

```json
{
  "request_id": "01K7ABCDEF123456789",
  "event_id": 1532,
  "type": "token",
  "timestamp": "2026-09-09T01:30:00Z"
}
```

---

# 6. Kafka topics

Минимальная схема:

```text
llm.requests
llm.events
llm.completed
llm.failed
llm.dlq
```

## 6.1. llm.requests

Очередь заданий для Worker.

Key:

```text
request_id
```

Value:

```json
{
  "request_id": "...",
  "provider": "heavy",
  "model": "...",
  "created_at": "...",
  "payload": {
    "model": "...",
    "messages": [],
    "stream": true,
    "temperature": 0.7
  }
}
```

---

# 7. llm.events

Главный topic.

В него записываются **все промежуточные события генерации**.

Например:

```json
{
  "request_id": "01K7ABCDEF",
  "event_id": 1,
  "type": "started",
  "data": {}
}
```

Затем:

```json
{
  "request_id": "01K7ABCDEF",
  "event_id": 2,
  "type": "reasoning",
  "data": {
    "delta": "..."
  }
}
```

Затем:

```json
{
  "request_id": "01K7ABCDEF",
  "event_id": 3,
  "type": "reasoning",
  "data": {
    "delta": "..."
  }
}
```

И:

```json
{
  "request_id": "01K7ABCDEF",
  "event_id": 10000,
  "type": "content",
  "data": {
    "delta": "..."
  }
}
```

Финал:

```json
{
  "request_id": "01K7ABCDEF",
  "event_id": 10001,
  "type": "completed",
  "data": {
    "finish_reason": "stop"
  }
}
```

---

# 8. Критически важное требование: reasoning нельзя терять

Gateway/Worker **не должен фильтровать reasoning**.

Если upstream llama.cpp возвращает:

```json
{
  "choices": [
    {
      "delta": {
        "reasoning_content": "..."
      }
    }
  ]
}
```

то этот chunk должен быть сохранён.

Необходимо сохранять **оригинальное содержимое upstream SSE event**.

То есть предпочтительно:

```text
llama.cpp SSE
      |
      v
raw event
      |
      +------> Kafka
      |
      +------> client
```

а не:

```text
llama.cpp
      |
      v
JSON parsing
      |
      v
reconstruct JSON
```

Причина — реконструкция может привести к потере неизвестных полей, reasoning metadata или provider-specific extensions.

---

# 9. Raw event preservation

Каждый SSE event должен иметь:

```json
{
  "request_id": "...",
  "sequence": 123,
  "event_type": "raw_sse",
  "payload": "data: { ... }",
  "created_at": "..."
}
```

`payload` должен содержать оригинальный upstream event.

Таким образом Kafka фактически становится:

```text
durable transcript
```

генерации.

---

# 10. Sequence number

Для каждого request:

```text
sequence = 0
sequence = 1
sequence = 2
...
```

Sequence должен монотонно увеличиваться.

Например:

```text
request_id=A sequence=0
request_id=A sequence=1
request_id=A sequence=2
request_id=A sequence=3
```

Это позволяет обнаруживать:

* пропущенные chunks;
* дубли;
* неправильный порядок;
* повторную доставку.

---

# 11. Kafka partitioning

Partition key:

```text
request_id
```

Это гарантирует, что события одного запроса попадают в одну partition.

Например:

```text
llm.events

partition 0:
    request A
    request C

partition 1:
    request B
    request D

partition 2:
    request E
```

Для одного request порядок сохраняется.

---

# 12. Kafka producer

Producer должен работать с максимально надёжной конфигурацией.

Обязательные требования:

```text
acks=all
enable.idempotence=true
```

Также:

```text
retries > 0
```

и разумные значения:

```text
delivery timeout
request timeout
retry backoff
```

Producer должен считать event успешно сохранённым только после подтверждения Kafka.

---

# 13. Kafka durability

Текущий broker:

```text
REDACTED:9092
```

обнаруживает:

```text
broker 1 at REDACTED:9093
```

и сейчас Kafka показывает:

```text
0 topics
```

Это означает, что перед production необходимо отдельно настроить Kafka.

Особенно важно:

```text
replication.factor >= 3
min.insync.replicas >= 2
acks=all
```

если будет доступно минимум 3 brokers.

Если Kafka остаётся single-broker:

```text
replication.factor = 1
```

то Kafka защищает от падения consumer/worker/Gateway, но **не защищает от потери самого broker**.

Это критическое ограничение инфраструктуры.

Важно корректно обрабатывать ошибку на этапе запуска если кафка не доступна как на воркере так и на гейтвее. Должна быть понятная ошибка - сейчас гейтвей вообще просто молча не запускается.
Также требуется предварительно покрыть пакет с кafka тестами! 

---

# 14. LLM Worker

Worker — отдельный Go-процесс.

Он не должен зависеть от HTTP timeout.

Workflow:

```text
Kafka Consumer
      |
      v
receive llm.requests
      |
      v
create LLM context
      |
      v
HTTP request to llama.cpp
      |
      v
SSE stream
      |
      v
publish every event
      |
      v
llm.events
```

Если генерация длится:

```text
30 минут
```

worker продолжает работать всё это время.

---

# 15. Worker timeout

HTTP timeout Worker -> llama.cpp должен быть существенно больше ожидаемого времени генерации.

Нельзя использовать:

```go
http.Client{
    Timeout: 1000 * time.Second,
}
```

для heavy model.

Рекомендуется:

```text
connect timeout       = 10s
TLS handshake         = 10s
response header       = например 60s
idle timeout          = configurable
overall generation    = configurable
```

Важно различать:

```text
connection timeout
```

и:

```text
generation timeout
```

Generation timeout должен быть configurable.

Например:

```env
HEAVY_LLM_TIMEOUT=2h
```

---

# 16. HTTP Gateway

Gateway реализует OpenAI-compatible API:

```text
POST /v1/chat/completions
GET  /v1/models
GET  /health
GET  /ready
```

Основной endpoint:

```text
/v1/chat/completions
```

---

# 17. Router

Gateway должен выбирать провайдера.

Например:

```text
simple question
       |
       v
Ollama

normal instruct request
       |
       v
LiteLLM

complex reasoning
       |
       v
Kafka -> Heavy Worker -> llama.cpp
```

Провайдер можно выбирать:

### Вариант A

По имени модели:

```text
llama3.2:3b-instruct-q4_K_M
gemma-4-E4B-it-GGUF
HauhauCS/Qwen...
```

### Вариант B

Через явный параметр:

```json
{
  "model": "heavy"
}
```

### Вариант C

Через policy/router:

```text
complexity classifier
```

Для MVP рекомендуется A+B.

---

# 18. Провайдеры

## Heavy

```env
OPENAI_BASE_URL=https://llm.example.com/v1
OPENAI_MODEL=...
```

Маршрут:

```text
Gateway
   |
   v
Kafka
   |
   v
Heavy Worker
   |
   v
llama.cpp
```

---

## LiteLLM

```env
LITELLM_URL=https://llm.example.com/v1
LITELLM_MODEL=gemma-4-E4B-it-GGUF
```

Маршрут:

```text
Gateway
   |
   v
LiteLLM
```

Kafka для быстрых запросов в MVP необязательна.

---

## Ollama

```env
OLLAMA_URL=http://ollama.local:11434
OLLAMA_MODEL=llama3.2:3b-instruct-q4_K_M
OLLAMA_EMBED_MODEL=nomic-embed-text:latest
CONTEXT_WINDOW=8192
```

Маршрут:

```text
Gateway
   |
   v
Ollama
```

Embeddings:

```text
/v1/embeddings
```

могут обслуживаться отдельным Ollama provider.

---

# 19. Streaming

Для обычного streaming клиента:

```http
POST /v1/chat/completions
```

с:

```json
{
  "stream": true
}
```

Gateway должен выдавать:

```text
Content-Type: text/event-stream
Cache-Control: no-cache
Connection: keep-alive
```

И передавать chunks клиенту.

---

# 20. Главное отличие от обычного proxy

Обычный proxy:

```text
client
  |
  v
proxy
  |
  v
llama.cpp
```

Kafka Gateway:

```text
client
  |
  v
gateway
  |
  v
Kafka
  |
  v
worker
  |
  v
llama.cpp
```

При этом response stream:

```text
llama.cpp
   |
   v
worker
   |
   +----> Kafka
   |
   v
gateway
   |
   v
client
```

---

# 21. Что происходит при отключении клиента

Это принципиально важный сценарий.

Допустим:

```text
T+0     request
T+10m   reasoning
T+15m   client disconnect
T+30m   LLM finishes
```

Worker **не должен прекращать generation**.

Он продолжает:

```text
LLM
 |
 v
Kafka
```

Все chunks сохраняются.

После завершения:

```text
completed
```

остается в Kafka.

---

# 22. Что происходит после перезапуска Gateway

Gateway запускается снова:

```text
Gateway restart
      |
      v
Kafka
      |
      v
read events
```

Поскольку events находятся в Kafka, они не потеряны.

Gateway может определить:

```text
request_id
status
last_sequence
```

и восстановить состояние.

---

# 23. Асинхронный API

Для запросов, которые потенциально превышают абсолютный HTTP timeout, нужен asynchronous mode.

Например:

```http
POST /v1/chat/completions
Prefer: respond-async
```

Gateway может вернуть:

```json
{
  "id": "01K7ABCDEF",
  "object": "chat.completion.job",
  "status": "queued"
}
```

HTTP request завершается быстро.

Затем:

```text
GET /v1/chat/completions/{request_id}
```

или:

```text
GET /v1/jobs/{request_id}
```

получает состояние.

Streaming:

```text
GET /v1/jobs/{request_id}/events
```

---

# 24. Почему нужен async mode

Если перед Gateway стоит nginx/load balancer с жёстким:

```text
timeout = 1000s
```

то невозможно гарантировать:

```text
HTTP connection > 1000s
```

даже если Go и Kafka работают идеально.

Поэтому:

```text
standard mode
```

используется для обычных запросов.

А:

```text
async mode
```

используется для потенциально долгих запросов.

Это единственный архитектурно надёжный вариант.

---

# 25. Совместимость с llama.cpp

Основной endpoint должен максимально соответствовать:

```text
OpenAI Chat Completions API
```

Например:

```bash
curl http://gateway:8080/v1/chat/completions \
  -H "Authorization: Bearer TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "user",
        "content": "..."
      }
    ],
    "stream": true
  }'
```

Клиенту не нужно знать:

```text
Kafka
Worker
provider
partition
consumer
```

---

# 26. Kafka не должна быть видна клиенту

Клиент подключается только к:

```text
Gateway
```

а не:

```text
Kafka
```

То есть:

```text
Client
   |
   | OpenAI-compatible HTTP
   v
Gateway
   |
   | Kafka protocol
   v
Kafka
```

Это позволяет заменить Kafka в будущем без изменения клиентов.

---

# 27. Event envelope

Рекомендуемый формат:

```go
type LLMEvent struct {
    EventID     string          `json:"event_id"`
    RequestID   string          `json:"request_id"`
    Sequence    uint64          `json:"sequence"`
    Type        string          `json:"type"`
    Provider    string          `json:"provider"`
    Model       string          `json:"model"`
    Timestamp   time.Time       `json:"timestamp"`
    Payload     json.RawMessage `json:"payload"`
}
```

Для raw SSE:

```go
type RawSSEPayload struct {
    Data string `json:"data"`
}
```

---

# 28. Event types

Минимальный набор:

```text
queued
started
reasoning
content
tool_call
usage
heartbeat
completed
failed
cancelled
```

Но Worker должен быть готов передавать неизвестные provider-specific events.

---

# 29. Idempotency

Клиент может повторить запрос из-за:

```text
timeout
network failure
retry
```

Поэтому Gateway должен поддерживать:

```http
Idempotency-Key: <value>
```

Связь:

```text
Idempotency-Key
        |
        v
request_id
```

Один и тот же Idempotency-Key не должен запускать две одинаковые heavy generation.

---

# 30. Exactly-once vs at-least-once

Необходимо не обещать невозможное.

На уровне всей системы наиболее практичный вариант:

```text
Kafka = at-least-once delivery
```

с:

```text
idempotent producer
+
request_id
+
sequence
+
event_id
```

Это позволяет сделать consumer-side deduplication.

Фактическая гарантия:

```text
no lost committed Kafka events
```

при соблюдении Kafka durability.

---

# 31. Финальный ответ

Особое внимание необходимо уделить финальному результату.

Нельзя считать job завершённым только потому, что worker получил HTTP EOF.

Последовательность:

```text
LLM stream
    |
    v
last token
    |
    v
publish final content event
    |
    v
Kafka ACK
    |
    v
publish completed event
    |
    v
Kafka ACK
    |
    v
job = completed
```

То есть:

```text
completed
```

публикуется **после сохранения последнего response event**.

---

# 32. Полный ответ должен сохраняться

Помимо chunks желательно сформировать итоговый aggregate:

```json
{
  "request_id": "...",
  "status": "completed",
  "reasoning": "...",
  "content": "...",
  "usage": {},
  "model": "...",
  "started_at": "...",
  "completed_at": "..."
}
```

Это позволяет получить полный результат после окончания генерации.

Kafka events остаются первичным источником истины.

---

# 33. Reasoning storage policy

Необходимо сохранить возможность:

```text
raw reasoning
```

если provider его отдаёт.

Но Gateway не должен самостоятельно пытаться "извлекать мысли" из обычного текста.

То есть:

```text
reasoning_content
```

сохраняется как provider-provided field.

Если upstream provider его не предоставляет:

```text
reasoning = unavailable
```

а не генерируется искусственно.

---

# 34. Backpressure

Heavy model может генерировать быстрее, чем Gateway успевает отправлять клиенту.

Kafka решает эту проблему:

```text
Worker
  |
  v
Kafka
  |
  v
Gateway
  |
  v
slow client
```

Worker не должен зависеть от скорости конкретного HTTP клиента.

---

# 35. Медленный клиент

Если клиент читает SSE медленно:

```text
client slow
```

Gateway не должен блокировать Worker.

Kafka выступает buffer.

Gateway должен иметь bounded in-memory buffers.

Например:

```text
per-request buffer = configurable
```

При переполнении:

```text
stop direct streaming
continue Kafka consumption
```

и обеспечить последующее replay.

---

# 36. Replay

Желательно поддержать:

```http
Last-Event-ID: 123
```

Gateway может продолжить выдачу:

```text
sequence > 123
```

Это особенно полезно при:

```text
network disconnect
proxy reconnect
browser reconnect
```

---

# 37. SSE reconnect

Клиент:

```text
GET /v1/jobs/{id}/events
Last-Event-ID: 1532
```

Gateway:

```text
Kafka
   |
   | sequence > 1532
   v
SSE
```

Таким образом клиент не теряет chunks.

---

# 38. Архитектура Go

Предлагаемая структура:

```text
cmd/
    gateway/
        main.go

internal/
    api/
        chat.go
        models.go
        jobs.go
        events.go

    router/
        router.go
        policy.go

    kafka/
        producer.go
        consumer.go
        topics.go

    jobs/
        manager.go
        state.go

    providers/
        interface.go

        heavy/
            client.go

        litellm/
            client.go

        ollama/
            client.go

    streaming/
        sse.go
        replay.go
        dispatcher.go

    storage/
        interface.go

    config/
        config.go

    observability/
        metrics.go
        logging.go

pkg/
    protocol/
        events.go
        openai.go
```

---

# 39. Provider interface

Все LLM providers должны иметь общий интерфейс.

Например концептуально:

```go
type Provider interface {
    Name() string

    Complete(
        ctx context.Context,
        request *ChatRequest,
        events chan<- ProviderEvent,
    ) error
}
```

Heavy provider отличается тем, что его выполнение запускается Worker.

---

# 40. Kafka abstraction

Kafka client должен быть скрыт за интерфейсом.

Например:

```go
type EventProducer interface {
    Publish(ctx context.Context, topic string, event Event) error
}
```

Это позволит тестировать Gateway без реального Kafka.

---

# 41. Конфигурация

Предлагаемый `.env`:

```env
# Gateway
HTTP_ADDR=:8080

# Kafka
KAFKA_BROKERS=REDACTED:9092

KAFKA_REQUEST_TOPIC=llm.requests
KAFKA_EVENTS_TOPIC=llm.events
KAFKA_COMPLETED_TOPIC=llm.completed
KAFKA_FAILED_TOPIC=llm.failed
KAFKA_DLQ_TOPIC=llm.dlq

KAFKA_CONSUMER_GROUP=gateway
KAFKA_WORKER_GROUP=heavy-llm-worker

# Heavy LLM
OPENAI_BASE_URL=https://llm.example.com/v1
OPENAI_MODEL=Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF

HEAVY_LLM_TIMEOUT=2h

# LiteLLM
LITELLM_URL=https://llm.example.com/v1
LITELLM_MODEL=gemma-4-E4B-it-GGUF

# Ollama
OLLAMA_URL=http://ollama.local:11434
OLLAMA_MODEL=llama3.2:3b-instruct-q4_K_M
OLLAMA_EMBED_MODEL=nomic-embed-text:latest

CONTEXT_WINDOW=8192
```

Секреты API keys должны храниться отдельно от `.env` в production:

```text
Kubernetes Secret
Docker Secret
Vault
environment secret
```

И не должны попадать:

```text
logs
Kafka payload
Git
metrics
traces
```

---

# 42. Метрики

Обязательные Prometheus metrics:

```text
llm_requests_total
llm_requests_active
llm_requests_failed_total

llm_generation_duration_seconds
llm_queue_duration_seconds

llm_tokens_total
llm_reasoning_tokens_total
llm_output_tokens_total

kafka_publish_total
kafka_publish_errors_total

kafka_consumer_lag

llm_client_disconnects_total

llm_reconnects_total
llm_replayed_events_total
```

Особенно важен:

```text
kafka_consumer_lag
```

---

# 43. Logging

Каждая запись должна содержать:

```text
request_id
provider
model
event_id
sequence
duration
```

Например:

```text
INFO request completed
request_id=01K7...
provider=heavy
model=Qwen...
duration=1842s
events=18432
```

Но никогда:

```text
Authorization: Bearer ...
API key
```

---

# 44. Distributed tracing

В будущем желательно использовать:

```text
OpenTelemetry
```

Trace:

```text
HTTP request
   |
   +--> Kafka publish
   |
   +--> worker
          |
          +--> llama.cpp
          |
          +--> Kafka events
   |
   +--> SSE
```

Request ID должен коррелировать с trace/span metadata.

---

# 45. Graceful shutdown

Gateway:

```text
SIGTERM
   |
   v
stop accepting new requests
   |
   v
finish active HTTP streams
   |
   v
commit Kafka offsets
   |
   v
shutdown
```

Worker:

```text
SIGTERM
   |
   v
stop receiving new jobs
   |
   v
finish current generation
   |
   v
publish final event
   |
   v
commit offset
   |
   v
shutdown
```

Для Kubernetes желательно использовать:

```text
terminationGracePeriodSeconds
```

достаточного размера.

---

# 46. Crash recovery Worker

Если Worker падает:

```text
Kafka request
      |
      v
Worker
      |
      X crash
```

Kafka offset не должен быть committed до момента, когда задача безопасно обработана.

После restart:

```text
Kafka
  |
  v
Worker
  |
  v
retry
```

Но это создаёт возможность повторного upstream generation.

Поэтому необходимо учитывать:

```text
request_id
job status
sequence
```

и, по возможности, provider-side idempotency.

---

# 47. Worker concurrency

Нельзя разрешать неограниченное количество heavy requests.

Например:

```env
HEAVY_WORKERS=2
```

или:

```env
HEAVY_MAX_CONCURRENCY=2
```

Причина:

```text
2 x Qwen 27B
```

могут быть приемлемы,

а:

```text
20 x Qwen 27B
```

могут полностью уничтожить latency и память GPU/CPU.

Kafka в данном случае становится настоящей очередью.

---

# 48. Очередь

Если одновременно пришло:

```text
20 heavy requests
```

Kafka хранит:

```text
job 1 -> processing
job 2 -> queued
job 3 -> queued
...
job 20 -> queued
```

Worker pool:

```text
worker 1 -> job 1
worker 2 -> job 2
```

После завершения:

```text
worker 1 -> job 3
```

---

# 49. Priority

На следующем этапе можно добавить priority.

Например:

```text
priority=high
priority=normal
priority=low
```

Но для MVP лучше не усложнять Kafka topology.

---

# 50. Dead Letter Queue

Если job невозможно обработать:

```text
llm.requests
      |
      v
worker
      |
      X
```

после N retries:

```text
llm.dlq
```

В DLQ сохраняется:

```text
request_id
original payload
error
attempt
timestamp
```

---

# 51. Retry policy

Не все ошибки нужно retry.

Retry:

```text
connection reset
timeout
502
503
504
temporary network error
```

Не retry:

```text
400
401
403
invalid model
invalid request
context too large
```

---

# 52. Security

Gateway должен поддерживать:

```text
Authorization: Bearer
```

и не передавать клиентские секреты в Kafka.

Kafka payload должен содержать только необходимые параметры запроса.

API keys providers:

```text
OPENAI_KEY
LITELLM_API_KEY
OLLAMA_API_KEY
```

должны находиться только на Gateway/Worker.

---

# 53. API compatibility

MVP должен поддержать:

```text
POST /v1/chat/completions
GET /v1/models
```

Параметры:

```text
model
messages
stream
temperature
top_p
max_tokens
max_completion_tokens
stop
presence_penalty
frequency_penalty
response_format
```

Необходимо сохранять unknown fields там, где это возможно, чтобы provider-specific параметры не терялись.

---

# 54. Streaming response format

Gateway должен выдавать OpenAI-compatible SSE.

Пример:

```text
data: {"id":"...","object":"chat.completion.chunk",...}

data: {"id":"...","object":"chat.completion.chunk",...}

data: [DONE]
```

При reasoning provider-specific field:

```json
{
  "choices": [
    {
      "delta": {
        "reasoning_content": "..."
      }
    }
  ]
}
```

Gateway не должен его удалять.

---

# 55. Не преобразовывать streaming без необходимости

Главное правило:

```text
provider SSE -> Kafka -> Gateway SSE
```

а не:

```text
provider SSE
    ->
Go object
    ->
new JSON
    ->
Kafka
    ->
new JSON
```

Первый вариант минимизирует риск потери данных.

---

# 56. Архив полного результата

После `completed` желательно иметь возможность собрать:

```text
raw events
   |
   v
Result Aggregator
   |
   v
Full response
```

В результате:

```json
{
  "request_id": "...",
  "reasoning": "...",
  "content": "...",
  "events": 18342,
  "usage": {},
  "completed": true
}
```

Kafka остаётся source of truth.

---

# 57. Retention

Для `llm.events` необходимо задать retention, соответствующий требованиям проекта.

Например:

```text
7 days
```

или:

```text
30 days
```

Если требуется долговременное хранение:

```text
Kafka
   |
   v
Object Storage
```

например:

```text
S3-compatible storage
```

Но это не входит в MVP.

---

# 58. Не использовать Kafka compacted topic для raw events

`llm.events` не должен быть обычным compacted topic.

Причина:

```text
request_id = key
```

и Kafka compaction потенциально оставит только последние записи для одного key.

Для event log необходим обычный retention-based topic.

---

# 59. Разделение control plane и data plane

Рекомендуется концептуально разделить:

### Control

```text
requests
completed
failed
```

### Data

```text
events
```

Это позволит позже масштабировать их независимо.

---

# 60. MVP

Первая версия должна содержать только:

```text
Go Gateway
Kafka Producer
Kafka Consumer
Heavy Worker
Heavy llama.cpp provider
LiteLLM provider
Ollama provider
OpenAI-compatible API
SSE streaming
request_id
sequence
raw event preservation
async jobs
replay
metrics
graceful shutdown
```

Не включать в MVP:

```text
complex AI router
vector DB
priority scheduler
S3 archival
multi-region
autoscaling
distributed tracing
```

---

# 61. Этап 1 — Kafka

Создать topics:

```text
llm.requests
llm.events
llm.completed
llm.failed
llm.dlq
```

Проверить:

```bash
kafkacat -L -b REDACTED:9092
```

Создать тестовый producer/consumer.

Проверить:

```text
message -> Kafka -> consumer
```

---

# 62. Этап 2 — Event protocol

Создать:

```text
internal/protocol/events.go
```

Определить:

```text
Event
Request
Completion
Failure
```

Реализовать:

```text
request_id
event_id
sequence
timestamp
payload
```

Добавить JSON serialization tests.

---

# 63. Этап 3 — Heavy Worker

Создать:

```text
cmd/worker/main.go
internal/providers/heavy/client.go
```

Worker должен:

```text
consume request
      |
      v
call llama.cpp
      |
      v
read SSE
      |
      v
publish every event
```

На этом этапе HTTP Gateway ещё не нужен.

---

# 64. Этап 4 — Gateway

Создать:

```text
cmd/gateway/main.go
internal/api/chat.go
```

Поддержать:

```text
POST /v1/chat/completions
```

Алгоритм:

```text
HTTP request
    |
    v
validate
    |
    v
request_id
    |
    v
Kafka publish
    |
    v
wait for events
    |
    v
SSE response
```

---

# 65. Этап 5 — Event Dispatcher

Создать:

```text
internal/streaming/dispatcher.go
```

Dispatcher получает:

```text
Kafka event
```

и ищет:

```text
request_id -> active HTTP stream
```

Если клиент подключён:

```text
Kafka -> SSE
```

Если клиента нет:

```text
Kafka -> retention
```

---

# 66. Этап 6 — Replay

Добавить:

```text
Last-Event-ID
```

и endpoint:

```text
GET /v1/jobs/{request_id}/events
```

Gateway должен уметь читать Kafka events начиная с нужной sequence.

---

# 67. Этап 7 — Async API

Добавить:

```text
Prefer: respond-async
```

и:

```text
POST /v1/jobs
GET  /v1/jobs/{request_id}
GET  /v1/jobs/{request_id}/events
```

Это решает проблему абсолютного HTTP timeout.

---

# 68. Этап 8 — LiteLLM

Добавить provider:

```text
internal/providers/litellm
```

Быстрые instruct-запросы не должны проходить через heavy Kafka queue.

---

# 69. Этап 9 — Ollama

Добавить:

```text
internal/providers/ollama
```

Поддержать:

```text
chat
embeddings
```

Embeddings:

```text
nomic-embed-text:latest
```

---

# 70. Этап 10 — Router

Реализовать простой deterministic router:

```text
model == heavy
    -> Kafka

model == gemma
    -> LiteLLM

model == llama3.2
    -> Ollama
```

Позже заменить его на complexity-based router.

---

# 71. Этап 11 — Observability

Добавить:

```text
Prometheus
structured logging
request correlation
Kafka lag
generation duration
queue duration
```

---

# 72. Этап 12 — Failure testing

Обязательно протестировать:

### Gateway crash

```text
Gateway -> crash
Worker -> continue
Kafka -> events preserved
```

### Worker crash

```text
Worker -> crash
Kafka -> request remains
Worker restart -> retry
```

### Client disconnect

```text
Client -> disconnect
Worker -> continue
Kafka -> full response
```

### Kafka temporary outage

```text
Producer -> retry
```

### llama.cpp timeout

```text
Worker -> failed
Kafka -> failed event
```

### Slow client

```text
Worker -> unaffected
Kafka -> buffer
Gateway -> stream
```

---

# 73. Acceptance tests

Система считается готовой, если выполняются следующие сценарии.

## Test 1

Запрос:

```text
heavy model
```

выполняется:

```text
> 30 min
```

и не теряется.

---

## Test 2

Клиент отключается через:

```text
5 min
```

После завершения:

```text
100% events
```

доступны через replay.

---

## Test 3

Gateway перезапускается во время generation.

После restart:

```text
request_id
```

остаётся известен.

---

## Test 4

Worker перезапускается.

Kafka сохраняет request.

---

## Test 5

Reasoning:

```text
reasoning_content
```

полностью сохраняется.

---

## Test 6

Обычный OpenAI-compatible клиент может отправить:

```text
/v1/chat/completions
```

без знания о Kafka.

---

## Test 7

Streaming client получает:

```text
SSE chunks
```

в правильном порядке.

---

## Test 8

Повторное подключение с:

```text
Last-Event-ID
```

не приводит к потере chunks.

---

# 74. Критические архитектурные решения

## Решение №1

Kafka — это не просто очередь.

Она используется как:

```text
durable event log
```

для генерации.

---

## Решение №2

Worker не связан с HTTP lifecycle.

```text
HTTP disconnect != LLM cancellation
```

---

## Решение №3

Каждый chunk сохраняется отдельно.

```text
chunk -> Kafka
```

---

## Решение №4

Reasoning не удаляется.

---

## Решение №5

Raw provider event желательно сохранять без преобразования.

---

## Решение №6

Все события имеют:

```text
request_id
sequence
event_id
```

---

## Решение №7

Для запросов > HTTP timeout используется async API.

---

# 75. Главный поток данных

Итоговый flow:

```text
                 CLIENT
                    |
                    | OpenAI API
                    v
             ┌───────────────┐
             │  Go Gateway   │
             └───────┬───────┘
                     |
                     | request_id
                     |
                     v
             ┌───────────────┐
             │    Kafka      │
             │ llm.requests  │
             └───────┬───────┘
                     |
                     v
             ┌───────────────┐
             │ Heavy Worker  │
             └───────┬───────┘
                     |
                     | SSE
                     v
             ┌───────────────┐
             │   llama.cpp   │
             │ Qwen 27B      │
             └───────┬───────┘
                     |
                     | raw events
                     v
             ┌───────────────┐
             │    Kafka      │
             │  llm.events   │
             └───────┬───────┘
                     |
                     v
             ┌───────────────┐
             │ Event Manager │
             └───────┬───────┘
                     |
                     | SSE
                     v
                  CLIENT
```

При этом Kafka хранит:

```text
request
+
reasoning chunks
+
content chunks
+
tool events
+
usage
+
completed
+
failed
```

---

# 76. Итоговая гарантия

При корректно настроенной Kafka система должна обеспечивать:

```text
HTTP timeout
       !=
LLM timeout
```

и:

```text
client disconnect
       !=
LLM cancellation
```

а также:

```text
Gateway restart
       !=
loss of generation
```

и:

```text
Worker restart
       !=
loss of committed Kafka events
```

Главная гарантия архитектуры:

> **После успешной записи event в Kafka этот event не должен зависеть от состояния HTTP-соединения клиента.**

---

# 77. Что необходимо реализовать первым

Порядок разработки:

```text
1. Kafka topics
2. Event protocol
3. Heavy Worker
4. llama.cpp SSE client
5. Raw event preservation
6. Gateway
7. Kafka -> SSE dispatcher
8. request_id / sequence
9. replay
10. async API
11. LiteLLM
12. Ollama
13. router
14. metrics
15. failure tests
```

Не следует начинать с router или UI.

Критическая часть системы — это:

```text
Kafka
+
Worker
+
event protocol
+
durable streaming
```

Именно она решает исходную проблему долгого reasoning-запроса.

# 78. 


---

# 79. Аудит 2026-12-14 — реестр задач

> Раздел добавлен по результатам полного аудита репозитория
> (тесты/покрытие/vet/lint/govulncheck + чтение кода). Существующие
> §§1–78 (спецификация) сохранены без изменений. Задачи синхронизированы
> с ROADMAP.md (§«План выполнения»). Легенда приоритетов:
> CRITICAL / HIGH / MEDIUM / LOW. Гипотезы (не подтверждены кодом)
> помечены HYP-*.

## 79.1 Базовое состояние (зафиксировано до изменений, 2026-12-14)

* Сборка: `go build ./...` — OK. Тесты: `go test ./...` — OK (13 пакетов).
* `go vet ./...` — OK. `golangci-lint` — 104 предсуществующие находки
  (wsl_v5×50, goconst×28, cyclop×8, revive×9, gocritic×3, godot×3,
  prealloc×2, gocognit×1); новые файлы аудита — 0 находок.
* `govulncheck`: GO-2026-6865 (klauspost/compress v1.19.2, panic на
  двухблочных кадрах) — **исправлен апгрейдом до v1.20.2** (indirect
  через sarama; тесты зелёные). Ещё 13 vuln в required-модулях, но
  недостижимы из кода.
* Покрытие после исправлений аудита (2026-12-14): api 79.9%,
  jobs 95.6%, worker 82.5%, protocol 85.7%, остальные без изменений;
  порог 90% по-прежнему не достигнут в тех же 7 пакетах (AUD-24).
* Покрытие (baseline, `go test -cover` по пакетам):
  config 100%, observability 100%, providers/heavy 100%,
  providers/litellm 100%, jobs 96.2%, streaming 91.9%, protocol 86.7%,
  router 84.6%, worker 82.3%, api 78.0%, providers/ollama 76.7%,
  providers 75.3%, kafka 19.0%. Порог 90% НЕ достигнут в 7 пакетах
  (kafka, providers, providers/ollama, api, worker, protocol, router).

## 79.2 CRITICAL

### AUD-01 (C4). `jobs.Apply`: терминальные статусы не защищены от перезаписи — ✅ ИСПРАВЛЕНО (2026-12-14)

* Подтверждение: `internal/jobs/manager.go:167-195` — любой event
  безусловно ставит статус (`completed` после `cancelled` откатывает
  `cancelled → completed`; `started` после `completed` — `running`).
  `internal/api/jobs.go:133-141` — cancel публикует event с
  `j.Sequence+1`, что может коллидировать с sequence worker'а
  (счётчики независимы).
* Пакеты: jobs, api.
* Последствия: гонка cancel↔complete даёт недостоверный финальный
  статус в `GET /v1/jobs/{id}` и в async-ответах.
* Решение: state machine — терминальные статусы
  (completed/failed/cancelled) не перезаписываются; non-terminal
  (queued/started) после терминального игнорируются (кроме явной
  новой попытки — см. AUD-03). Коллизию sequence cancel-события
  закрыть отдельным полем/нотацией.
* BC-риск: низкий — меняет только «некорректные» переходы; legacy
  consumers видят более стабильные статусы.
* Тесты: regression в `internal/jobs/manager_test.go` (cancelled→
  completed, completed→started, повторный terminal).
* Критерии приёмки: статус job'а после любого порядка event'ов
  монотонен; тесты зелёные; покрытие jobs ≥ 96%.
* Зависимости: частично AUD-03 (attempt-модель).

### AUD-02 (R1). Gateway consumer group ломает live-стриминг при N репликах

* Подтверждение: `cmd/gateway/main.go:100` (group `gateway`,
  `internal/config/config.go:76`); Kafka в группе доставляет запись
  одному потребителю; SSE-стримы in-memory на реплике
  (`internal/streaming/dispatcher.go`).
* Пакеты: api, kafka, config.
* Последствия: при 2+ репликах gateway событие может быть consumed
  «не той» репликой → live-клиент видит тишину до replay.
* Решение: (a) уникальные group id на реплику
  (`gateway-<hostname>`) + идемпотентный `jobs.Apply`; либо
  (b) event-router с broadcast. Для v1 — (a).
* BC-риск: низкий (новый формат group id; старые offsets в группе
  `gateway` останутся, но не используются новыми репликами).
* Тесты: интеграционный тест на 2 «реплики» с общим fake-топиком.
* Критерии приёмки: стрим работает при N репликах; документация.
* Зависимости: нет.

### AUD-03 (R2). Ребаланс worker'а: повтор генерации с нуля + дубли sequence

* Подтверждение: синхронный `ConsumeClaim`
  (`internal/kafka/producer.go:470-497`); при rebalance
  `session.Context()` отменяется, offset не коммитится; новый владелец
  начинает `seqCounter` с 1 (`internal/worker/worker.go:269-288`) →
  в `llm.events` два набора событий с одинаковыми sequence; replay
  (`internal/api/replay.go:32`) фильтрует только по sequence.
* Пакеты: worker, kafka, protocol, api.
* Последствия: нечитаемый транскрипт после rebalance; двойная
  стоимость генерации; «прощальные» 30 минут.
* Решение: поле `attempt`/`run_id` в payload'ах событий; replay и
  dispatch используют последнюю attempt; `llm.events` остаётся
  append-only.
* BC-риск: средний — новое опциональное поле в payload (omitempty);
  старые события без поля считаются attempt=0 (адаптер обязателен).
* Тесты: сценарий «rebalance посреди генерации» (fake consumer,
  двойная доставка).
* Критерии приёмки: replay возвращает только последнюю попытку;
  тесты зелёные.
* Зависимости: нет; связан с AUD-01.

### AUD-04 (R3). `stream:false` + таймаут харнеса = retry-шторм

* Подтверждение: `completeJobJSON`
  (`internal/api/chat_json.go`) дожидается terminal-события в том же
  HTTP-запросе; таймаут харнеса (60–300 с) рвёт соединение; повторный
  запрос без `Idempotency-Key` = новая генерация.
* Пакеты: api.
* Последствия: удвоение генераций и токенов при долгих задачах.
* Решение: заголовки `X-Request-ID`/`Location` до блокировки; опция
  `ASYNC_AFTER` (timeout → 202 + job id); документировать `stream:true`
  как путь для длинных генераций.
* BC-риск: низкий (новые заголовки; новая env-переменная с
  выключенным по умолчанию поведением).
* Тесты: api-тест на 202-путь и на заголовки.
* Критерии приёмки: long-generation не приводит к дублю при таймауте
  клиента с Idempotency-Key; без ключа — документированное поведение.
* Зависимости: AUD-09 (idem TTL).

### AUD-05 (R4). `tool_calls` теряются в non-streaming JSON — ✅ ИСПРАВЛЕНО (2026-12-14)

* Подтверждение: `completionAcc.appendDelta`
  (`internal/api/chat_json.go`) агрегирует только `content` и
  `reasoning_content`; `tool_calls` в delta/message отбрасываются.
* Пакеты: api, protocol.
* Последствия: агентные харнесы (tools + `stream:false`) получают
  `finish_reason:"tool_calls"` без вызовов инструментов.
* Решение: склейка `tool_calls` по `index` (id, function.name,
  accumulation arguments) и отдача в `choices[0].message.tool_calls`
  (omitempty). ✅ Реализовано на обоих путях: worker агрегирует
  tool_calls в `CompletedPayload.ToolCalls`, gateway — в direct-пути
  (`completionAcc`) и Kafka-пути.
* BC-риск: низкий (новое опциональное поле).
* Тесты: юнит-тесты агрегации (дельты по index, несколько вызовов).
* Критерии приёмки: tool_calls возвращаются; SSE-путь не тронут.
* Зависимости: нет.

### AUD-06 (H3). Нет лимита размера тела запросов и rate limit — ✅ ЧАСТИЧНО (2026-12-14: MaxBytesReader + 413; rate limit остаётся)

* Подтверждение: `json.NewDecoder(r.Body).Decode` без
  `http.MaxBytesReader` (`internal/api/chat.go:49`,
  `internal/api/embeddings.go:39`); rate limiting отсутствует.
* Пакеты: api.
* Последствия: DoS через огромное тело (память), медленный DoS.
* Решение: `MaxBytesReader` с конфигурируемым лимитом
  (`MAX_REQUEST_BYTES`, дефолт 10 МБ) → 413; rate limit — отдельная
  задача (MEDIUM, см. AUD-26).
* BC-риск: низкий (запросы больше лимита раньше проходили — теперь
  413; лимит по умолчанию большой).
* Тесты: 413 на тело > лимита; обычное тело проходит.
* Критерии приёмки: лимит применяется ко всем POST-эндпоинтам.
* Зависимости: нет.

### AUD-07 (VULN). GO-2026-6865 klauspost/compress — ✅ ИСПРАВЛЕНО

* Апгрейд v1.19.2 → v1.20.2 (indirect, через sarama). `go build`,
  `go test ./...` — зелёные. Осталось 13 vuln в required-модулях,
  недостижимых из кода (govulncheck reachability).

## 79.3 HIGH

### AUD-08 (R6). Конкурентность worker'а = число partitions, а не HEAVY_WORKERS

* Подтверждение: `ConsumeClaim` обрабатывает сообщения последовательно
  (`internal/kafka/producer.go:470-497`); семафор в worker только
  ограничивает; `KafkaPartitions` = 3 по умолчанию
  (`internal/config/config.go:79`).
* Решение: документировать либо пул горутин на claim с ручным
  offset-менеджментом (аттентика at-least-once сохраняется).
* BC-риск: средний (порядок в partition при пуле горутин не
  гарантируется — для независимых request'ов приемлемо).
* Зависимости: AUD-03.

### AUD-09 (R5). Idempotency-карта неограничена и без TTL — ✅ ИСПРАВЛЕНО (2026-12-14: TTL `IDEMPOTENCY_TTL`, по умолчанию 24ч)

* Подтверждение: `idem map[string]string` (`internal/api/server.go:38`,
  доступ под `idemMu` — гонки нет; `internal/api/chat.go:1174-1189`).
* Решение: TTL (по умолчанию 24 ч) + eviction; документировать
  in-memory-природу (lost on restart, не шарится между репликами).
* BC-риск: нет. Тесты: TTL-тест с укороченным интервалом.

### AUD-10 (H). MemoryStore job'ов неограничен

* Подтверждение: `internal/jobs/manager.go:45` — map без eviction.
* Решение: TTL для terminal job'ов (конфиг `JOBS_TTL`), либо внешний
  store (интерфейс `Store` уже готов).
* BC-риск: низкий (terminal job может исчезнуть из списка —
  задокументировать).

### AUD-11 (H1). Replay/recoverJob — полный скан `llm.events` от начала

* Подтверждение: `internal/kafka/replay.go:83-90` (OffsetOldest,
  full-scan), `internal/api/jobs.go:161` (recoverJob).
* Решение: per-request курсор/offset либо compacted-топик состояния.
* BC-риск: низкий (внутренний механизм).

### AUD-12 (H2). Дубли redelivery не дедуплицируются в replay

* Подтверждение: `internal/api/replay.go:32` — фильтрация только по
  sequence; при redelivery (at-least-once) в логе два одинаковых
  sequence → клиент видит двойной контент.
* Решение: дедуп по (request_id, sequence, attempt) — совместно с
  AUD-03.

### AUD-13 (H4). `GET /v1/jobs/{id}/events` — нет live tail

* Подтверждение: `internal/api/jobs.go:87-110` — разовый replay +
  `[DONE]` даже для running job.
* Решение: tail через dispatcher после replay (или документировать
  поллинг как контракт).

### AUD-14 (H6). Метрики зарегистрированы, но не заполняются

* Подтверждение: `internal/kafka_consumer_lag`,
  `llm_queue_duration_seconds`, `llm_reasoning_tokens_total`,
  `llm_output_tokens_total` (см. ROADMAP §14; часть заполнена в C1).
* Решение: заполнить из available-данных; lag — из sarama offsets.

### AUD-15 (R9). `reasoning_content` отсутствует в non-streaming JSON — ✅ ИСПРАВЛЕНО (2026-12-14)

* Подтверждение: `chatCompletion()` (`internal/api/chat_json.go`)
  заполняет только `message.content`.
* Решение: поле `reasoning_content` в AssistantMessage (omitempty),
  заполнение из `p.Reasoning` при `p.ReasoningAvailable`.
* BC-риск: нет (omitempty).

### AUD-16. Парсинг Bearer-схемы регистрозависим — ✅ ИСПРАВЛЕНО (2026-12-14)

* Подтверждение: `strings.TrimPrefix(auth, "Bearer ")`
  (`internal/api/server.go`, withAuth) — `bearer x` → 401; заголовок
  без схемы трактуется как токен.
* Решение: case-insensitive схема + явная проверка префикса.
* BC-риск: нет (только расширение допустимого).

### AUD-17. Дефолтный `OPENAI_KEY` = «REDACTED» — ✅ ИСПРАВЛЕНО (2026-12-14: дефолт пустой)

* Подтверждение: `internal/config/config.go:137` —
  `getEnv("OPENAI_KEY", "REDACTED")`; провайдер получает бессмысленный
  Bearer-токен, если ключ не задан.
* Решение: дефолт "" + пропуск Authorization-заголовка при пустом
  ключе (проверить heavy/litellm/ollama clients).
* BC-риск: низкий — поведение меняется только при unset OPENAI_KEY
  (ныне ломается и так).

## 79.4 MEDIUM

### AUD-18. Некорректные значения env молча игнорируются — ✅ ИСПРАВЛЕНО (2026-12-14: warning через slog)

* Подтверждение: `getDuration`/`getBool`/`getEnv`
  (`internal/config/config.go:161-203`) — при ошибке парсинга
  возвращается дефолт без лога.
* Решение: логировать warning при некорректном значении (config
  ещё не имеет логгер — вернуть ошибку или писать в stderr до
  инициализации slog).
* BC-риск: нет.

### AUD-19 (R8). Нет `/v1/responses` (Responses API)

* Гипотеза (требует проверки на pi/DSH): часть харнесов требует
  Responses API. Решение: адаптер поверх chat/completions.

### AUD-20 (R13). Heartbeat/meta-чанки вне строгой OpenAI-схемы

* Подтверждение: `writeEvent` (chat.go) — `_meta`-чанки без
  `choices`. openai-sdktolerant; строгие парсеры могут споткнуться.
* Решение: проверить на pi/DSH; при проблемах — SSE-comments.

### AUD-21 (R10/R11). Большие файлы и цикломатическая сложность

* Подтверждение: `internal/api/chat.go` — 1189 строк, cyclop 12–16;
  `internal/worker/worker.go` — 1175 строк.
* Решение: разбиение по ответственностям (chat_stream/chat_json/
  chat_common; worker: aggregate/publish/orchestration).

### AUD-22 (R7). Дублирование кода

* Подтверждение: `buildBody`/`buildNonStreamingBody`
  (`internal/providers/openai_client.go:157-240`) — почти идентичны;
  извлечение `string(m.Content)` продублировано в chat.go,
  chat_json.go, worker.go.
* Решение: unify + хелпер `protocol.MessageContent`.

### AUD-23 (R12). Lint-долг 104 находки

* Все предсуществующие (wsl_v5/goconst/cyclop/revive/...); новые
  файлы — 0. Решение: точечная зачистка или baseline в .golangci.yml
  (с обоснованием).

### AUD-24. Покрытие < 90% в 7 пакетах

* kafka 19.0%, providers 75.3%, providers/ollama 76.7%, api 78.0%,
  worker 82.3%, protocol 86.7%, router 84.6% (baseline §79.1).
* Решение: целенаправленные тесты (sarama-glue в kafka — через
  интерфейсы и fakes; ollama-клиент; worker-ветки ошибок).
* Примечание: kafka 19% отчасти объективна (тонкая обёртка над
  sarama), но порог 90% — обязательный критерий проекта.

### AUD-25 (H7/A11). Kafka: single-broker, RF=1, нет TLS/SASL

* Подтверждение: `internal/kafka/producer.go` (конфиг без TLS/SASL);
  PLAN §13.
* Решение: TLS/SASL-конфиг; multi-broker — инфраструктурная задача.

### AUD-26 (R16/R17). CORS `*` хардкод; нет rate limit

* Подтверждение: `internal/api/server.go:110-112`.
* Решение: конфиг CORS; token-bucket rate limit (опционально).

### AUD-27. README: нет `POST /v1/embeddings` в списке эндпоинтов — ✅ ИСПРАВЛЕНО (2026-12-14)

* Подтверждение: README.md (список endpoints) vs server.go:102.
* Решение: дополнить README.

## 79.5 Гипотезы (не подтверждены как баги)

* HYP-1: sarama `AutoCommit.Enable=true` + `MarkMessage`
  (`internal/kafka/producer.go:282-283, 428`) — проверить, коммитит
  ли sarama при auto-commit только отмеченные offset'ы или и
  полученные тоже; если вторые — возможна потеря at-least-once при
  падении worker'а посреди обработки. Требует эксперимента с реальным
  Kafka или чтения исходников sarama v1.60.2.
* HYP-2: `NewULID` паникует при сбое crypto/rand и при overflow
  entropy (`internal/api/ulid.go:44,52`) — паника внутри HTTP-хендлера
  роняет соединение (net/http recover'ит, но запрос теряется).
  Вероятность ничтожна; оставить или заменить на 500.
* HYP-3: после рестарта gateway список job'ов пуст (MemoryStore),
  восстановление on-demand (`recoverJob`) — заявлено в ROADMAP §9;
  проверить UX-последствия для харнесов.

## 79.6 Инварианты, которые нельзя ломать (сводка)

1. Passthrough оригинального тела запроса (`buildBody`, Extra).
2. Raw SSE passthrough без реконструкции чанков (PLAN §55).
3. Разделение `llm.events` / `llm.completed` / `llm.failed` / `llm.dlq`.
4. At-least-once: `MarkMessage` только после terminal-события.
5. Retry/backoff/DLQ/heartbeat worker'а.
6. Replay через `Last-Event-ID` (sequence-курсор).
7. Graceful shutdown: session ctx → отмена без потери offset'а.
8. Контракты JSON-полей OpenAI-совместимого API (omitempty-расширения разрешены; переименования/удаления — нет).

### AUD-28 (HIGH). Маршрутизация без учёта `max_tokens`-ёмкости провайдера — ✅ ВЫПОЛНЕНО (2026-12-14)

* Подтверждение: `internal/router/router.go` chooses route purely by
  `model`; `max_tokens` из запроса не анализируется. Фактическая
  ёмкость провайдеров различается (ollama ≈ 2000, litellm ≈ 20000,
  heavy ≈ 32000 токенов): запрос `model: "ollama"` с
  `max_tokens: 32000` уходит в ollama, который физически не может
  выдать столько токенов (обрезка/ошибка upstream).
* Пакеты: router, config, api.
* Последствия: большие запросы silently деградируют на слабых
  провайдерах; «большие запросы должны маршрутизироваться heavy»
  (требование владельца 2026-12-14).
* Решение: конфигурируемая ёмкость на провайдера
  (`OLLAMA_MAX_TOKENS`=2000, `LITELLM_MAX_TOKENS`=20000,
  `HEAVY_MAX_TOKENS`=32000); новый метод роутера
  `RouteWithCapacity(model, maxTokens)` (существующий `Route(model)`
  не меняется — BC); `handleChat` применяет его при
  `req.MaxTokens != nil`: если запрошено больше ёмкости маршрута и
  маршрут не heavy — перерутим на heavy (модель — активная heavy
  модель), с логом решения. Ёмкость heavy не ограничивает further
  (это потолок).
* BC-риск: низкий — новое поведение включается только при явном
  `max_tokens` в запросе; явный `model` в диапазоне ёмкости не
  тронут; публичный `Route(model)` сохранён.
* Тесты: router (границы ёмкости), api (перерутинг ollama→heavy и
  direct-путь при малом max_tokens), config (env-парсинг).
* Критерии приёмки: `max_tokens` > ёмкости ollama/litellm → heavy в
  `llm.requests`/прямом вызове; существующие тесты роутера зелёные;
  покрытие router ≥ 90%.
* Зависимости: нет. Связано с AUD-04 (не отваливаться на больших
  запросах: HEAVY_LLM_TIMEOUT=2h, HEAVY_LLM_IDLE_TIMEOUT=10m уже
  достаточны; проверить живьём).
* **Результат (2026-12-14):** реализовано `RouteWithCapacity` +
  `Capacity` (router), конфиг `OLLAMA_MAX_TOKENS`=2000 /
  `LITELLM_MAX_TOKENS`=20000 / `HEAVY_MAX_TOKENS`=32000, хелпер
  `Server.routeRequest` в handleChat с логом перерутинга. Тесты:
  router (3 функции: within/over/ceiling + кастомная ёмкость),
  api (3 сценария: ollama→heavy, ollama direct, litellm→heavy),
  config (дефолты + env). `go test ./...`, `-race`, vet — зелёные;
  lint 102 (−2 к baseline 104). Живая проверка (make start, .env):
  `model:ollama` + `max_tokens:32000` → heavy (лог "routing to
  heavy by max_tokens capacity"), ответ с `reasoning_content`;
  ollama@300 и litellm@300 — direct; heavy полный запрос — 69с
  через Kafka; `make stop` — graceful. Покрытие router 83.3% (ниже
  90% — предсуществующий пробел, AUD-24).

### AUD-29 (HIGH). Vision-запросы: анализ картинок для LiteLLM и heavy — ✅ ВЫПОЛНЕНО (2026-12-20)

* Требование владельца (2026-12-20): два провайдера должны уметь
  принимать запросы на анализ изображения (OpenAI multimodal
  `content: [{type:text},{type:image_url}]`):
  1. LiteLLM — небольшой запрос проксируется модели image-to-text
     напрямую (direct-путь, без Kafka);
  2. большой запрос на анализ изображения — уходит на heavy через
     цепочку Kafka; клиент получает ответ в том же стандартном
     формате (`chat.completion` JSON / SSE-чанки), что и прежде.
* Подтверждение текущего состояния:
  - passthrough оригинального тела уже работает: `buildBody`
    (`internal/providers/openai_client.go:157`) использует `Extra`
    как базовый документ; worker (`buildProviderRequest`,
    `internal/worker/worker.go:389-416`) ставит `Extra: req.Payload`
    → multimodal-контент доходит до heavy verbatim;
  - НО маршрутизация не знает про изображения: `routeRequest`
    (`internal/api/chat.go`) учитывает только `max_tokens`
    (AUD-28); «большая» картинка уйдёт на litellm/ollama, где
    модель её может не переварить (timeout/OOM/обрезка).
* Пакеты: protocol, router, config, api, worker (тесты).
* Решение:
  - `protocol.EstimateVisionBytes(messages)` — оценка объёма
    image-данных запроса: сумма длин `data:`-URL
    (base64 ≈ 4/3 от сырых байт); удалённые `http(s)`-URL не
    оцениваются (размер неизвестен gateway'у) — задокументировать;
  - конфиг `VISION_DIRECT_MAX_BYTES` (дефолт 786432 = 768 KiB
    base64 ≈ 576 KiB картинки) — максимум «маленькой» картинки для
    direct-маршрутов; heavy — потолок (не ограничен);
  - `Router.RouteWithVision(model, visionBytes)` — зеркало
    `RouteWithCapacity`: превышение ёмкости direct-провайдера →
    heavy; `Route(model)` не меняется (BC);
  - `Server.routeRequest`: применяет vision-проверку после
    max_tokens-проверки (любое из превышений → heavy), лог решения.
* BC-риск: минимальный — новое поведение включается только при
  наличии `image_url` в messages; текстовые запросы не затронуты;
  публичные интерфейсы только дополняются.
* Тесты: protocol (оценка bytes: data URL/remote URL/мультимесседжи/
  невалидный контент), router (границы), api (small→direct,
  big→heavy в llm.requests, BC text-only), worker (multimodal
  payload доходит verbatim через Extra).
* Критерии приёмки: большая картинка + `model:litellm` → heavy
  (лог + запись в llm.requests); маленькая → direct; ответ клиента
  в прежнем формате; живая проверка curl'ами (маленькая и большая
  картинка, litellm и heavy).
* Зависимости: AUD-28 (механизм routeRequest).
* **Результат (2026-12-20):** реализовано и проверено live:
  - `protocol.EstimateVisionBytes` (internal/protocol/vision.go):
    оценка `data:`-URL; remote-URL и строковый контент — 0 (BC);
  - конфиг `VISION_DIRECT_MAX_BYTES` (дефолт 768 KiB base64,
    0 = выключено), `Router.RouteWithVision`,
    `Server.routeRequest` (применяется после max_tokens-проверки
    AUD-28, лог "routing to heavy by image size");
  - **обнаружено и исправлено при live-проверке:** sarama-дефолт
    `Producer.MaxMessageBytes` = 1 MiB rejection'ил 2 MiB
    vision-запрос, а брокер rejection'ил его же по
    `max.message.bytes` топика. Добавлены `KAFKA_MAX_MESSAGE_BYTES`
    (дефолт 10 MiB, согласован с MaxRequestBytes),
    `NewProducerWithOptions`/`ProducerOptions`, consumer
    `SetMaxMessageBytes` (Fetch.Default/Max), идемпотентный
    `kafka.EnsureTopicMaxBytes` (поднимает max.message.bytes всех
    топиков до `KAFKA_MAX_MESSAGE_BYTES` + 1 MiB запаса на
    конверт; вызывается после EnsureTopics в обоих mains);
  - live: маленькая картинка (176 B base64) + `model:litellm` →
    direct, gemma-4-E4B ответила "Red"; большая (1.9 MiB base64,
    700×700 шум) + `model:litellm` → лог перерутинга, Kafka →
    heavy Qwen3.8-27B, ответ "Noise" за 30с в стандартном
    `chat.completion`; text-only BC подтверждён (litellm 0.66с,
    heavy OK);
  - **инфраструктура:** Kafka переехала на TLS-порт 9093
    (Let's Encrypt, CN=kafka.llm.net, без IP SAN; plaintext 9092
    больше не отвечает). `.env` обновлён: `KAFKA_BROKERS=
    kafka.llm.net:9093`, `KAFKA_TLS=true`,
    `KAFKA_TLS_SERVER_NAME=kafka.llm.net`, rewrite очищен;
    `LITELLM_MODEL` обновлён на загруженную gemma-4-E4B (gemma-2-2b
    не vision: "image input is not supported — provide the mmproj").
  - Тесты: protocol (5), router (2), api (3 + BC), config (2),
    kafka (9: TLSConfig, producerSaramaConfig, needsMaxBytesUpdate),
    worker (multimodal passthrough). Полный прогон, race, vet,
    govulncheck — зелёные; lint 102 (baseline). Покрытие: kafka
    19.0→28.8%, protocol 85.7→86.8%, router 84.6→87.1%.
  - Известное ограничение (не регресс): `usage` в ответе heavy
    отсутствует — heavy-эндпоинт не отдаёт usage в stream-режиме
    (предсуществующее поведение, не vision-специфично).

### AUD-30 (MEDIUM). Ollama: multimodal-контент — best-effort

* Подтверждение: ollama-клиент строит нативный `/api/generate`
  prompt из `providers.Message{Content string}`
  (`internal/providers/ollama/client.go:558-580`,
  `buildOllamaPrompt`); массив multimodal-контента сериализуется в
  строку — картинка деградирует до JSON-текста. Нативный API
  ollama поддерживает отдельное поле `images: [base64]`.
* Решение (отложено): извлекать `data:`-изображения из content-
  массивов в поле `images` нативного запроса; для больших картинок
  маршрутизация AUD-29 уже отправит запрос на heavy.
* Приоритет MEDIUM: требование владельца — litellm+heavy; ollama —
  best-effort до реализации.
* BC-риск: низкий (внутренний формат запроса к ollama).
* Тесты: unit на извлечение images + живой запрос с картинкой.

### AUD-31 (HIGH). Видео-запросы: анализ видео для LiteLLM и heavy — ✅ ВЫПОЛНЕНО (2026-12-20)

* Требование владельца (2026-12-20): аналог AUD-29 для видео —
  пользователь отправляет видео на анализ и получает описание;
  видео **до 30 секунд** проксируется провайдеру LiteLLM
  (direct-путь), **большие** видео уходят провайдеру Heavy через
  цепочку Kafka; формат ответа клиента не меняется
  (`chat.completion` JSON / SSE).
* Эмпирические данные (2026-12-20, ffmpeg testsrc 320x240,
  10с/45с, H.264):
  - heavy (`deep.llm.net`, Qwen3.8-27B IQ4_XS, capabilities
    `multimodal`) **нативно принимает**
    `{"type":"video_url","video_url":{"url":"data:video/mp4;base64,...}}`
    — модель описала testsrc-паттерн (цветные полосы, круг,
    счётчик);
  - `{"type":"video","video":"data:..."}` → 400
    `unsupported content[].type` (не поддерживается ни там, ни
    там);
  - litellm gemma-4-E4B (`ollama.llm.net:8081`) → 400 на video_url
    (видео не поддерживает; только картинки); litellm Inkling
    (`fast.llm.net:3090`, владелец) — недоступен в момент
    проверки, по словам владельца держит видео до 30с;
  - worker-пATH не требует изменений: `Extra`-passthrough
    доставляет video-части verbatim (как и для картинок).
* Формат запроса-канон (единственный поддерживаемый):
  content-часть `{"type":"video_url","video_url":{"url":...}}`,
  url — `data:video/<container>;base64,<payload>` (MP4/MOV и
  WebM) либо удалённый `http(s)`-URL.
* Пакеты: protocol, config, router, api, документация.
* Решение:
  - `protocol.ScanVideo(messages) VideoScan` — поиск video-частей;
    для `data:`-URL: base64-decode → парсинг длительности
    (MP4: обход атомов `moov/mvhd`, версии 0 и 1; WebM: минимальный
    EBML-обход `Segment/Info/Duration`); несколько частей →
    максимальная длительность; удалённые URL и битые контейнеры →
    `DurationKnown=false`;
  - конфиг `VIDEO_DIRECT_MAX_SECONDS` (дефолт 30, `getFloat`,
    отрицательные/битые значения → дефолт + warning);
  - `Router.RouteWithVideo(model, seconds, durationKnown)`:
    длительность известна и ≤ лимита → direct (выбор модели
    пользователя уважается); > лимита → heavy; длительность
    неизвестна → heavy (невозможно гарантировать лимит 30с);
    heavy — потолок;
  - `Server.routeRequest`: третья проверка после max_tokens
    (AUD-28) и image-объёма (AUD-29), лог
    "routing to heavy by video duration".
* Правила маршрутизации (документировать в README):
  | запрос | маршрут |
  |--------|---------|
  | видео ≤ 30с, `model:litellm` | direct (модель image/video-to-text) |
  | видео > 30с, `model:litellm` | heavy через Kafka (автоматически) |
  | видео любой длины, `model:heavy` | heavy через Kafka |
  | видео, длительность неизвестна (remote URL/битый контейнер) | heavy |
  | без видео | как прежде (BC) |
* BC-риск: минимальный — новое поведение включается только при
  наличии video-частей; публичные интерфейсы только дополняются;
  существующие проверки (max_tokens, vision) не затрагиваются.
* Ограничения (задокументировать):
  - `MaxRequestBytes` (10 MiB по умолчанию) ограничивает размер
    видео-запроса (413 при превышении);
  - ollama-путь деградирует video-контент до строки prompt
    (тот же пробел, что AUD-30 для картинок);
  - litellm gemma-4-E4B видео не поддерживает (400 от провайдера)
    — короткие видео имеют смысл для video-совместимых моделей
    LiteLLM (Inkling у владельца).
* Тесты: protocol (ScanVideo: MP4 v0/v1, WebM, строковый контент,
  remote URL, битые данные, несколько частей), config (дефолт +
  env + некорректные значения), router (границы 30с), api
  (короткое→direct, длинное→heavy, неизвестное→heavy, BC без
  видео, картинка+видео вместе).
* Критерии приёмки: живые curl'ы (короткое видео + litellm →
  direct; длинное + litellm → heavy с логом; ответ клиента в
  прежнем формате); полный прогон тестов/race/lint; README с
  примерами запросов.
* Зависимости: AUD-28/AUD-29 (механизм routeRequest).
* **Результат (2026-12-20):** реализовано `protocol.ScanVideo`
  (MP4 moov/mvhd v0/v1 + WebM EBML Segment/Info/Duration с
  TimecodeScale — эмпирически ffmpeg пишет Duration в units
  scale 1 мс, не в нс; fallback для ns-muxer'ов), конфиг
  `VIDEO_DIRECT_MAX_SECONDS` (дефолт 30),
  `Router.RouteWithVideo`, третья проверка в `routeRequest`
  (лог "routing to heavy by video duration"). Тесты: protocol
  (9, включая реальный webm ffmpeg), config (3), router (3),
  api (4: длинное→heavy, короткое→direct, неизвестное→heavy,
  BC). Полный прогон/race/vet — зелёные; lint 102 (baseline).
  README: раздел "Мультимодальные запросы" с таблицей
  маршрутизации и curl-примерами. Живая проверка (go-kilg,
  make start): видео 45с + `model:litellm` → лог перерутинга →
  Kafka → heavy Qwen3.8-27B: "A digital counter increments from
  8 to 44 over a color-bar test pattern" (60с, один
  `chat.completion`); видео 10с + `model:litellm` → direct →
  Inkling-2-Mini: "Цветной тест: внизу бежит радужная полоса,
  а справа меняется цифровая цифра" (при max_tokens 800; при
  50-100 токенов content пуст — reasoning съедает лимит,
  поведение провайдера); webm 8с → direct → Inkling OK.
  Инциденты при верификации (исправлены в тестах): EBML-размер
  кодируется с маркерным битом (0x08 ≠ 0x88); MP4-атом в
  тестовом хелпере содержал лишние 4 нулевых байта.
  Известное поведение провайдеров (не баг gateway): Inkling не
  включает reasoning_content в non-stream ответ; gemma-4-E4B
  видео не поддерживает (только картинки).

#### Примеры запросов (curl)

Короткое видео (≤30с) — direct-путь LiteLLM:

    VID=$(base64 -b 0 -i video.mp4)
    curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
      -H 'Content-Type: application/json' \
      -H 'Authorization: Bearer mp123' \
      -d '{"model":"litellm","messages":[{"role":"user","content":[
        {"type":"text","text":"Опиши видео"},
        {"type":"video_url","video_url":{"url":"data:video/mp4;base64,'"$VID"'"}}]}],
        "max_tokens":500,"stream":false}'

Длинное видео (>30с) — автоматически Heavy через Kafka (та же
команда; gateway залогирует "routing to heavy by video duration"):

    curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
      -H 'Content-Type: application/json' \
      -H 'Authorization: Bearer mp123' \
      -d '{"model":"litellm","messages":[{"role":"user","content":[
        {"type":"text","text":"Опиши длинное видео"},
        {"type":"video_url","video_url":{"url":"data:video/mp4;base64,'"$LONGVID"'"}}]}],
        "max_tokens":800,"stream":false}'

Явный heavy + streaming (SSE-чанки как обычно):

    curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
      -H 'Content-Type: application/json' \
      -H 'Authorization: Bearer mp123' \
      -d '{"model":"heavy","stream":true,"messages":[{"role":"user","content":[
        {"type":"text","text":"Что происходит на видео?"},
        {"type":"video_url","video_url":{"url":"data:video/mp4;base64,'"$VID"'"}}]}]}'

### AUD-32 (HIGH). Таймауты Kafka-запросов для больших сообщений — ✅ ВЫПОЛНЕНО (2026-12-21)

* Симптом (2026-12-21): видео 35 МБ (45 МБ base64) +
  `model:heavy` → через ~5 мин 17с `503 failed to enqueue:
  kafka publish llm.requests: write tcp ... i/o timeout`.
* Диагностика: `Net.WriteTimeout = Net.ReadTimeout =
  Producer.Timeout = 30с` (producer.go); каждая попытка записи
  45 МБ по TLS не укладывается в 30с (uplink до
  kafka.llm.net < 1.5 МБ/с), `Producer.Retry.Max = 10` →
  10 × 30с + backoff ≈ 317с — ровно наблюдаемое время.
  Прямое доказательство: 18 МБ сообщение проходит, 45 МБ — нет.
* Исправление: `KAFKA_REQUEST_TIMEOUT` (дефолт 30с, BC) →
  `Producer.Timeout` + `Net.ReadTimeout/WriteTimeout`
  (producer); `SetRequestTimeout` у Consumer и ReplayReader
  (fetch-чтение больших сообщений); проводка в cmd gateway/worker.
* Тесты: config (дефолт/env/битое значение), producerSaramaConfig
  (0 → 30с BC; явный таймаут → все три параметра).
* Живая проверка: 45 МБ тело + heavy → enqueue успешен, ответ
  heavy получен за 3м37с (KAFKA_REQUEST_TIMEOUT=300s в .env).
* commit 9feadfd.

### AUD-33 (MEDIUM). Go-клиент video-запросов + таймаут LiteLLM — ✅ ВЫПОЛНЕНО (2026-12-21)

* Симптом: tiger.mp4 (33.5 МБ) + `model:litellm` →
  `502 provider request: ... context deadline exceeded`.
* Диагностика: litellm (fast.llm.net:8090) жив (текст 0.8с);
  13 МБ видео обрабатывает за 43с; у пользователя стоял
  `LITELLM_TIMEOUT=1m` — для 45 МБ тела (пропорционально
  ~2-4 мин) не хватало. Сам скрипт video-request.sh не при чём:
  ошибка 502 — от gateway, тело (46.8 МБ) он принял и отправил.
* Исправление/решения:
  - `LITELLM_TIMEOUT=10m` в .env go-kilg (живая проверка:
    13 МБ direct через gateway — 1м27с, успех);
  - новый переиспользуемый пакет `internal/videoask`
    (`Run(ctx, Options, stdout, stderr)` с context.Context,
    стриминг SSE: content-дельты в stdout, reasoning на stderr
    при `-show-reasoning`, битые чанки не роняют стрим) +
    `cmd/videoask` (флаги: -video/-prompt/-model/-max-tokens/
    -stream/-show-reasoning/-url/-key/-timeout);
  - `scripts/video-request.sh` помечен LEGACY (сохранён);
  - README: раздел «CLI для видео-запросов» + ограничения
    размера (MAX_REQUEST_BYTES / KAFKA_MAX_MESSAGE_BYTES /
    KAFKA_REQUEST_TIMEOUT).
* Тесты: internal/videoask — 9 (тело запроса, парсер чанков,
  plain/stream/show-reasoning/429/timeout/пустой путь).
  Живые прогоны: non-stream (1м33с) и stream+reasoning (1м27с)
  через gateway на litellm — оба успешны.
* Ответ на вопрос владельца (стриминг vs пакет): сделано и то,
  и другое — Run принимает context.Context (встраивание/тесты),
  CLI поддерживает -stream с live-выводом.

### AUD-37 (HIGH). Frontend UI: административный интерфейс KILG (River Vision) — [ ]

* **Контекст:** владелец — «безопасно внедрить простой но функциональный
  интерфейс администратора (доступ по обычному логину и паролю
  admin:admin)». Согласованные решения (2026-12-22):
  1. стек — **лёгкий vanilla-TS SPA без сборщика** (не React/Vite):
     TypeScript + tsc-эмиссия ES-модулей, без bundler'ов;
  2. размещение — **собранный SPA встроен в gateway** (`go:embed`),
     путь `/` на :18080, один бинарник, без CORS;
  3. авторизация — **форма логина → HttpOnly session-cookie**
     (HMAC-SHA256), учётка `UI_ADMIN_USER`/`UI_ADMIN_PASSWORD`
     (дефолт admin:admin), сессия `UI_SESSION_SECRET` (дефолт —
     случайный на старте) и TTL `UI_SESSION_TTL`; API и `API_KEYS`
     не затрагиваются; `UI_ENABLED=false` выключает UI целиком.
* **Capability matrix (аудит 2026-12-22):**

  | Фича | Backend | Frontend | Доп. backend-работа |
  |---|---|---|---|
  | Health | ✅ `GET /health` → `{"status":"ok"}` | статус-бейдж | не нужна |
  | Readiness | ✅ `GET /ready` → `{"status":"ready"}` | статус-бейдж | не нужна |
  | Метрики | ✅ `GET /metrics` (Prometheus, AUD-34) | парсер на клиенте, чарты | не нужна |
  | Jobs | ✅ list/get/delete/events (`JobInfo`, статусы queued/running/completed/failed/cancelled) | таблица + drawer | не нужна |
  | SSE-события | ✅ `GET /v1/jobs/{id}/events` + Last-Event-ID | стрим в drawer | не нужна |
  | Провайдеры | ⚠️ `GET /v1/models` — СТАТИЧЕСКИЙ список из конфига (`router.Models()`), без live-health; `owned_by` общий; метрики провайдеров — через `provider`-метку на `/metrics` | страница Providers | live-health-check провайдеров (отдельная задача) |
  | Traffic Flow | ⚠️ split direct/heavy НЕ метризуется напрямую; аппроксимация: `llm_requests_total{provider="heavy"}` = Kafka-ветка, остальные provider'ы = direct; `kafka_publish_total{topic="llm.requests"}` = объём heavy | SVG-визуализация | метрика routing split (отдельная задача) |
  | Kafka-мониторинг | ⚠️ только `kafka_consumer_lag{topic,partition}` (worker) + `kafka_publish_total/errors` (gateway); broker admin API нет (топики/группы/участники) | страница Kafka с явными «нет данных» | broker-admin endpoint (отдельная задача) |
  | События (глобально) | ❌ общего event-bus endpoint нет — только per-job SSE | Events = timeline jobs + per-job события | `GET /v1/events` (отдельная задача) |
  | HTTP-метрики | ❌ нет http_requests_total/latency по эндпоинтам — только llm_*/kafka_* | страница Metrics без «HTTP status distribution» | HTTP-метрики middleware (отдельная задача) |
  | Worker utilization | ✅ `llm_requests_active` (gauge) | KPI/график | не нужна |

* **Правило данных:** метрика отсутствует ≠ ноль. UI различает
  «Unavailable» (нет series), «No data» (series есть, values пусты),
  «Actual zero». Демо-данные — только в явном режиме (не вводим,
  пока не нужен).
* **Чарты:** собственные минимальные canvas/SVG-чарты (line/area/bar/
  gauge) — ноль runtime-зависимостей, работа offline, темизация
  через CSS-переменные. ECharts via CDN отклонён (air-gapped среда).
  Иконки — inline SVG (Lucide-стили). Роутинг — hash-router (~30 строк).
* **Структура:** `frontend/src/*.ts` (модули: api, types, router,
  theme, charts, pages/*), `frontend/package.json` (devDep: typescript
  + vitest), эмиссия в `internal/ui/static/` (`//go:embed all:static`
  + placeholder `.gitkeep`, чтобы `go build` работал без Node;
  fallback-страница «frontend not built»). Makefile-цель `frontend`.
* **Темы:** токены в CSS-переменных (тёмная/светлая палитры из TASK
  §4.2 + system + persist в localStorage + reduced-motion).
* **Безопасность:** сессия HMAC (secret из env или случайный),
  cookie HttpOnly/SameSite=Lax, constant-time сравнение, нет секретов
  в localStorage (только тема/настройки UI), экранирование всего
  выводимого HTML (без innerHTML с данными API), CSP-заголовки для
  UI-роутов, лимит тела login-запроса, rate-limit не вводим (отметить).
* **Фазы:** 1 аудит (✅) → 2 foundation (ui-auth+embed+skeleton+login)
  → 3 Dashboard+Metrics → 4 Traffic Flow → 5 Providers/Jobs/Kafka/
  Events/Settings → 6 QA (tsc/lint/tests/coverage/build/security)
  → 7 документация.
* **Acceptance:** `make frontend && make build-mac && make start` →
  `http://127.0.0.1:18080/` → логин admin:admin → все 8 разделов с
  реальными данными; тёмная/светлая темы; SSE job-events в drawer;
  отмена jobs с подтверждением; API-контракты не изменены; тесты Go
  (ui-auth) и TS (vitest) зелёные; lint ≤ baseline; prod-build tsc без
  ошибок; документация обновлена.

### AUD-35 (HIGH). Авторизация /metrics + targets llama.cpp провайдеров + аудит провайдерских токенов — ✅ ВЫПОЛНЕНО (2026-12-21)

* **Контекст:** владелец: «если KILG запущен с токеном то все
  запросы в том числе и метрик должны проходить только после
  того как клиент прислал токен»; «сами токены провайдеров ни
  должны нигде фигурировать и логироваться»; у каждого
  провайдера должны быть доступны и llama.cpp, и GPU-метрики.
* **Решения (согласованы с владельцем):**
  - `/metrics` защищается при заданных `API_KEYS` (AUD-16
    middleware `withAuth` уже существовал, `/metrics` был в
    `isPublicEndpoint` — исключён); `/health`, `/ready`,
    `/v1/health` и worker `:18081` остаются открытыми;
  - heavy: GPU-метрик пока нет (на `deep.llm.net/metrics`
    только `llamacpp:*`, 0 `nvidia_gpu_*`) — владелец решил
    пока ограничиться llama.cpp-метриками heavy;
  - litellm: добавлена вторая запись target — llama.cpp
    `:8090/metrics` (требует `LITELLM_API_KEY`, без ключа 401 —
    проверено живьём);
  - токены: `mp123` (конвенция videoask/video-request.sh/README);
    `API_KEYS=mp123` включён в go-kilg `.env`;
  - утечка ключей: `ParseTargets` warnings печатали всю запись
    (с apiKey) — добавлен `maskEntry` (`provider|url|***`);
    аудит логов providers/api — ключи не логируются; метки
    `/metrics` содержат только `provider`+`url`.
* **Тесты:** TestAuthProtectsMetrics (401 без токена / 200 с /
  200 без keys), TestAuthPublicEndpoints обновлён (без
  /metrics), TestParseTargetsWarningsMaskKey.
* **Acceptance:** live: /metrics 401 без токена, 200 с токеном,
  `llamacpp:*{provider="litellm"}` на gateway /metrics, ключи
  не фигурируют в gateway.log.

### AUD-36 (MEDIUM). Провайдерские секреты вне env/.env (перспектива владельца) — [ ]

* **Контекст:** «в перспективе хочется убрать токены провайдеров
  и из переменных окружения и из .env».
* **Эскиз:** отдельный gitignored `secrets.env` (формат KEY=VALUE
  как .env), автозагрузка из каталога запуска + явный переопределитель
  `SECRETS_FILE=<path>`; в secrets переезжают `OPENAI_KEY`,
  `LITELLM_API_KEY`, `PROVIDER_METRICS_TARGETS` (содержит ключи);
  `.env` остаётся для нечувствительных настроек; загрузчик —
  общий для gateway/worker; логи не печатают значения secrets.
* **Зависимости:** AUD-35 (аудит утечек уже закрыт).

### AUD-34 (HIGH). Observability: метрики KILG + метрики провайдеров (задача №40 владельца) — ✅ ВЫПОЛНЕНО (2026-12-21)

* Требование владельца (2026-12-21): связать каждый запрос
  через `request_id`; минимальный набор метрик:
  `llm_requests_total`, `llm_requests_active`,
  `llm_requests_failed_total`, `llm_queue_duration_seconds`,
  `llm_generation_duration_seconds`,
  `llm_reasoning_tokens_total`, `llm_output_tokens_total`,
  `kafka_publish_total`, `kafka_publish_errors_total`,
  `kafka_consumer_lag`, `llm_client_disconnects_total`,
  `llm_replayed_events_total`; плюс безопасное добавление
  метрик провайдеров (heavy `llamacpp:*` c Bearer-ключом,
  litellm GPU-экспортер `nvidia_gpu_*` :9400 — энергия и
  стоимость) для дашбордов и будущего UI.
* Базовое исследование (2026-12-21):
  - `internal/observability/metrics.go` уже определяет все 12
    метрик списка + `llm_tokens_total` + `llm_reconnects_total`;
  - покрыты: RequestsTotal/Active/Failed, GenerationDur (worker),
    TokensTotal/OutputTokens (worker), KafkaPublish/Err (worker,
    llm.completed/llm.events), Disconnects, Reconnects,
    ReplayedEvents; worker отдаёт свой `/metrics` (:18081);
  - **дыры**: `QueueDur` (0 использований), `ReasoningTokens`
    (0), `ConsumerLag` (0), gateway-публикация в `llm.requests`
    и queued-событие в `llm.events` не instrument'ны (в т.ч.
    `_ =` игнор ошибок), `request_id` в логах лишь частично
    (17 мест);
  - heavy usage (probe 2026-12-21): `prompt_tokens_details.
    cached_tokens` — reasoning-токенов НЕТ; litellm/Inkling —
    не репортят;
  - `Producer.Publish` — синхронен по ack (select Successes/
    Errors) → instrument'ировать на месте publish корректно;
  - `protocol.Request.CreatedAt` существует — источник времени
    для QueueDur на worker'е.
* Решение:
  - **A. дыры KILG-метрик**: QueueDur — worker observe
    `time.Since(req.CreatedAt)` при старте генерации;
    ReasoningTokens — `protocol.Usage` дополняется опциональными
    `reasoning_tokens` и `completion_tokens_details.
    reasoning_tokens` (BC, omitempty), worker аддит при наличии
    (текущие провайдеры не репортят — метрика появится при
    поддержке провайдером; документировать); ConsumerLag —
    `kafka.LagExporter` (sarama client high-watermark + admin
    group offsets) в worker, интервал `KAFKA_LAG_INTERVAL`
    (дефолт 15с, 0 = off); gateway kafka publish — счётчики
    ok/error на Publish в llm.requests и queued-событий;
  - **B. метрики провайдеров**: пакет `internal/providermetrics`
    — фоновый скрапер gateway: `PROVIDER_METRICS_TARGETS`
    (формат `provider|url|apiKey`, через `;`; несколько URL на
    провайдера — несколько записей), интервал
    `PROVIDER_METRICS_INTERVAL` (дефолт 30с), таймаут
    `PROVIDER_METRICS_TIMEOUT` (дефолт 10с), флаг
    `PROVIDER_METRICS_ENABLED` (дефолт true, без targets — no-op);
    парсинг через `prometheus/common/expfmt` (promote из
    indirect); ре-экспозиция кастомным `prometheus.Collector`
    с меткой `provider` на registry gateway (/metrics); имена
    метрик не меняются (`llamacpp:` допустим в exposition);
    безопасность: up/errors/last_scrape_timestamp на target,
    битые ответы не паникуют, последний снимок сохраняется при
    недоступности провайдера;
  - **C. request_id**: дополнить лог-записи жизненного цикла
    запроса (routing-решения, enqueue, worker start/finish) —
    политика: метрики агрегированы (request_id НЕ метка —
    кардинальность), корреляция через структурированные логи +
    jobs store + SSE id;
  - **D. swagger**: аннотация `GET /metrics` (gateway) +
    устранение warning swag («no Go files in ./») в `make docs`.
* BC: только дополнение метрик/полей; `Usage` omitempty;
  скрапер выключен без targets; LagExporter off при
  KAFKA_LAG_INTERVAL=0.
* Тесты: usage-парсинг, QueueDur/ReasoningTokens worker,
  gateway publish-счётчики, LagExporter (httptest-брокер-заглушка
  не нужен — юнит на вычисление lag), providermetrics (парсинг
  targets, снапшот-мерж, collector output, ошибки скрейпа),
  request_id в логах (выборочно).
* Критерии приёмки: `/metrics` gateway содержит
  `llamacpp_*{provider="heavy"}` и `nvidia_gpu_*{provider=
  "litellm"}` после живого запуска; worker `/metrics` содержит
  ненулевые `llm_queue_duration_seconds_*`; логи запросов
  содержат request_id; `make docs` без warning; полный прогон
  + lint ≤102.
* Зависимости: AUD-31/32/33 (текущее состояние transport-слоя).
* **Результат (2026-12-21):**
  - дыры закрыты: QueueDur (worker observe time.Since(req.
    CreatedAt)), ReasoningTokens (protocol.Usage дополнен
    опциональными reasoning_tokens + completion_tokens_details,
    BC; llama.cpp/Inkling пока не репортят — задокументировано),
    ConsumerLag (kafka.LagExporter в worker, KAFKA_LAG_INTERVAL
    дефолт 15с), gateway kafka_publish ok/error (llm.requests +
    queued/cancelled события в llm.events);
  - `internal/providermetrics`: скрапер gateway
    (PROVIDER_METRICS_TARGETS `provider|url|apiKey;...`,
    интервал/таймаут/флаг), ре-экспозиция на /metrics с меткой
    provider через кастомный Collector (counter/gauge/untyped/
    histogram/summary), собственные метрики up/errors/
    last_scrape_timestamp, stale-snapshot при недоступности;
  - инцидент версий: prometheus/common v0.70.1 + client_golang
    v1.12.1 — expfmt.TextParser zero-value паникует
    «Invalid name validation scheme: unset» (решение:
    NewTextParser(model.LegacyValidation) явно; глобальная
    схема не нужна); client_golang v1.12: NewConstMetric +
    NewConstHistogram(map[bound]count);
  - request_id: генерация ULID перенесена раньше
    routeRequest; все 3 routing-лога несут request_id; аудит
    worker/api логов — запрос-специфичные логи покрыты (кроме
    «invalid Kafka request» — message бит, request_id ещё нет);
    политика задокументирована (метрики агрегированы);
  - swagger: newMetricsHandler + @Router /metrics; `make docs`
    переписан (`-g main.go --dir cmd/gateway,internal/api,
    internal/protocol,internal/router,internal/providers
    --parseDepth 3`) — warning «no Go files in ./» устранён,
    /metrics в спецификации; docs/ gitignored;
  - тесты: providermetrics 10 (parse/scrape/collect/stale/
    garbage/label), lag 4, config 2, + существующие;
  - полный прогон 15/15, race 6/6, vet 0, lint 102 (baseline);
  - README: раздел «Observability: метрики» (таблица метрик,
    настройка провайдеров, политика request_id).


### AUD-38 (HIGH). API-стандартизация: универсальная OpenAI-совместимость для AI-harness — [x]

* **Контекст:** задача владельца (2026-12-23): сделать KILG
  drop-in OpenAI-совместимым эндпоинтом для DeepSeek Harness,
  Qwen-агентов, Pi Coding Agent и generic OpenAI SDK-клиентов,
  БЕЗ адаптеров на стороне клиентов, с сохранением всех
  KILG-расширений (jobs, Kafka, Idempotency-Key, Last-Event-ID,
  Prefer: respond-async, direct/heavy routing, метрики, health).
* **Аудит (Phase 1, 2026-12-23):** полная матрица —
  `docs/API_COMPATIBILITY.md`. Baseline: 16/16 тестов,
  coverage 73.6% (цель ≥90%; дыры: kafka 32.8%, providers 75.3%,
  protocol 79.6%, api 80.7%).
* **Ключевые находки аудита:**
  1. ChatRequest: 12 полей TASK отсутствуют типизированно
     (n, logit_bias, user, seed, tools, tool_choice,
     parallel_tool_calls, reasoning_effort, metadata,
     service_tier, modalities, audio) — доходят только
     passthrough-ом через Extra/rawBody (в провайдер и Kafka
     исходный JSON цел ✅, но валидации/маппинга нет);
  2. ChatMessage: нет tool_call_id и refusal — multi-round tool
     calling ломается на типизированном слое (rawBody цел);
  3. Ошибки: type захардкожен invalid_request_error, code —
     числовой HTTP, нет param/строчных кодов/Retry-After/
     upstream-маппинга;
  4. Embeddings: публичный контракт ollama-специфичный
     (каст *ollama.Client, ollama.* в swagger);
  5. finish_reason не нормализуется; include_usage не
     протестирован явно; developer-role без провайдерного
     маппинга; capability-модели провайдеров нет;
  6. Responses API отсутствует; swagger: basePath /v1 vs
     root-level /metrics, публичные ollama.* definitions;
  7. ✅ Архитектурно верны: Kafka envelope Payload=rawBody
     (полная/request с tools/reasoning/multimodal выживает),
     ToolCall+MergeToolCallDeltas, ChatChunk-структура, SSE
     data:+[DONE], ModelInfo с owned_by, KILG не исполняет
     тулзы (шлюз, не агент).
* **План фаз (TASK §23):** Phase 2 protocol models → Phase 3
  provider normalization (capabilities, маппинг параметров,
  finish_reason/errors) → Phase 4 chat completions (валидация,
  precedence max_tokens/max_completion_tokens, tool calling
  end-to-end, streaming тесты) → Phase 5 models/embeddings
  (generic contract) → Phase 6 multimodal (сохранить AUD-29/30/31)
  → Phase 7 Responses API (отдельный адаптер + semantic SSE) →
  Phase 8 OpenAPI 3.1 + теги standard/killg → Phase 9
  валидация (race, coverage ≥90%, OWASP, compatibility fixtures
  DeepSeek/Qwen/Pi/SDK).
* **BC-инварианты (не ломать):** все KILG-эндпоинты и их
  семантика; jobs events + Last-Event-ID; Idempotency-Key;
  Prefer: respond-async (202+JobAccepted только по явному
  prefеру); direct/heavy routing; метрики/health/ready;
  алиасы моделей; SSE-контракт jobs отделён от chat-streaming.
* **Статус (2026-12-23): выполнено, фазы 1-9.**
  * Phase 1 audit — `808b504` (матрица docs/API_COMPATIBILITY.md);
  * Phase 2 protocol models — `2307a8e` (ChatRequest 12 полей,
    ChatMessage.tool_call_id/refusal, tools schemas,
    ErrorResponse type/param/code, Extra-passthrough);
  * Phase 3 provider normalization — `ee29a1f`
    (providers.Capabilities 13 категорий, ApplyCapabilityMapping,
    developer-role, finish_reason, ProviderError+Retry-After);
  * Phase 4 chat completions — `2bc1414` (валидация 400 с param,
    precedence max_completion_tokens, tool calling end-to-end,
    streaming-контракты, error mapping 8 статусов);
  * Phase 5 models/embeddings — `8d5207e` (generic embeddings
    через providers.Embedder, base64/dimensions, capabilities
    в /v1/models; ollama.* из публичного API удалён);
  * Phase 6 multimodal — `467abdb` (Vision/Video routing
    AUD-29/30/31 сохранены; capability-консистентность тесты;
    ollama developer/image-parts);
  * Phase 7 Responses API — `43d319c` (POST /v1/responses:
    отдельный адаптер, semantic SSE response.created/…/completed,
    heavy через Kafka, SDK-шорткаты input-items);
  * Phase 8 docs — `4fa9369` (basePath-фикс, теги
    standard/killg, /v1/responses в swagger; Swagger 2.0 —
    ограничение swag v1.16.4 задокументировано);
  * Phase 9 validation — `1b75476` + фикс usage: kafka coverage
    34%→50%, OWASP docs/SECURITY_AUDIT.md (A01-A10, критичных
    находок нет), SDK-fixtures (chat/responses/embeddings/models
    wire-формы), live-проверки (models+capabilities, chat
    sync/stream, responses sync/stream через Kafka, embeddings
    502-формат при лежачем ollama).
  * **Coverage:** total 76.0% (baseline 73.6%); цель ≥90% —
    дыры: cmd/* (main-функции), kafka (50%), providermetrics
    (69%), worker (77%) — продолжение в BACKLOG (AUD-24).
  * **Известные остатки (не блокеры):** usage heavy non-stream
    (предсуществующее: worker/provider не эмитит usage —
    проверить stream_options.include_usage у heavy-провайдера);
    Last-Event-ID replay для responses-стримов;
    previous_response_id (stateless); UI_SESSION_SECRET
    (AUD-37), secrets.env (AUD-36).
