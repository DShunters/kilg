# ROADMAP.md

# LLM Gateway

> Актуализировано: **2026-10-27** (по результатам анализа — см. [docs/ANALYSIS.md](docs/ANALYSIS.md), [docs/PROJECT.md](docs/PROJECT.md)).
> Легенда: [x] сделано и работает • [~] сделано частично / с отклонениями • [ ] не сделано.

## Сделано

### Архитектура

* [x] Определена архитектура Go LLM Gateway.
* [x] Определено разделение Gateway / Kafka / Worker / LLM Provider.
* [x] Определено разделение HTTP lifecycle и LLM generation lifecycle.
* [x] Kafka определена как durable buffer и event log для heavy LLM.
* [x] Определена модель `request_id` для корреляции полного жизненного цикла запроса.
* [x] Определена модель `sequence` для сохранения порядка streaming events.
* [x] Определена стратегия `at-least-once delivery`.
* [x] Определено сохранение raw provider payload (на direct-пути — passthrough; на heavy-пути — **нет**, см. Критично-1).
* [x] Определено сохранение reasoning events без фильтрации (на heavy-пути **не выполняется**, см. Критично-1).
* [x] Определён механизм replay после отключения клиента.
* [x] Определён async API для запросов, превышающих HTTP timeout.
* [x] Определено разделение Fast Path (litellm/ollama) и Durable Path (Kafka + heavy).

### 1. Go Project Foundation

* [x] Создать Go module.
* [x] Создать `cmd/gateway`.
* [x] Создать `cmd/worker`.
* [x] Создать базовую структуру `internal/`.
* [x] Реализовать configuration layer.
* [x] Реализовать environment-based configuration.
* [x] Реализовать `log/slog`.
* [x] Реализовать graceful shutdown.
* [x] Реализовать `/health`.
* [x] Реализовать `/ready`.
* [x] Добавить `go test ./...`.
* [x] Добавить `go vet ./...`.

### 2. Domain Model

* [x] Реализовать `ChatRequest` / `ChatResponse` / `ChatChunk` (с сохранением неизвестных полей).
* [x] Реализовать `Job` (job state) и store.
* [x] Реализовать `Event` (envelope).
* [x] Реализовать `JobStatus`.
* [x] Реализовать provider abstraction (`providers.Provider`).
* [x] Реализовать `request_id` (монотонный ULID).
* [x] Реализовать `event_id`.
* [x] Реализовать `sequence`.
* [x] Реализовать `json.RawMessage` для provider payload.

### 3. Kafka

* [x] Реализовать Kafka producer (`acks=all`, idempotent, retry, подтверждение до ACK).
* [x] Реализовать Kafka consumer (consumer groups, session context, at-least-once, MarkMessage после обработки).
* [x] Создать Kafka topics (auto-create, 5 топиков).
* [x] Настроить producer `acks=all`.
* [x] Включить idempotent producer.
* [x] Реализовать retry (producer retry + worker job retry).
* [x] Реализовать consumer groups (`gateway`, `heavy-llm-worker`).
* [x] Реализовать graceful consumer shutdown.
* [x] Реализовать DLQ (poison messages + exhausted retries).
* [x] Проверить ordering по `request_id` (key = request_id).
* [x] Реализовать consumer offset management (auto-commit 1s, commit after processing).
* [ ] Реализовать обработку ошибки при недоступности Kafka на старте и запись понятной ошибки в лог gateway и worker.
* [ ] Покрыть пакет тестами.

### 4. Event Protocol

* [x] Реализовать `queued` / `started` / `completed` / `failed` / `cancelled` / `raw_sse` events.
* [ ] Реализовать `reasoning` / `content` / `tool_call` / `usage` / `heartbeat` **на heavy-пути** (типы объявлены, worker их не публикует — Критично-1).
* [x] Добавить schema tests (`internal/protocol`).
* [x] Проверить сохранение неизвестных provider fields (Custom Unmarshal/Marshal, `Extra`).

### 5. Heavy LLM Worker

* [x] Реализовать Heavy provider client (OpenAI-compatible, connect/header/idle/generation timeouts).
* [x] Подключить OpenAI-compatible `/v1/chat/completions`.
* [~] Реализовать streaming request — **на direct-пути (Gateway) да; в Worker нет (всегда `stream=false`) — Критично-1**.
* [~] Реализовать SSE parser — в `OpenAIClient` (direct-путь); Worker не использует.
* [x] Реализовать обработку долгого HTTP stream (context-based generation timeout, `http.Client.Timeout` не ставится).
* [x] Разделить connect timeout и generation timeout.
* [x] Реализовать configurable generation timeout.
* [x] Реализовать Worker Kafka consumer.
* [x] Реализовать Worker concurrency limit (семафор, `HEAVY_WORKERS`).
* [ ] Реализовать публикацию каждого upstream event в Kafka (сейчас — 3 события: queued/started/completed).
* [~] Реализовать `completed` после сохранения последнего chunk — верно для non-streaming; перепроверить при переходе на streaming.
* [x] Реализовать retry transient errors (4xx non-retryable, 5xx/timeout retryable, backoff).
* [x] Реализовать failed event (+ `llm.failed`, + DLQ).
* [ ] Реализовать heartbeat events (`HEAVY_HEARTBEAT` принимается, игнорируется).

### 6. Go API

* [x] Реализовать `POST /v1/chat/completions`.
* [x] Реализовать `GET /v1/models` (+ `/{id}`).
* [x] Реализовать OpenAI-compatible request parsing.
* [x] Реализовать OpenAI-compatible response — `stream:false` → один JSON `chat.completion` (Критично-2 исправлено, 2026-10-27); `stream:true` → SSE. Остаток (M1): в synth-чанках SSE нет `created`/`model`.
* [~] Реализовать Bearer authentication — работает при заданных `API_KEYS`; **по умолчанию отключена**.
* [x] Реализовать request validation.
* [x] Реализовать provider routing (deterministic по `model`, включая `DEFAULT_MODEL`).
* [x] Реализовать request creation (ULID).
* [x] Реализовать публикацию heavy jobs в Kafka.

### 7. Live Streaming

* [x] Реализовать SSE dispatcher.
* [x] Реализовать mapping `request_id -> active stream`.
* [x] Реализовать Kafka event → SSE.
* [x] Сохранять порядок events.
* [x] Не блокировать Worker на медленном клиенте (bounded buffer + Kafka + replay).
* [x] Обрабатывать client disconnect.
* [x] Не отменять Heavy job при HTTP disconnect.

### 8. Replay

* [x] Реализовать `Last-Event-ID`.
* [x] Реализовать sequence cursor.
* [x] Реализовать replay из Kafka (full-scan reader — см. Высоко-1).
* [x] Реализовать повторное подключение клиента (POST-путь: replay → live).
* [~] Реализовать обнаружение пропущенных sequence (live-поток дедуплицирует `sequence <= lastSent`; **replay-путь дубли не устраняет — Высоко-2**).
* [~] Реализовать deduplication events (partial, см. выше).
* [ ] `GET /v1/jobs/{id}/events` — живой tail: сейчас разовый replay с `[DONE]` даже для running-jobs (Высоко-4).

### 9. Async Jobs

* [~] Реализовать `POST /v1/jobs` — **отсутствует как отдельный эндпоинт** (async доступен только через `Prefer: respond-async`).
* [x] Реализовать `GET /v1/jobs/{id}` (+ восстановление из Kafka при отсутствии).
* [~] Реализовать `GET /v1/jobs/{id}/events` (replay есть, live tail нет).
* [ ] Реализовать `POST /v1/jobs/{id}/cancel` / working cancel — `DELETE` меняет локальный статус и публикует `cancelled`, но **Worker не потребляет `llm.events`, отмена не доходит до LLM; terminal-статусы не защищают от «отмотки» — Критично-4**.
* [x] Поддержать `Prefer: respond-async`.
* [x] Вернуть `202 Accepted` для async jobs.
* [~] Сохранять состояние job независимо от HTTP connection (in-memory; после рестарта список пуст, восстановление — on-demand).

### 10. LiteLLM

* [x] Реализовать LiteLLM provider.
* [x] Реализовать streaming (raw SSE passthrough).
* [x] Реализовать non-streaming requests (JSON → SSE-чанки; JSON-ответ клиенту — нет, Критично-2).
* [x] Подключить `LITELLM_URL` / `LITELLM_API_KEY` / `LITELLM_MODEL`.
* [x] Проверить OpenAI compatibility (на уровне запроса/ответа — см. Критично-2).

### 11. Ollama

* [x] Реализовать Ollama chat provider (нативный `/api/generate`).
* [x] Реализовать Ollama streaming (NDJSON → OpenAI chunks).
* [x] Реализовать embeddings provider (`/api/embed`, `POST /v1/embeddings`).
* [x] Подключить `OLLAMA_URL` / `OLLAMA_MODEL` / `OLLAMA_EMBED_MODEL`.
* [ ] Поддержать `CONTEXT_WINDOW` (переменная читается, **не используется** — закладка под auto-async по PLAN/BACKLOG №14).

### 12. Router

* [x] Реализовать routing по `model`.
* [x] Heavy model → Kafka.
* [x] Gemma → LiteLLM.
* [x] Llama → Ollama.
* [ ] Вернуть ошибку для неизвестной модели (сейчас unknown → heavy с моделью из запроса).
* [ ] Добавить конфигурацию routing rules (сейчас хардкод по алиасам/физическим именам).

### 13. Reliability

* [~] Реализовать `Idempotency-Key` (in-memory, без TTL — неограниченный рост; lost on restart — заявить).
* [ ] Защитить от повторного запуска одного job (в пределах процесса — да; дедупликация worker-повторов при redelivery — нет, Высоко-2).
* [x] Реализовать retry policy (worker).
* [x] Реализовать DLQ.
* [~] Реализовать Worker crash recovery (at-least-once redelivery; дубли событий в event log не устранены).
* [~] Реализовать Gateway restart recovery (per-job `recoverJob`; job-list после restart пуст).
* [x] Реализовать graceful shutdown.
* [~] Проверить duplicate events (live — да; replay — нет).
* [ ] Проверить incomplete generation (нет сценария «генерация не завершена, что делаем с job»).

### 14. Observability

* [x] Добавить Prometheus metrics (`/metrics` в gateway и worker).
* [x] Добавить `llm_requests_total` / `llm_requests_active` / `llm_requests_failed_total`.
* [x] Добавить `llm_generation_duration_seconds`.
* [ ] Добавить `llm_queue_duration_seconds` (зарегистрирована, не заполняется).
* [ ] Добавить `llm_reasoning_tokens_total` (зарегистрирована, не заполняется; нет данных — heavy-путь non-streaming).
* [ ] Добавить `llm_output_tokens_total` (зарегистрирована, не заполняется).
* [ ] Добавить `kafka_consumer_lag` (зарегистрирована, не заполняется — «особо важная» по PLAN §42).
* [x] Добавить `kafka_publish_errors_total` / `kafka_publish_total`.
* [x] Добавить `llm_client_disconnects_total` / `llm_reconnects_total` / `llm_replayed_events_total`.
* [x] Добавить correlation logging по `request_id`.

### 15. Security

* [~] Реализовать API authentication (работает при заданных `API_KEYS`; **по умолчанию отключена** — production-риск).
* [x] Исключить provider API keys из Kafka payload.
* [x] Исключить API keys from logs.
* [x] Исключить API keys from metrics.
* [ ] Добавить ограничения размера запросов (нет `MaxBytesReader` на POST-эндпоинтах).
* [ ] Добавить rate limiting.
* [~] Поддержать секреты через environment (есть; **дефолтный API-ключ зашит в `config.go`** — вынести).
* [x] Проверить TLS для внешних провайдерских эндпоинтов (TLS ≥1.2, настраиваемые URL).
* [ ] Проверить аутентификацию/TLS Kafka (не реализовано).

### 16. Integration Tests

* [ ] Kafka request → Worker → LLM lifecycle (e2e).
* [ ] Gateway → Kafka → Worker lifecycle (e2e).
* [ ] Streaming response lifecycle (e2e; на heavy-пути streaming отсутствует).
* [ ] Client disconnect during generation.
* [ ] Gateway restart during generation.
* [ ] Worker restart during generation.
* [ ] Replay after reconnect.
* [ ] Duplicate event handling.
* [ ] Idempotency-Key handling.
* [ ] Failed job lifecycle.
* [ ] DLQ lifecycle.
* [ ] Slow client handling.
* [ ] 30+ minute generation simulation.
* [ ] Preservation of reasoning events (**не может пройти — Критично-1**).
* [ ] Preservation of full response.

---

## 🔴 Критично (по анализу от 2026-10-27 — детали в docs/ANALYSIS.md)

1. **Критично-1 (C1): heavy-путь non-streaming — ключевая цель. → ✅ Реализовано (2026-10-27).**
   Worker теперь в streaming-режиме: raw SSE-чанки provider'а публикуются в
   `llm.events` verbatim (`raw_sse`) с монотонным sequence (в т.ч. между
   retries), `reasoning_content` агрегируется и сохраняется, heartbeat по
   `HEAVY_HEARTBEAT` (дефолт 30с), `completed` — после сохранённого
   последнего чанка (INV-004), агрегат — в `llm.completed`. Gateway не
   дублирует content для streamed completions; `GET /v1/jobs/{id}` отдаёт
   итоговый content/reasoning/usage (async mode). PLAN §8/§9/§14/§21/§55,
   INV-004/005, acceptance Tests 1–2/5/7/8 — выполнены. Остаток: live tail
   у jobs-events (H4).
2. **Критично-2 (C2): `stream:false` отвечает SSE, а не JSON. → ✅ Исправлено (2026-10-27).**
   Теперь `stream:false` (и отсутствие поля — дефолт по спеке) возвращает
   один JSON-объект `chat.completion` (`application/json`) с полями по
   OpenAI-спеке: `id`, `object`, `created`, `model`,
   `choices[0].message{role,content}`, `finish_reason`, `usage`.
   Kafka-путь: Gateway дожидается terminal-события и собирает ответ из
   `CompletedPayload` (агрегированные content/reasoning/usage от
   streaming-Worker). Direct-путь: Gateway запускает provider напрямую
   и агрегирует ответ (объект `chat.completion` или серию чанков).
   Ошибки provider → 502 + JSON Error-схемы. Поведение `stream:true`
   (SSE) не изменено.
3. **Критично-3 (C3): тестовый конвейер сломан. → ✅ Исправлено (2026-10-27).**
   Было: `internal/worker` и `internal/providers` test-бинари не
   компилировались (устаревшие тесты: `fakeProvider` без `CompleteSync`;
   `ParseChunk` не существует), `internal/config` `TestDefault` падает
   (ожидает `:8080`, дефолт `:18080`). Теперь: тесты переписаны под
   `SyncProvider`-worker и актуальный API `OpenAIClient`, добавлены недостающие
   пакеты (ollama, heavy, litellm, kafka-dialer, jobs, streaming, protocol,
   api-embeddings/direct-route); `go test ./...`, `go test -race ./...`,
   `go vet ./...` — зелёные. Остаток: `golangci-lint` не зелёный из-за
   **предсуществующего** долга в неизменённых файлах (wsl_v5/goconst/gocritic —
   ~120 находок), а не из-за тестов; см. docs/ANALYSIS.md §C3.
4. **Критично-4 (C4): отмена фиктивная + терминальные статусы не защищены.**
   Worker не потребляет `llm.events` → LLM не останавливается; `cancelled`
   может столкнуться по sequence с `completed`; `jobs.Apply` переводит
   `cancelled` → `completed`. → Реальный cancel-механизм + state machine.
5. **Критично-5 (C5): `docs/` в .gitignore — документация не под версионированием.**
   Свежий клон теряет BACKLOG.md, swagger-спеку и всю документацию;
   `bin/moq` (8.6 МБ) хранится в git. → Исправить .gitignore (игнорировать только
   сгенерированный swagger), вынести бинарники из git.

## 🟠 Высокий приоритет (по анализу)

* **H1:** Replay/`recoverJob` — полный скан `llm.events` от начала топика на каждый вызов
  (O(размер лога)). → Per-request cursor/offset или служебный compacted-топик состояния.
* **H2:** Дубли событий при redelivery не устраняются в replay → двойной content у клиента.
* **H3:** Безопасность по умолчанию open: нет auth (по умолчанию), нет rate limit,
  нет лимита размера тела. → `MaxBytesReader`, rate limit, обязательный auth в production.
* **H4:** `GET /v1/jobs/{id}/events` — разовый replay с `[DONE]`, нет живого tail.
* **H5:** Sarama (IBM) — библиотека в maintenance mode; API зафиксирован V2_4_0_0.
* **H6:** Метрики `kafka_consumer_lag`, `llm_queue_duration_seconds`, `llm_tokens_total`,
  `llm_reasoning/output_tokens_total` зарегистрированы, но не заполняются.
* **H7:** Single-broker Kafka, RF=1, retention не управляется → при потере брокера
  теряются все события (PLAN §13 «critical infrastructure limitation»).

## Идеи на будущее

### Intelligent Routing

* [ ] Complexity classifier.
* [ ] Автоматический выбор Heavy / LiteLLM / Ollama (BACKLOG №14: auto-async при «тяжёлом» запросе по `CONTEXT_WINDOW`).
* [ ] Routing по стоимости.
* [ ] Routing by latency.
* [ ] Routing by current Worker load.
* [ ] Routing by context size.

### Heavy LLM Scheduling

* [ ] Priority queues.
* [ ] Fair scheduling.
* [ ] Per-user quotas.
* [ ] Dynamic Worker concurrency.
* [ ] GPU-aware scheduling.
* [ ] Queue ETA.

### Storage

* [ ] Отдельное persistent storage для job metadata (сейчас in-memory).
* [ ] PostgreSQL for job state.
* [ ] Object storage for long-term generation events.
* [ ] Kafka event archiving.
* [ ] TTL for completed jobs.

### Kafka

* [ ] Multi-broker Kafka cluster (≥3).
* [ ] Replication factor >= 3.
* [ ] `min.insync.replicas >= 2`.
* [ ] TLS/SASL, Kafka ACL.
* [ ] Dedicated production Kafka cluster.
* [ ] Schema Registry if needed.
* [ ] Evaluate migration from IBM/sarama (maintenance mode) to modern client (franz-go).

### API

* [~] Full OpenAI API compatibility — `stream:false` JSON done (C2); remaining: `usage`/`created`/`model` in the SSE synthesized chunks (M1).
* [ ] `/v1/embeddings` для других провайдеров (сейчас Ollama-only).
* [ ] `/v1/responses`.
* [ ] Tool calling.
* [ ] Structured output.
* [ ] Batch API.
* [ ] Job cancellation (working — Критично-4).
* [ ] Job priority API.
* [ ] JWT-токены / временные токены (BACKLOG №5).

### Observability

* [ ] OpenTelemetry (BACKLOG №18, вместе с Jaeger-визуализацией).
* [ ] Distributed tracing.
* [ ] Grafana dashboards.
* [ ] Alertmanager alerts.
* [ ] Per-provider SLO.
* [ ] Per-model latency stats.
* [ ] Token accounting (fill metrics H6).

### High Availability

* [ ] Multiple Gateway instances (job-list recovery — M2).
* [ ] Multiple Heavy Workers (duplicated processes, BACKLOG №16).
* [ ] Multi-broker Kafka.
* [ ] Kubernetes deployment.
* [ ] Horizontal Pod Autoscaler.
* [ ] Automatic Worker scaling.
* [ ] Multi-zone deployment.

### Advanced Features

* [ ] Request batching.
* [ ] Prompt caching.
* [ ] KV-cache aware scheduling.
* [ ] Speculative decoding.
* [ ] Model fallback.
* [ ] Автоматический retry на альтернативном провайдере.
* [ ] Multi-model ensemble.
* [ ] Semantic cache.
* [ ] RAG integration.

---

## Операционная заметка: устаревшие клоны и затенение портов (2026-12-20)

На машине обнаружены два клона репозитория:

- `/Users/support/go/kilg` — актуальный (HEAD 58831a5 + работы аудита/vision/TLS,
  не внесённые в git);
- `/Users/support/go/go-kilg` — устаревший клон (HEAD 402054e —
  ancestor 58831a5, отстал минимум на 3 коммита: C1 b9c08ab, C2 3e9e6fe,
  58831a5), remote тот же (github.com/bazarassa/kilg).

Инцидент: `go-kilg` собрал binaries в 20:40 и занял порты 18080/18081;
gateway из `kilg` не смог занять порт, запросы к :18080 обрабатывал
старый бинарник без C2 — `"stream": false` для heavy игнорировался
(SSE вместо JSON). После остановки устаревших процессов и `make start` из
`kilg` запрос владельца отрабатывает корректно (один
`chat.completion`, application/json).

Правила:

1. Держать активным один клон; перед `make start` проверять
   `lsof -nP -iTCP:18080 -sTCP:LISTEN` — процесс может принадлежать
   другому каталогу.
2. `make stop` из любого каталога убивает оба (pgrep по имени
   binary), но `make start` из старого каталога снова их затеняет.
3. Для обновления `go-kilg`: `git pull` (fast-forward до 58831a5),
   но работы `kilg` (аудит, vision, TLS), не внесённые в git, в pull не
   попадут, пока не внесены в git и не отправлены.
4. Регресс-тест формы payload владельца добавлен:
   `TestChatJSONNonStreamingMultimodalHeavy` (internal/api).
5. **Синхронизация клонов (2026-12-20, третий инцидент того же
   класса):** работы сессии внесены в git в `kilg` (2dad590 код,
   bbe35e1 Makefile, 0dacbc4 docs — плюс ранний 58831a5; все
   четыре ждут `git push origin master` — из sandbox SSH-ключ
   недоступен). `go-kilg` обновлён до 0dacbc4 через
   `stash → pull <local-path> → pop`; конфликты (9 файлов)
   разрешены в пользу `kilg` — его дерево оказалось надмножеством
   stash (Stream-флаг CompletedPayload, JobInfo-результаты,
   worker-модель §8/§9/§14/§21/§55 уже были в kilg). Хвосты
   сохранены в go-kilg как не внесённые в git: ARCHITECTURE.md
   (восстановлен; kilg удалил его в 3e9e6fe) и переименование
   `test-coverage`→`test-cover` в Makefile. `.env` go-kilg
   смёржен: Kafka TLS из kilg + litellm Inkling fast.llm.net:3090
   владельца (сейчас недоступен; альтернатива ollama.llm.net:8081
   закомментирована в том же файле). Проверено: go-kilg build +
   13/13 тестов; `make start` из go-kilg; запрос владельца
   (без model, картинка, max_tokens 8000, stream:false) → один
   JSON `chat.completion` за 50с.
6. **Исправлен Makefile (2026-12-20, второй инцидент того же
   класса):** `start` сам останавливает прежние процессы gateway/
   worker (pgrep по имени бинарника — убивает и чужие клоны),
   ждёт их освобождения, пересобирает `build-mac`, запускает с
   окружением только из `.env` и проверяет готовность через
   health-check с внятной ошибкой + хвостом лога вместо тихого
   затенения. Повторное воспроизведение владельца (запрос без
   `model`, картинка, `max_tokens:8000`, `stream:false`) даёт один
   JSON `chat.completion` (HTTP 200, application/json). Путь
   ошибки проверен: занятый порт → `ERROR: gateway not ready` +
   exit 1. Мёртвый `export`-блок и дубль `OPENAI_MODEL` удалены,
   `clean` исправлен (см. Repo/Docs hygiene).

## Repo/Docs hygiene (новый раздел, 2026-10-27)

* [ ] Убрать `docs` из .gitignore (игнорировать только `docs/docs.go`, `docs/swagger.json`, `docs/swagger.yaml`).
* [ ] Убрать `bin/moq` из git (бинарник ставится через `make .install-moq`).
* [ ] Убрать/документировать `Makefile_bk`, `goprint.sh`, `coverage.out` (stale).
* [~] Поправить `Makefile`: ✅ 2026-12-20 — мёртвый `export`-блок в `start` удалён (окружение берётся только из `.env`), дублирующийся `OPENAI_MODEL` убран вместе с ним, `clean` чинит `$(PROJECT_BIN_GATEWAY)` → `$(BINARY_PATH_GATEWAY)`, `start` теперь: stop старых процессов (в т.ч. из других клонов) → пересборка `build-mac` → запуск → health-check gateway `/ready` и worker `/health` (порты из `.env`, до 30с, при неуспехе — хвост лога и exit 1). Осталось: расхождение `run`/AGENTS.md (mock vs реальная модель).
* [ ] Убрать дефолтный API-ключ-заглушку из `config.go` (`OPENAI_KEY` дефолт «REDACTED» → пустой).
* [ ] Убрать мёртвый код `terminalChunk` из `chat.go`.
* [ ] Опечатки/шум в AGENTS.md, PLAN.md, README.md (L4/L8 в ANALYSIS.md).

---

# План выполнения (аудит 2026-12-14)

> Синхронизировано с [PLAN.md](PLAN.md) §79 (реестр AUD-*).
> Прогресс аудита: 2026-12-14 — выполнены AUD-01/05/06/07/09/15/16/17/18/27.
> Статусы: `[ ]` не начато • `[~]` частично • `[x]` выполнено
> (выполнено = код + тесты + проверка совместимости/безопасности).
> Порядок внутри этапа — по зависимостям и цене/эффекту.

## Этап 0 — базовая диагностика и тестовая защита

| ID | Приоритет | Статус | Задача | Критерии завершения |
|----|-----------|--------|--------|---------------------|
| AUD-00 | — | [x] | Базовый прогон: build/test/vet/lint/govulncheck/покрытие (PLAN §79.1) | Результаты зафиксированы |
| AUD-07 | CRITICAL | [x] | govulncheck: klauspost/compress → v1.20.2 (GO-2026-6865) | `go test ./...` зелёные, govulncheck без affected |
| AUD-24 | MEDIUM | [ ] | Покрытие ≥90%: kafka(19.0), providers(75.3), ollama(76.7), api(78.0), worker(82.3), protocol(86.7), router(84.6) | Все пакеты ≥90%; покрытие не падает |
| AUD-23 | MEDIUM | [ ] | Lint-долг 104 находки (или baseline с обоснованием) | `golangci-lint` 0 или документированный baseline |

## Этап 1 — критические баги и нарушения корректности

| ID | Приоритет | Статус | Зависимости | Задача | Критерии завершения |
|----|-----------|--------|-------------|--------|---------------------|
| AUD-01 | CRITICAL | [x] | — | State machine терминальных статусов в `jobs.Apply` (C4) | Regression-тесты manager; статусы монотонны |
| AUD-05 | CRITICAL | [x] | — | `tool_calls` в non-streaming JSON (R4) | Тесты агрегации; SSE-путь не тронут |
| AUD-06 | CRITICAL | [x] | — | `MaxBytesReader` + `MAX_REQUEST_BYTES` (H3) | 413-тест; все POST-эндпоинты |
| AUD-03 | CRITICAL | [ ] | AUD-01 | attempt/run_id в событиях; дедуп replay (R2) | Тест «rebalance посреди генерации» |
| AUD-02 | CRITICAL | [ ] | — | Уникальные group id gateway-реплик (R1) | Тест 2 реплик |
| AUD-04 | CRITICAL | [ ] | AUD-09 | X-Request-ID/Location + `ASYNC_AFTER` (R3) | Тест 202-пути и заголовков |
| AUD-28 | HIGH | [x] | — | Маршрутизация с учётом `max_tokens`-ёмкости (ollama 2000 / litellm 20000 / heavy 32000) — ✅ 2026-12-14: RouteWithCapacity+env, живая проверка: ollama@32000→heavy | Тесты router/api/config зелёные; lint 102 |
| AUD-29 | HIGH | [x] | AUD-28 | Vision: ✅ 2026-12-20 — EstimateVisionBytes+RouteWithVision+KAFKA_MAX_MESSAGE_BYTES+EnsureTopicMaxBytes; live: small→litellm "Red", big 1.9MiB→heavy "Noise" 30с, BC text-only OK | Тесты protocol/router/api/config/kafka/worker; lint 102 |
| AUD-30 | MEDIUM | [ ] | AUD-29 | Ollama: извлечение `data:`-картинок в нативное поле `images` (сейчас multimodal-контент сериализуется в строку prompt) | Unit-тесты + живой запрос с картинкой |
| AUD-34 | HIGH | [x] | AUD-31..33 | Observability-метрики: дыры (QueueDur/ReasoningTokens/ConsumerLag/gateway publish) + `internal/providermetrics` (скрапер heavy/litellm с меткой provider) + request_id в логах + swagger /metrics | ✅ 2026-12-21: дыры закрыты, providermetrics-скрапер, request_id в routing-логах, make docs без warning |
| AUD-35 | HIGH | [x] | AUD-34 | Авторизация /metrics (API_KEYS) + targets llama.cpp litellm + маскирование ключей в warnings | ✅ 2026-12-21: /metrics под токеном, health/ready открыты, llamacpp:*{provider="litellm"} |
| AUD-36 | MEDIUM | [ ] | AUD-35 | Провайдерские секреты вне env/.env (secrets.env + SECRETS_FILE) | перспектива владельца |
| AUD-37 | HIGH | [ ] | AUD-35 | Frontend UI KILG (River Vision): vanilla-TS SPA, go:embed в gateway, сессии admin:admin, 8 разделов | фазы 1-7; capability matrix в PLAN |
| AUD-38 | HIGH | [x] | AUD-37 | API-стандартизация OpenAI: chat completions (tools/streaming/reasoning), generic embeddings, errors, Responses API, OpenAPI 3.1, coverage ≥90% | матрица в docs/API_COMPATIBILITY.md; фазы 2-9 в PLAN §79.6 AUD-38 |
| AUD-32 | HIGH | [x] | AUD-31 | Таймауты Kafka-запросов: `KAFKA_REQUEST_TIMEOUT` (дефолт 30с) → Producer.Timeout + Net.Read/WriteTimeout + consumer/replay; 45 МБ при 30с × 10 ретаев = i/o timeout | Тесты config/kafka; live 45 МБ heavy за 3м37с |
| AUD-33 | MEDIUM | [x] | AUD-31 | Go-клиент `internal/videoask` + `cmd/videoask` (стриминг SSE, context) вместо bash-скрипта (LEGACY); `LITELLM_TIMEOUT=10m` | 9 тестов; live non-stream/stream через gateway |
| AUD-31 | HIGH | [x] | AUD-29 | Видео: ✅ 2026-12-20 — ScanVideo (MP4 mvhd v0/v1 + WebM EBML/TimecodeScale) + VIDEO_DIRECT_MAX_SECONDS(30) + RouteWithVideo; live: 45с→heavy "counter 8 to 44", 10с→Inkling direct "радужная полоса", webm OK | Тесты protocol(9)/config(3)/router(3)/api(4); lint 102; README-примеры |
| AUD-25 | MEDIUM | [~] | — | Kafka TLS/SASL: ✅ TLS реализован 2026-12-20 (KAFKA_TLS/INSECURE/CA_FILE/SERVER_NAME, все клиенты + топик-лимиты); SASL — остаётся | Тесты kafka (9); live: gateway/worker по TLS к kafka.llm.net:9093 |

## Этап 2 — безопасность и стабильность

| ID | Приоритет | Статус | Зависимости | Задача | Критерии завершения |
|----|-----------|--------|-------------|--------|---------------------|
| AUD-16 | HIGH | [x] | — | Case-insensitive Bearer-схема | Тест `bearer x` |
| AUD-17 | HIGH | [x] | — | Дефолт `OPENAI_KEY` = "" | Тесты клиентов при пустом ключе |
| AUD-09 | HIGH | [x] | — | TTL/eviction idem-карты | TTL-тест |
| AUD-10 | HIGH | [ ] | AUD-09 | TTL заданий в MemoryStore | Тест eviction |
| AUD-18 | MEDIUM | [x] | — | Warning-лог при некорректных env | Тест config |
| AUD-25 | MEDIUM | [~] | — | Kafka TLS/SASL конфиг: TLS ✅ 2026-12-20 (все клиенты + EnsureTopicMaxBytes); SASL — TODO | Тесты kafka (9); live TLS к kafka.llm.net:9093 |
| AUD-26 | MEDIUM | [ ] | — | CORS-конфиг + rate limit | Тесты |

## Этап 3 — обратная совместимость и интеграционные тесты

| ID | Приоритет | Статус | Зависимости | Задача | Критерии завершения |
|----|-----------|--------|-------------|--------|---------------------|
| AUD-15 | HIGH | [x] | — | `reasoning_content` в non-streaming JSON (R9) | Тесты chat_json |
| AUD-12 | HIGH | [ ] | AUD-03 | Дедуп redelivery в replay (H2) | Тест дублей |
| AUD-13 | HIGH | [ ] | AUD-02 | Live tail jobs-events (H4) | Тест tail |
| HYP-1 | MEDIUM | [ ] | — | Проверка auto-commit vs MarkMessage в sarama | Вывод в PLAN §79.5 |
| AUD-27 | MEDIUM | [x] | — | README: добавить /v1/embeddings | README актуален |
| AUD-20 | MEDIUM | [ ] | — | Проверка heartbeat-чанков на pi/DSH | Вывод в PLAN §79.4 |

## Этап 4 — производительность и масштабирование

| ID | Приоритет | Статус | Зависимости | Задача | Критерии завершения |
|----|-----------|--------|-------------|--------|---------------------|
| AUD-08 | HIGH | [ ] | AUD-03 | Конкурентность worker vs partitions (R6) | Документ/пул горутин |
| AUD-11 | HIGH | [ ] | — | Курсор/offset вместо full-scan replay (H1) | Бенч/тест |
| AUD-14 | HIGH | [ ] | — | Заполнить незаполненные метрики (H6) | Метрики > 0 в тестах |
| AUD-19 | MEDIUM | [ ] | — | `/v1/responses` адаптер (R8) | Тесты после проверки харнесов |

## Этап 5 — архитектурный рефакторинг

| ID | Приоритет | Статус | Зависимости | Задача | Критерии завершения |
|----|-----------|--------|-------------|--------|---------------------|
| AUD-21 | MEDIUM | [ ] | AUD-24 | Разбиение chat.go (1189) и worker.go (1175) | Файлы < 600 строк, cyclop ≤ 10 |
| AUD-22 | MEDIUM | [ ] | AUD-24 | Unify buildBody/buildNonStreamingBody; хелпер MessageContent | Дубли устранены |
| AUD-28 | MEDIUM | [ ] | AUD-02/03 | Внешний store jobs/idem (Redis/Postgres) | Интерфейс не меняется |

## Этап 6 — технический долг и сопровождаемость

| ID | Приоритет | Статус | Задача | Критерии завершения |
|----|-----------|--------|--------|---------------------|
| HYP-2 | LOW | [ ] | NewULID: паника → 500 (решение) | Тест |
| HYP-3 | LOW | [ ] | UX пустого списка заданий после рестарта | Документ/фикс |
| — | LOW | [ ] | Repo-hygiene раздел ROADMAP выше (gitignore, Makefile, мёртвый код) | Пункты закрыты |

## Правила ведения

1. Задача считается выполненной только после: кода + regression-тестов
   + зелёного `go test ./...` и `go test -race ./...` + проверки
   lint/покрытия затронутых пакетов + проверки BC-инвариантов (PLAN §79.6).
2. При обнаружении новой проблемы — новая запись AUD-* в PLAN.md §79
   и строка в соответствующем этапе здесь.
3. Статусы меняются синхронно в обоих документах.
