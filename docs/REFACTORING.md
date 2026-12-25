# План рефакторинга KILG

Дата: 2026-12-14. Основан на фактическом чтении кода (состояние после
реализации C1/C2/C3). Все утверждения подкреплены ссылками на файл:строку.

Обозначения: 🔴 критично (ломает заявленные инварианты/продакшн),
🟠 высоко (ломается при масштабировании или у конкретных клиентов),
🟡 средне (качество/долг), 🟢 низко (гигиена).

---

## 1. Сводка текущей архитектуры (для контекста плана)

```
Harness (pi / DSH / curl / SDK)
   │  HTTP: /v1/chat/completions (SSE или JSON), /v1/jobs, /v1/models
   ▼
Gateway (N реплик) ──► llm.requests ──► Kafka (3 partitions по умолчанию)
   │                                        │
   │◄── llm.events ◄──────────────────── Worker (M реплик, group
   │    (consumer group                    "heavy-llm-worker",
   │     "gateway")                        stream:true, raw-чанки,
   ▼                                       heartbeat, retry, DLQ)
SSE-клиент / JSON-ответ
```

Сильные стороны (не трогать):
- Passthrough «оригинального тела» запроса (`buildBody`,
  internal/providers/openai_client.go:157-190): `tools`, `tool_choice`,
  `response_format`, `stop`, `top_p`, `temperature`, `stream_options`
  доходят до provider'а нетронутыми.
- Raw SSE passthrough (PLAN §55): чанки provider'а не реконструируются.
- Отдельные потоки `llm.events` (транскрипт), `llm.completed` (агрегат),
  `llm.failed`, `llm.dlq` — разделены правильно.
- Worker: at-least-once (MarkMessage только после terminal-события),
  retry с backoff, non-retryable sentinel, DLQ, heartbeat, sequence
  монотонен внутри попытки.
- Graceful shutdown: session context → отмена генерации без потери offset'а.

---

## 2. Критичные проблемы (🔴)

### R1. 🔴 Gateway consumer group на `llm.events` ломает live-стриминг при N репликах

**Факт:** gateway использует consumer group для чтения `llm.events`
(cmd/gateway/main.go:100, `cfg.KafkaConsumerGroup` = `"gateway"`,
internal/config/config.go:76). В группе Kafka доставляет каждую запись
**только одному** потребителю. SSE-стримы зарегистрированы в
in-memory `Dispatcher` конкретной реплики (internal/streaming/dispatcher.go).

**Последствие:** при 2+ репликах gateway событие с `request_id`, чей SSE
открыт на реплике B, может быть consumed репликой A → dispatch промахивается
(`Dispatcher.Dispatch` возвращает false, событие «теряется» для live-клиента,
хранимая в Kafka копия остаётся). Клиент видит «started → тишина → [DONE]
только после poll/replay». Это ровно та же болячка, что C1 лечила для
worker'а, но на стороне gateway.

**Решение (выбрать одно):**
- (a) Gateway-реплики используют **уникальные group id** (например,
  `gateway-<hostname/pod-name>`) — каждая реплика читает весь топик сама;
  дубликаты событий отсекает `jobs.Apply` (идемпотентен по(sequence) и
  dispatcher-роутинг по request_id. Дёшево,correct при малом N.
- (b) Отдельный «event router»: одна-единственная consumption-топология
  (один инстанс или leader-election) + Internal broadcast (NATS/redis/pubsub
  или Kafka-топик на реплику). Дороже, масштабируемее.
- Минимум для v1: вариант (a) + предупреждение в конфиге/логах при
  обнаружении нескольких gateway с одинаковым group id.

### R2. 🔴 Ребаланс worker'а: повтор генерации «с нуля» + дубли sequence в транскрипте

**Факт:** обработка сообщения синхронна в `ConsumeClaim`
(internal/kafka/producer.go:470-497): 30-минутная генерация держит partition.
При rebalance (scale-down, рестарт, session timeout) `session.Context()`
отменяется (producer.go:404-411), worker не делает `MarkMessage`
(worker.go, `process` → `sessionCtx.Err() != nil`), и **другой worker
обрабатывает сообщение заново с нуля**.

Проблемы:
1. `seqCounter` создаётся заново на каждый `process` (worker.go:269-288) →
   новый владелец начинает sequence с 1. В `llm.events` остаются **два
   набора событий с одинаковыми sequence и разным содержимым**
   (генерация недетерминирована). Replay `Last-Event-ID`
   (internal/api/replay.go:17-40, фильтрация по `ev.Sequence <= after`)
   склеивает транскрипт произвольно: клиент увидит хвост первой попытки +
   начало второй (или наоборот) без единой ошибки.
2. Старт `started`-события публикуется дважды; `completed` — тоже.
3. Простой provider-ресурсов: первая генерация уже сожгла токены.

**Решение (минимальное, в рамках текущей архитектуры):**
- Ввести «попытку» в event-модели: поле `attempt` (или `run_id`) в
  `protocol.Event`/payload'ах; replay и gateway-дедупликация фильтруют по
  `(request_id, attempt)` и используют **последнюю** attempt как актуальную.
- `seqCounter` инициализировать не с 0, а с `max(seq в llm.events для этого
  request_id, прочитанного при claim'е)` — либо честно начинать с 1 в
  новой attempt и выше делать `attempt`-фильтрацию (предпочтительно,
  проще рассуждать).
- `GET /v1/jobs/{id}` и replay возвращают события только последней attempt;
  `llm.events` остаётся append-only (PLAN §9 не нарушается — старые
  попытки это тоже «сырые события»).

### R3. 🔴 `stream:false` на heavy-пути: harness получает ответ только по завершении генерации, а его HTTP-таймаут рвёт соединение

**Факт:** `completeJobJSON` (internal/api/chat_json.go) дожидается
terminal-события в том же HTTP-запросе. Генерация может идти 30+ минут.
Харнесы (pi, DSH, SDK) обычно ставят собственный timeout запроса
(60-300 с). При таймауте:
- клиент получает ошибку и **повторяет запрос** (новый `request_id`,
  нет `Idempotency-Key` у большинства харнесов по умолчанию) → вторая
  параллельная генерация той же задачи → удвоение стоимости и токенов;
- первая генерация не отменяется: `r.Context()` отменяется, но job уже в
  Kafka и worker продолжит (это by design, PLAN §21), просто результат
  никому не нужен, кроме как в durable-логах.

**Решение:**
1. Возвращать заголовки `X-Request-ID` / `Location: /v1/jobs/{id}` **до**
   блокировки на terminal-событии (нужен 202-подход или ранний WriteHeader —
   см. R4).
2. Поддерживать стандарт OpenAI-практику: заголовок запроса
   `OpenAI-Async`/`Prefer: respond-async` уже есть; добавить возможность
   «timeout → 202 + job id» по конфигу (например,
   `ASYNC_AFTER=55s`: если генерация не завершилась за N секунд — отвечаем
   202 с job id, клиент добирает результат poll'ом).
3. Задокументировать для харнесов: при долгих генерациях использовать
   `stream:true` (SSE живёт столько же, сколько генерация, heartbeat
   держит соединение) — это уже работает.

### R4. 🔴 `tool_calls` теряются в non-streaming JSON-ответе

**Факт:** `completionAcc` (internal/api/chat_json.go) агрегирует только
`delta.content` и `delta.reasoning_content` (`appendDelta`). Дельты
`tool_calls` (стриминг) и `message.tool_calls` (non-stream объект)
отбрасываются. `finish_reason: "tool_calls"` доходит, а самих вызовов — нет.

**Последствие:** харнесы, использующие tools с `stream:false`, получают
`content:null`, `finish_reason:"tool_calls"` и **пустой** набор вызовов —
инструмент не вызывается, агент зацикливается или падает.

**Решение:** в `completionAcc` хранить `tool_calls` как
`[]map[string]any` (склейка по `index` из дельт: `id`, `function.name`,
накопление `function.arguments` по строкам) и отдавать их в
`choices[0].message.tool_calls` в `chatCompletion()`. Для streaming-пути
проблемы нет — raw-чанки проходят как есть.

---

## 3. Высокие проблемы (🟠)

### R5. 🟠 In-memory состояние gateway не переживает рестарт/масштабирование

- `idem map[string]string` (internal/api/server.go:38, chat.go:1174-1189):
  без TTL и границы → **неограниченный рост памяти**; теряется при
  рестарте; не разделяется между репликами → идемпотентность не работает
  при retry на другую реплику.
- `jobs.MemoryStore` (internal/jobs/manager.go:45): без eviction/TTL;
  состояние job'ов восстанавливается из Kafka только если consumer
  дочитает события (частично да, см. R1 про group).
- `Dispatcher` буфер 1024 на стрим: при медленном клиенте события
  **молча дропаются** (dispatcher.go:75-84) без сигнала клиенту.

**Решение:** TTL+eviction для idem-карты (минимум: `time.AfterFunc`-очистка
или LRU на N записей); в перспективе — Redis/Postgres store для idem и
jobs (интерфейсы `Store` уже есть, реализация подменяема); для dispatcher'а
— считать дропы и отдавать клиенту gap-маркер (`event: gap` с
пропущенными sequence) либо полагаться на reconnect с `Last-Event-ID`
(документировать явно).

### R6. 🟠 Параллелизм worker'а = число partition, а не `HEAVY_WORKERS`

**Факт:** `ConsumeClaim` обрабатывает сообщения **последовательно**
(producer.go:470-497), семафор `sem` в worker только ограничивает
одновременные `process`, но claim их не создаёт. `KafkaPartitions` = 3 по
умолчанию (config.go:79) → максимум 3 одновременные генерации на всю
группу worker'ов, даже если `HEAVY_WORKERS=16` и 10 worker-реплик.

**Решение:** либо задокументировать «конкурентность = partitions» и
поднимать partitions осознанно, либо (правильнее для тяжёлых задач)
перейти на модель «claim → пул горутин с bounded channel + offset-менеджмент
вручную» (сложнее: at-least-once и порядок в partition нарушаются — для
независимых request'ов это приемлемо). Минимум сейчас: лог при старте
`concurrency = min(HEAVY_WORKERS, partitions_owned)`.

### R7. 🟠 Дублирование кода провайдеров и извлечение сообщений

- `buildBody` и `buildNonStreamingBody` (openai_client.go:157-240) —
  почти идентичны (отличаются только `stream`), плюс fallback-ветки
  дублируются трижды. → unify: одна функция с параметром `stream`.
- Извлечение `string(m.Content)` из `json.RawMessage` повторено в
  `streamDirect` (chat.go), `completeDirectJSON` (chat_json.go) и worker'е.
  → один хелпер `protocol.MessageContent(m)`.
- `streamDirect` и `completeJobJSON` делят 70% логики jobs/metrics.

### R8. 🟠 `/v1/responses` (Responses API) отсутствует

Ряд харнесов (Codex-подобные, новые версии pi) могут требовать
`POST /v1/responses` с SSE-событиями другого формата
(`response.output_text.delta` и т.п.). Сейчас — 404. Для DSH/pi это
проверить на реальных версиях; при необходимости — адаптер
`/v1/responses ↔ /v1/chat/completions` поверх существующего пайплайна
(транскодирование SSE-форматов, без новой Kafka-модели).

### R9. 🟠 `reasoning_content` не возвращается в non-streaming JSON

`chatCompletion()` (chat_json.go) заполняет только `message.content`;
`reasoning` лежит в `CompletedPayload`/`JobInfo`, но не в ответе.
DeepSeek-подобные харнесы ожидают `message.reasoning_content` в
`chat.completion`. Дёшево починить: добавить поле в `AssistantMessage`
(omitempty) и заполнять из `p.Reasoning` при `p.ReasoningAvailable`.

---

## 4. Средние/низкие (🟡/🟢) — технический долг

| # | Что | Где | Что делать |
|---|-----|-----|------------|
| R10 | 🟡 `chat.go` 1189 строк, cyclop 12-16, ~28 lint-находок | internal/api/chat.go | Разделить: `chat_stream.go` (SSE-путь), `chat_json.go` (JSON-путь, уже начато), `chat_common.go` (валидация/enqueue/idem) |
| R11 | 🟡 `worker.go` 1175 строк: Kafka-run-loop + оркестрация + агрегация + метрики в одном файле | internal/worker | Вынести `aggregate.go` (streamAggregation/absorb), `publish.go` (publishRaw/publishCompletion/publishFailed), оставить orchestration |
| R12 | 🟡 107 pre-existing lint-находок (wsl_v5×50, goconst×28, cyclop×8…) | все пакеты | Прогнать `make fmt` + точечные правки; не блокирующие, но «не обходить хуки» из AGENTS.md sooner или позже придётся |
| R13 | 🟡 `_meta`/heartbeat-чанки в SSE не соответствуют строгой OpenAI-схеме (`object:chat.completion.chunk` без `choices` у started-чанка) | chat.go writeEvent | Для SDK openai-* не ломает (unknown fields игнорируются), но строгие парсеры харнесов могут споткнуться; проверить на pi; при необходимости — отдавать heartbeat как SSE-comment (`: hb`) |
| R14 | 🟢 `GET /v1/jobs/{id}` отдаёт кастомный `JobInfo`, а не `chat.completion` | jobs.go | Документировать как gateway-specific endpoint (так и есть в PLAN §23) — не чинить |
| R15 | 🟢 `/v1/embeddings` — только ollama, остальные 502 | embeddings.go | Либо убрать из «OpenAI-совместимого» контракта в доке, либо добавить litellm-реализацию |
| R16 | 🟢 CORS `*` без конфигурирования | server.go:110 | Вынести в конфиг (для продакшена за прокси) |
| R17 | 🟢 Rate limit / MaxBytesReader отсутствуют (H3 из ANALYSIS) | server.go | `http.MaxBytesReader` на body + опциональный token-bucket |

---

## 5. Ребалансинг — отдельный анализ (сводка для владельца)

**Worker-группа (`heavy-llm-worker`):**

| Сценарий | Что происходит сейчас | Риск |
|----------|----------------------|------|
| Плановый scale-down / рестарт worker'а | session ctx отменяется → генерация прерывается → offset не коммитится → сообщение переобрабатывается другим worker'ом с нуля | 🔴 R2: дубли seq/транскрипт, двойная стоимость токенов; 🟠 до 30 мин «прощальной» работы |
| Session timeout (сеть/_gc пауза > session timeout) | то же, что выше + возможна потеря in-flight commit'ов | 🟠 |
| Rollling upgrade (по одному поду) | каждый рестарт рвёт до `HEAVY_WORKERS`/partition долгих генераций | 🟠 шум в логах, дубли |
| Rebalance storm (частые рестарты) | сообщения переобрабатываются лавинообразно, каждая попытка — полная генерация | 🔴 без R2-фикса транскрипт нечитаем |

Что **уже хорошо**: heartbeat-и sarama (10s interval, 60s rebalance timeout)
не зависят от длительности генерации — сама по себе 30-минутная задача не
вызывает rebalance; `MarkMessage` после terminal-события даёт честный
at-least-once; `session.Context()` вместо родительского — правильный паттерн
(producer.go:404-411, хорошо задокументировано).

**Gateway-группа (`gateway`):** см. R1 — для multi-replica это сейчас
**главный блокер продакшн-масштабирования**. Для single-replica
(текущий деплой) — работает, но рестарт gateway рвёт все live-стримы;
клиенты должны переподключаться с `Last-Event-ID` (механизм есть,
replay.go) — харнесы этого, как правило, **не делают автоматически** →
нужен документированный контракт reconnect'а или прокси-буферизация.

---

## 6. Совместимость с харнесами (pi, DeepSeek Harness и т.п.)

**Уже совместимо:**
- Bearer-auth, `/v1/models`, `/v1/chat/completions` (SSE + JSON),
  `stream_options`, `tools`/`tool_choice` passthrough (streaming),
  `response_format`, `stop`, `temperature/top_p`, `max_tokens`;
  SSE-чанки provider'а проходят verbatim (включая `reasoning_content`,
  `tool_calls`, vendor-поля вроде `timings` у llama.cpp);
  unknown model → heavy fallback (router.go:52) — харнес, отправляющий
  своё имя модели, не падает;
  reconnect через `Last-Event-ID`, replay 100% событий.

**Проблемы (по убыванию вероятности удара):**
1. 🔴 **R4** — tools + `stream:false`: tool_calls теряются. Пи-подобные
   агентные харнесы часто работают именно так (tools + json mode).
2. 🔴 **R3** — долгие генерации + таймаут харнеса → retry-шторм и
   удвоение генераций. DSH-задачи (романы по 45k токенов, как в живом
   тесте) — типичный кейс.
3. 🟠 **R9** — `reasoning_content` не в JSON-ответе: DSH покажет
   «пустую» мысль вместо reasoning (в SSE-режиме работает).
4. 🟠 **R8** — возможное требование `/v1/responses` у новых харнесов.
5. 🟠 **R13** — heartbeat/meta-чанки: строгие SSE-парсеры могут
   падать на чанке без `choices`; openai-sdk — нет (проверить pi).
6. 🟠 **R5** — in-memory idem: харнес с автоматическим retry по
   таймауту без `Idempotency-Key` получает дубли генераций (см. R3).
7. 🟢 Поле `model` в ответе — фактическая модель provider'а (не то, что
   запросил харнес): для большинства SDK не важно, но strikt-клиенты
   могут сверять. Документировать.

**Вердикт:** для `stream:true` + tools — совместимость хорошая уже сейчас.
Для `stream:false` + tools и для очень долгих генераций — нужны R3/R4 перед
подключением pi/DSH в продакшн.

---

## 7. План работ (фазы)

### Фаза 0 — быстрые победы (1-2 дня, без изменения контрактов)
- [ ] R9: `reasoning_content` в non-streaming JSON-ответ (AssistantMessage + chatCompletion).
- [ ] R7a: unify `buildBody`/`buildNonStreamingBody`.
- [ ] R7b: хелпер извлечения content сообщения (3 дубля).
- [ ] R5a: TTL/граница для idem-карты (LRU или time-based eviction).
- [ ] R16/R17: CORS в конфиг, MaxBytesReader на body.

### Фаза 1 — корректность при масштабировании (3-5 дней) 🔴
- [ ] R1: уникальные group id для gateway-реплик (или event-router) + тест на 2 реплики.
- [ ] R2: поле `attempt`/`run_id` в событиях; фильтрация replay/dispatch по последней attempt; тест «rebalance посреди генерации».
- [ ] R4: агрегация `tool_calls` в `completionAcc` + тесты (дельты по index, склейка arguments).
- [ ] R3: `X-Request-ID`/`Location` заголовки + опция `ASYNC_AFTER` (timeout → 202 + job id).

### Фаза 2 — архитектура (1-2 недели, по решению владельца)
- [ ] R6: модель конкурентности worker'а (partitions vs пул горутин).
- [ ] R5b: внешний store для jobs/idem (интерфейсы уже готовы).
- [ ] R8: `/v1/responses` адаптер (после проверки, кто из харнесов требует).

### Фаза 3 — долг (фон)
- [ ] R10/R11: разбиение chat.go и worker.go по ответственностям.
- [ ] R12: обнуление lint-долга (107 → 0) или явный baseline в .golangci.yml.
- [ ] R13: проверка heartbeat-чанков на pi/DSH; при проблемах — SSE-comments.

**Порядок внутри фазы 1:** R4 → R2 → R1 → R3 (R4 дешевле всего и сразу
чинит харнесы; R2 разблокирует честный multi-worker продакшн).

---

## 8. Что НЕ делать в рамках рефакторинга

- Не вводить новую Kafka-топологию (event sourcing уже правильный).
- Не переписывать worker на другую consumer-библиотеку (sarama +
  session-ctx паттерн корректны; проблема не в sarama, а в семантике
  повторной обработки — R2).
- Не ломать SSE-формат для существующих клиентов (raw passthrough —
  главный актив проекта).
- Не трогать `llm.completed`/`llm.failed`/`llm.dlq` контракты.
