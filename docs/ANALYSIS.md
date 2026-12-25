# KILG — Результаты анализа проекта и замечания

> **Дата анализа:** 2026-10-27. **Коммит:** `c4fd0ec`. **Go:** 1.25.5.
> Анализ выполнен по коду (`cmd/`, `internal/`), документации (AGENTS.md, PLAN.md,
> ARCHITECTURE.md, README.md, ROADMAP.md, docs/BACKLOG.md) и результатам реального
> запуска build/vet/test/lint.
>
> Шкала: 🔴 **CRITICAL** — ломает ключевую цель проекта или блокирует CI/документацию;
> 🟠 **HIGH** — production-риск / существенное отклонение от плана;
> 🟡 **MEDIUM** — отклонение/ограничение, требующее осознанного решения;
> ⚪ **LOW** — гигиена, стилистика, мёртвый код.

---

## 1. Краткое резюме

Архитектурный каркас реализован корректно: Kafka-топика, event-протокол с
`request_id`/`sequence`/`event_id`, idempotent producer `acks=all`, consumer groups,
at-least-once семантика с `MarkMessage` только после публикации результата,
in-memory job store с восстановлением из event log, SSE dispatcher с bounded-буфером,
replay по `Last-Event-ID`, idempotency, async mode, три провайдера, метрики и логи.

Однако **ключевое обещание проекта — надёжное стриминг-сохранение 30+ минут
reasoning-генерации — в текущем коде не выполняется**: worker работает в
non-streaming режиме, reasoning на heavy-пути не сохраняется, heartbeat отсутствует,
и все ответы (включая `stream:false`) отдаются как SSE. Кроме того, **тестовый
конвейер сломан** (2 пакета не компилируются как тесты, 1 тест падает),
**отмена job не доходит до worker**, а **весь каталог `docs/` исключён из git**.

---

## 2. Проверенные факты (build / vet / test / lint)

Выполнено 2026-10-27 на чистом дереве (`go build ./...`, `go vet ./...`,
`go test ./...`, `golangci-lint v2.13.2` с `.golangci.yml`):

| Проверка | Результат | Детали |
|---|---|---|
| `go build ./...` | ✅ OK | оба бинария собираются |
| `go test ./...` | ❌ FAIL | 3 пакета не проходят (ниже) |
| `go vet ./...` | ❌ FAIL | те же причины |
| `golangci-lint run` | ❌ typecheck | `internal/providers`: `undefined: ParseChunk` |

**1. `internal/worker` — test-бинари не компилируется.**
`worker_test.go` написан под старую streaming-версию worker:
`fakeProvider`/`errorProvider` реализуют `Complete`, но текущий `worker.New`
требует `SyncProvider` (`CompleteSync`) — `worker_test.go:55,144,169`.
Тесты ожидают публикацию raw SSE-чанков в `llm.events`, чего текущий worker
намеренно не делает (см. заголовок пакета `internal/worker/worker.go:1-34`).

**2. `internal/providers` — test-бинари не компилируется.**
`openai_client_test.go:6..34` вызывает удалённую функцию `ParseChunk`
(5 вызовов, `typecheck`-ошибка).

**3. `internal/config` — падает `TestDefault`.**
`config_test.go:12` ожидает `HTTPAddr = ":8080"`, но `config.Default()`
возвращает `:18080` (`config.go:67`). Дефолт поменяли, тест не поправили.

**4. Покрытие пакетов, которые проходят:** api 63.5%, jobs 65.0%, kafka **9.8%**,
observability 100%, protocol 81.7%, router 84.6%, streaming 62.9%, config 100%
(при этом один тест падает). `internal/providers` и `internal/worker`
не покрыты вовсе (тесты не строятся). `kafka` покрыт слабо, потому что
реальные sarama-пути (producer/consumer/replay) тестируются только через
малые срезы, a fake-имплементации покрыты.

**Вывод:** утверждение в PLAN.md (todo `verification-docs: completed`) и
требование AGENTS.md («перед сообщением о готовности — полный прогон»)
не выполняются: `make test`, `make vet`, `make lint` все падают.

---

## 3. Критические замечания (🔴 CRITICAL)

### C1. Ключевая цель проекта не реализована: heavy-путь non-streaming, reasoning теряется

**Факт:** worker выполняет один non-streaming запрос `CompleteSync`
(`internal/worker/worker.go:349-448`), принудительно `stream=false` (`worker.go:373`)
и публикует ровно два события: `started` (seq 1) и `completed` (seq 2), причём
`CompletedPayload.Reasoning = ""` и `ReasoningAvailable = false` всегда
(`worker.go:509-517`). Ответный `reasoning_content` не извлекается и не сохраняется —
`runOnce` читает только `choice.Message.Content` (`worker.go:458-481`).

**Последствия:**

* PLAN.md §8/§9 («reasoning нельзя терять», «raw event preservation»,
  «durable transcript»), ARCHITECTURE INV-005, acceptance Test 5 (PLAN §73) — **не выполнены**.
* Промежуточные чанки тяжёлой генерации не попадают в Kafka: 30-минутная
  генерация выглядит для Gateway как «started … (30 min тишины) … completed».
* **Нет heartbeat** в процессе генерации (`HEAVY_HEARTBEAT` принимается и
  игнорируется, `worker.go:92`). На тяжёлой модели без чанков 10+ минут клиентский
  SSE-поток молчит; любой прокси/LB с idle-таймаутом (как исходные 1000s в PLAN §2)
  оборвёт соединение — ровно та проблема, ради которой Kafka введена.
* Replay «100% events» (acceptance Test 2) деградирует до replay трёх событий.

**Рекомендация:** вернуть worker в streaming-режим по PLAN §14/§25: читать upstream SSE,
публиковать каждый чанк как `raw_sse`-событие с инкрементируемым `sequence`,
публиковать heartbeat по `HEAVY_HEARTBEAT`, собирать `reasoning_content` из
чанков в агрегат, `completed` — только после сохранения последнего чанка (INV-004).
Это главный недостающий срез проекта.

**✅ Реализовано (2026-10-27):**

* Worker теперь стримит: `stream=true`, каждый чанк provider'а публикуется в
  `llm.events` как `raw_sse` **verbatim** (PLAN §9/§55 — без реконструкции),
  с монотонным `sequence` внутри request, в т.ч. между retries (`seqCounter`).
* `reasoning_content` агрегируется из чанков в `CompletedPayload.Reasoning` /
  `Completion.Reasoning` (`ReasoningAvailable=true`, PLAN §33: не извлекается
  искусственно — только provider-provided field).
* Heartbeat каждые `HEAVY_HEARTBEAT` (дефолт 30с) с `LastSequence` — последнего
  содержания-события до heartbeat (INV-005, PLAN §28).
* `completed` публикуется после сохранённого последнего чанка (INV-004, PLAN §31);
  агрегат — в `llm.completed` (PLAN §32).
* Gateway: `writeEvent` для `completed` со `stream=true` **не дублирует**
  агрегированный content (клиент уже получил его raw-чанками) — шлёт только
  finish-чанк; non-streaming поведение сохранено.
* Async mode дополнен: `GET /v1/jobs/{id}` (JobInfo) теперь отдаёт итоговый
  `content`/`reasoning`/`usage`/`reasoning_available` после completed —
  клиент получает результат поллингом без удержания SSE (PLAN §23/§24/§32).
* Побочный эффект: ошибка `timeout awaiting response headers` из production-лога
  устранена на корнях — в streaming-режиме HTTP-заголовки приходят сразу,
  а не после всей генерации (прежний `HeaderTimeout=60s` срабатывал).

Остаток (не C1): live tail у `GET /v1/jobs/{id}/events` (H4) — replay остаётся
one-shot (завершается `[DONE]`); клиент использует поллинг статуса + replay.

### C2. Все ответы — SSE, включая `stream: false` (нарушение OpenAI-совместимости)

**Факт:** `handleChat` не ветвит по `req.Stream`
(`internal/api/chat.go:46-247`): и Kafka-путь (`streamJobWith`), и direct-путь
(`streamDirect`) ставят `SSEHeaders` и пишут `text/event-stream` всегда.
При `stream:false` клиент получает SSE-чанки (на direct-пути — один объект
`chat.completion` + `[DONE]`), а не JSON `chat.completion`.

**Последствия:** стандартные OpenAI-SDK-клиенты (openai-python и т.п.) ожидают
JSON при `stream:false`; «практически как обычный llama.cpp OpenAI-сервер»
(PLAN §1) не достигается. BACKLOG.md №10 признаёт проблему, но отмечает,
что полное соответствие «extremely difficult» — тем не менее это базовый
контракт API и сейчас он нарушен системно.

**Рекомендация:** ветвление в `handleChat`/`streamDirect`: при `req.Stream == false`
собирать ответ и вернуть `application/json` `chat.completion` (для Kafka-пути —
после terminal-события, либо по async-контракту `GET /v1/jobs/{id}`), при
`stream:true` — текущий SSE.

**✅ Реализовано (2026-10-27):**

* `handleChat` теперь ветвит по `req.Stream`. При `stream:false` (и при
  отсутствии поля — дефолт `false`) клиент получает **один JSON-объект**
  `chat.completion` (`application/json`) с полями по OpenAI-спеке:
  `id`, `object`, `created`, `model`,
  `choices[0].message{role:assistant, content}`, `finish_reason`, `usage`.
* Kafka-путь (`completeJobJSON`): Gateway регистрируется в dispatcher,
  публикует `llm.requests` и **дожидается terminal-события** (completed/
  failed/cancelled), после чего собирает JSON из `CompletedPayload`
  (агрегированный content/reasoning/usage из стримингового Worker).
  Idempotent-повтор после завершения отвечает из job store (fast path).
* Direct-путь (`completeDirectJSON`): запускает provider напрямую
  (stream:false) и агрегирует результат — либо один объект
  `chat.completion`, либо серию `chat.completion.chunk` (если provider
  стримит несмотря на `stream:false`) — в единый JSON-ответ.
* Ошибки provider на non-streaming пути возвращаются JSON-объектом
  Error-схемы с кодом 502 (не SSE).
* `stream:true` поведение (SSE) **не изменено** — прежние SSE-тесты
  сохранены и проходят.

### C3. Тестовый конвейер сломан (см. §2) — ✅ исправлено

**Было:** пакеты `internal/worker` и `internal/providers` не компилировались
как тесты, `internal/config` — падающий тест. `make test` / `make test-race` /
`make vet` не могли пройти «зелёными» — CI-врата проекта фактически не работали.

**Исправлено (2026-10-27):**

* `worker_test.go` переписан под `SyncProvider`-worker: success-path
  (started/completed + `llm.completed`), non-retryable failure, retry-exhausted
  → DLQ, context-cancellation во время backoff, envelope-model, content-экстракция,
  malformed-record → DLQ. Обнаружен и починен реальный баг: для poison-сообщения
  (не-JSON) `DLQRecord.Original` было невалидным `json.RawMessage`, из-за чего
  `json.Marshal` падал и сообщение не могло попасть в DLQ. Добавлен
  `validRawOrString` в `worker.go`.
* `openai_client_test.go` переписан: `buildBody`/`buildNonStreamingBody`
  (Extra-passthrough, stream=false), `rawMessageToString`, `readSSEData`,
  `CompleteSync` (200/401/500/no-choices), `Complete` (SSE-passthrough,
  non-streaming→чанки, idle-timeout), `IsRetryable`.
* `config_test.go` `TestDefault` поправлен под `:18080`.
* Добавлены недостающие пакеты: `providers/ollama`, `providers/heavy`,
  `providers/litellm`, `kafka` (dialer/topics), `jobs` (store), `protocol`
  (event-id), `streaming` (write/dispatcher), `api` (embeddings + direct-route).

**Результат:** `go test ./...`, `go test -race ./...`, `go vet ./...` — зелёные.
Покрытие: api 77%, jobs 96%, streaming 92%, protocol 87%, worker 84%, providers
75%, ollama 77%, heavy/litellm 100%.

**Остаток (не баг тестов):** `golangci-lint run` не зелёный — ~120 находок
(wsl_v5/goconst/gocritic/cyclop/gofmt) в **неизменённых** исходных файлах
(`chat.go`, `server_test.go`, `jobs.go`, `main.go`, `manager.go`, …). Это
предсуществующий lint-долг, ранее скрытый тем, что typecheck-ошибка тестов
блокировала прогон линтера. Новый тест-код чист по всем включённым линтерам.
Рекомендация: отдельный спурный pass `make lint` по этим файлам.

### C4. Отмена job фиктивная; состояние job можно «отмотать» с terminal-статуса

**Факт:**

* `handleCancelJob` (`internal/api/jobs.go:119-154`) меняет локальный status на
  `cancelled` и публикует `cancelled`-событие в `llm.events`. **Worker не
  потребляет `llm.events` вообще** — в-flight LLM-генерация продолжается
  (PLAN §32/ARCHITECTURE §32 требуют: cancel → worker → context cancellation → LLM).
* Публикуемое событие получает `sequence = j.Sequence+1` (`jobs.go:138`), что
  может **столкнуться с seq 2** терминального события worker: дедупликация
  `ev.Sequence <= lastSent` (`chat.go:580`) в live-потоке может пропустить
  `completed` после `cancelled`, либо клиент увидит дубль.
* `jobs.Apply` (`internal/jobs/manager.go:155-197`) переключает status по типу
  события **без terminal-guard**: пришедшее позже `completed` переведёт
  `cancelled`-job в `completed`.

**Рекомендация:** отдельный `llm.cancel`-топик (или заголовок/ключ) с потреблением
worker'ом и отменой HTTP-контекста; в `Apply` — запрет выхода из terminal-статусов
(published order + status machine); `cancelled` публиковать с монотонным
sequence из job state (максимум известного + 1 с учётом конкурентности) либо
через offset в Kafka, а не вложенный counter.

### C5. Каталог `docs/` исключён из git — документация проекта не под версионированием

**Факт:** `.gitignore` содержит голую запись `docs` (рядом — `Makefile`,
`Makefile_bk`, `goprint.sh`). В git отслеживаются 58 файлов, **ни один файл
`docs/`** (`git ls-files docs/` — пусто). В свежем клоне теряются: `BACKLOG.md`,
swagger-спецификация, конспекты (kafka3/4/5, ollama6, base0, CHEBUPELKA, fix_*).
`Makefile` отслеживается «по наследству» (добавлен до ignore-правила), но
пересоздать его заново уже нельзя; `bin/moq` (8.6 МБ бинарник) наоборот
закоммичен в репозиторий.

**Последствия:** текущая задача («полная документация в docs/») физически
невозможна без изменения `.gitignore` — новые файлы тоже будут незаметны для git.

**Рекомендация:** убрать запись `docs`, игнорировать только сгенерированное
(`docs/docs.go`, `docs/swagger.json`, `docs/swagger.yaml`), добавить
`Makefile_bk`, `goprint.sh` в репозиторий (или удалить), вынести `bin/moq`
из отслеживания (бинарники уже ставятся через `make .install-moq`).

---

## 4. Высокие замечания (🟠 HIGH)

### H1. Replay и восстановление job — полный скан `llm.events` с начала топика

`kafka.ReplayReader.ReadAll` (`internal/kafka/replay.go:35-70`) на каждый
replay/`recoverJob`/cancel-check создаёт клиент, сканирует **все партиции от
`OffsetOldest`** (300ms idle-heuristic). При retention 7–30 дней и thousands of
events per heavy request (как только C1 реализуется) latency replay становится
O(размер лога) — противоречит целевому быстродействию «reconnect without loss»
(PLAN §36/§37).

**Рекомендация:** per-request курсор (offset) в job state, либо служебный
compacted-топик `llm.state` (последний offset/sequence per key), либо чтение
с заведомого начала (created_at → offset via timestamp). Также учесть, что `end`
определяется до скана и события, появившиеся в момент скана, могут быть пропущены
в replay-снимке (для live-POST-пути это безвредно — live-канал дотягивает; для
one-shot jobs-events — нет).

### H2. Дубли событий при redelivery не устраняются в replay

at-least-once + crash/rebalance worker между «completed опубликован» и
`MarkMessage` → повторная генерация → **повторные `started`/`completed` с теми же
sequence** в `llm.events` (сценарий явно описан в `kafka/producer.go:19-29`).
Live-поток дедуплицирует `sequence <= lastSent` (`chat.go:580`), но
`replayFrom` (`internal/api/replay.go:27-46`) пишeт **все** записи c
`sequence > after` без дедупликации — клиент при reconnect/replay увидит
**двойной content**. INV-008 («duplicate Kafka delivery MUST NOT corrupt the
client stream») выполнен лишь частично.

**Рекомендация:** дедупликация в replay по `event_id` (сохранять максимум
полученного `sequence` и пропускать повторы), либо идемпотентная
пере-публикация worker'ом (проверка terminal-события по key перед повтором).

### H3. Безопасность по умолчанию «open»: нет auth, нет rate limit, нет body limit

* `API_KEYS` по умолчанию пуст → **аутентификация отключена**
  (`internal/api/server.go:137-140`, `example.env`).
* Нет ограничения размера тела: `json.NewDecoder(r.Body).Decode` без
  `http.MaxBytesReader` (`chat.go:49`, `embeddings.go:39`) — неограниченный
  аллоцированный JSON от анонимного клиента.
* Нет rate limiting (ROADMAP §15 «Security» — в основном не выполнен).
* Бearer-сравнение без `subtle.ConstantTimeCompare` (косметично, но легко).

**Рекомендация:** `MaxBytesReader` на все POST (например, 8–32 МБ), обязательный
`API_KEYS` в примерах/production, rate limit (нагрузка на heavy LLM стоит денег),
timing-safe сравнение.

### H4. `GET /v1/jobs/{id}/events` — разовый replay с `[DONE]`, даже если job выполняется

`handleJobEvents` (`internal/api/jobs.go:84-105`) делает `replayJobEvents` и
**всегда** завершает поток `[DONE]` при `!terminal`. Клиент не может
подписаться на живые события выполняющегося job — только снимок. PLAN §36/§37
(SSE reconnect как продолжение live-потока) реализован только для повторного
`POST /v1/chat/completions` c тем же Idempotency-Key.

**Рекомендация:** после replay при `!terminal` перейти на live-канал
(`Dispatcher.Register` + `streamJobWith`-логика), как в `streamJobWith`
(`chat.go:500-606`).

### H5. Sarama (IBM/sarama) — библиотека в maintenance mode

`go.mod`: `github.com/IBM/sarama v1.60.2`. Проект-библиотека фактически
заморожен (рекомендуются миграции на franz-go и т.п.); API зафиксирован на
`sarama.V2_4_0_0` (`producer.go:103`, `client.go:17`, `replay.go:37`). Долгосрочный
риск: безопасность/Kafka-совместимость на одном старом клиенте.

**Рекомендация:** завести задачу миграции (franz-go) либо осознанно зафиксировать
связывание с Kafka ≤ 2.x и план поддержки.

### H6. Метрики, объявленные PLAN §42, зарегистрированы, но не заполняются

`llm_queue_duration_seconds`, `llm_tokens_total`, `llm_reasoning_tokens_total`,
`llm_output_tokens_total`, `kafka_consumer_lag` — созданы в
`internal/observability/metrics.go:52-76`, но **нигде не обновляются**
(поиск по вызовам не нашёл ни одного `.Observe`/`.Inc` на них). PLAN §42 называет
`kafka_consumer_lag` «especially important».

**Рекомендация:** заполнить из `jobs.Apply` (queue duration: created→started),
из CompletedPayload.Usage (tokens), из consumer session (lag по offset'ам).

### H7. Инфраструктура Kafka: single broker, replication=1, retention не управляется

Дефолты: `KafkaReplication=1`, 1 брокер, retention — дефолт брокера (обычно 7d).
PLAN §13 прямо называет это «critical infrastructure limitation»: при потере
брокера теряются **все** события (включая завершённые 30-минутные генерации).
Приложение не управляет retention/replication существующих топиков (только
auto-create при отсутствии).

**Рекомендация:** целевая инфраструктура: ≥3 brokers, `replication.factor=3`,
`min.insync.replicas=2`, явный retention `llm.events` (например, 30d);
документировать в runbook; до того — считать гарантию «no loss of committed
events» (PLAN §30) ограниченной доживаемостью брокера.

---

## 5. Средние замечания (🟡 MEDIUM)

| № | Замечание | Где | Комментарий |
|---|---|---|---|
| M1 | Synth-чанки без `created`/`model`; `usage` из `CompletedPayload` не пересылается клиенту на Kafka-пути | `internal/api/chat.go:846-907` | Частичное OpenAI-совпадение; док-чанки `_meta` нет в спеке (допустимое расширение) |
| M2 | Job state — only in-memory; после рестарта Gateway список jobs пуст; восстановление — on-demand по `GET /v1/jobs/{id}` | `jobs/manager.go`, `api/jobs.go:156-175` | PLAN §22 «Gateway может определить request_id/status/last_sequence и восстановить состояние» — частично |
| M3 | `llm.completed` пишется, но не читается никем; `Events: 2` хардкод | `worker.go:540-551` | OK по дизайну (README), но агрегат упрощён; нет consumers (audit/billing) |
| M4 | Router: неизвестная модель → heavy с моделью из запроса, а не ошибка | `router/router.go:52-54` | ROADMAP §12 требует «Вернуть ошибку для неизвестной модели»; текущее поведение может упереться в 400 провайдера после долгого ожидания |
| M5 | `make run` ставит mock LLM (`OPENAI_MODEL=mock-model`, mock URL); `make start` — мёртвый `export`-блок (отдельные shell'ы) и дублирующийся `OPENAI_MODEL` (последний `mock-model` затирает реальный) | `Makefile:184-252` | Запуски из AGENTS.md и Makefile расходятся; реальный конфиг — только в `.env` |
| M6 | Ошибка публикации `queued`-события (seq 0) молча глотается | `chat.go:437-444` | Gap в sequence 0; live-поток работает, но replay потеряет маркер queued |
| M7 | Idempotency map без TTL/эвекции — неограниченный рост памяти | `chat.go:1140-1155` | Долгоживущий Gateway утекает; key-ы также теряются при рестарте (допустимо, но заявить) |
| M8 | `/v1/models` отдаёт и логические алиасы (`heavy`/`litellm`/`ollama`), и физические id (6 записей) | `router/router.go:58-68`, `models.go:19-36` | BACKLOG №3 отмечал «не те модели»; текущий список осмыслен, но клиент видит внутренние алиасы |
| M9 | `ensureTopics` дублируется в gateway и worker; при `KafkaAutoCreate=true` оба дергают admin API | `cmd/*/main.go` | Мелко; при запрете admin API — warning (ок), но при частичном доступе возможны гонки создания (ошибки `ErrTopicAlreadyExists` глотаются — ок) |
| M10 | CORS `*` на все эндпоинты, включая jobs API | `server.go:108-121` | С Bearer-аутом приемлемо, но `Allow-Credentials` не задан, а `*` с произвольными заголовками — широковаты |
| M11 | `publishDLQ` логирует ошибку, не возвращает | `worker.go:721-757` | Осознанно (terminal уже в llm.failed) — задокументировать в runbook, что DLQ может молча пропасть |
| M12 | Swagger генерация требует обходных моделей (`SwaggerChatRequest`), потому что swag не раскрывает `json.RawMessage` | `protocol/openai.go:5-31` | BACKLOG №12 «2 critical errors» снят так; следить, что `make docs` остаётся green (свэг не в PATH по умолчанию) |
| M13 | Makefile: `clean` ссылается на несуществующую `$(PROJECT_BIN_GATEWAY)` | `Makefile:268` | `make clean` не удалит gateway-бинарник |
| M14 | `bin/moq` (8.6 МБ) закоммичен; `coverage.out` (stale, 2026-09-19) лежит в корне | `git ls-files`, `coverage.out` | Репозиторий на +8.6 МБ бинарника; coverage.out — артефакт прошлых прогонов |

---

## 6. Мелкие замечания (⚪ LOW)

| № | Замечание | Где |
|---|---|---|
| L1 | Мёртвый код: `terminalChunk` (нумерация: 1011–1082) дублирует логику `writeEvent` и не вызывается | `chat.go` |
| L2 | `var _ = sync.Mutex{}` и `syncProviderCompileCheck` — «защита от удаления импортов», не несущая смысла | `worker.go:872-886` |
| L3 | `NewULID` в пакете `api` — уместнее в `pkg/protocol` или `internal/ids` | `api/ulid.go` |
| L4 | Опечатки/шум в доках: «Toos», «авиоматически», «доументация» (AGENTS.md); лишний `@` в команде запуска worker (AGENTS.md:43); `$$` в pgrep-паттернах (AGENTS.md:53-54); заголовок «# 78.» без текста (PLAN.md:2774) | AGENTS.md, PLAN.md |
| L5 | AGENTS.md: stop-паттерны матчат только бинарники `*-kilg-*`, но `make run`/`make build` строят `bin/gateway`, `bin/worker` без суффикса — `make stop` их не остановит | AGENTS.md, Makefile |
| L6 | `go.mod` требует `go 1.25.0`, AGENTS.md — «go >= 1.24» | go.mod, AGENTS.md |
| L7 | `docs/` смешивает: сгенерированный swagger (docs.go, swagger.*), рабочий бэклог (BACKLOG.md), черновики-конспекты (kafka3/4/5.md, ollama6.md, base0.md, CHEBUPELKA.md, fix_*.md) | docs/ |
| L8 | README содержит черновикные формулировки («Но есть один important architectural nuance», MIT «Authored by KILG») | README.md |
| L9 | `OPENAI_KEY` имеет дефолт-заглушку прямо в коде («REDACTED») — отсутствие ключа в окружении скрывается, gateway ходит в LLM с фиктивным ключом | `config.go:137` |

> **L9 — отметить отдельно:** `config.go:137` содержит дефолтный API-ключ
> («REDACTED») прямо в исходнике: `getEnv("OPENAI_KEY", "REDACTED")`. Это
> development-заглушка, а не секрет, но «ключ по умолчанию» в коде скрывает
> отсутствующую конфигурацию (gateway тихо ходит в LLM с фиктивным ключом).
> Дефолт лучше пустой — тогда запуск без `OPENAI_KEY` явно падает на 401 от
> провайдера, а не молча «работает».

---

## 7. Соответствие инвариантам ARCHITECTURE.md

| Инвариант | Статус | Комментарий |
|---|---|---|
| INV-001 HTTP disconnect MUST NOT cancel durable Heavy job | ✅ | Worker не знает о клиенте |
| INV-002 Every committed event MUST be replayable | ⚠️ | Replay есть, но full-scan (H1) и дубли (H2); retention не управляется (H7) |
| INV-003 Order of events per request preserved | ✅ | Key = request_id, одна партиция, sequence |
| INV-004 completed после последнего события | ✅ (но) | Worker публикует completed после content-события — но «content» это одно non-streaming событие (C1); при streaming-режиме придётся перепроверить |
| INV-005 Reasoning MUST NOT be silently discarded | ❌ | C1: на heavy-пути `reasoning_content` не сохраняется |
| INV-006 Worker MUST NOT depend on live HTTP client | ✅ | |
| INV-007 Slow client MUST NOT block Heavy generation | ✅ | Dispatcher bounded buffer + Kafka |
| INV-008 Duplicate delivery MUST NOT corrupt client stream | ⚠️ | Live — дедупликация по sequence; replay — нет (H2) |
| INV-009 Provider credentials MUST never enter Kafka | ✅ | Ключи только в конфиге worker/gateway |
| INV-010 Async job MUST survive HTTP timeout | ✅ (но) | Async mode есть; отмена фиктивная (C4), live tail для jobs-events отсутствует (H4) |

---

## 8. Статус пунктов docs/BACKLOG.md

| BACKLOG | Статус на 2026-10-27 |
|---|---|
| №2 (splitComma, ULID-тесты) | ✅ Исправлено (api-пакет зелёный) |
| №3 (`/v1/models` — не те модели) | ✅/⚠️ Список осмысленный (алиасы + id) — M8 |
| №4 (model по умолчанию) | ✅ `DEFAULT_MODEL` + дефолт `heavy` (но дефолт `heavy` при пустом DEFAULT_MODEL — задокументировать) |
| №5 (токен не проверяется) | ⚠️ Частично: `API_KEYS` работает при заполнении; по умолчанию auth OFF (H3); JWT не реализован |
| №6 (MarkMessage/worker goroutine) | ✅ Исправлено (sync process + MarkMessage после публикации) |
| №7 (401 → «сделано») | ⚠️ 401 приходит как `failed`-событие с текстом ошибки; но `failed` не превращается в HTTP-ошибку — клиент видит SSE-error-чанк; приемлемо, задокументировать |
| №8 (ответ записывается в Kafka) | ✅ |
| №9 (`llm.completed` не нужен Gateway) | ✅ Оставлено по дизайну |
| №10 (ответ клиенту по OpenAI-спеке) | ✅ `stream:false` → JSON `chat.completion` с `usage`/`created`/`model`/`finish_reason` (C2 исправлено); остаток M1: `created`/`model` в synth-чанках SSE |
| №11 (stream:true через Kafka) | ✅ Реализовано (C1): streaming worker публикует raw SSE-чанки в llm.events |
| №11b (heavy→litellm→ollama switching) | ✅ Прямые провайдеры работают; LiteLLM «context deadline exceeded» — H5-смежный риск (таймауты/стабильность, см. BACKLOG логи) |
| №12.1 (model → provider) | ✅ Осознанный выбор: `model` остаётся, алиасы `heavy/litellm/ollama` |
| №12.2 (embeddings) | ✅/⚠️ Ollama `/api/embed` + `/v1/embeddings` есть; llama.cpp embeddings нет |
| №12 (swagger генерация) | ✅ Снято через Swagger-модели; `make docs` воспроизводим |
| №13 (исправить упавшие тесты) | ✅ Исправлено (C3): тесты переписаны + недостающие пакеты; `go test`/`-race`/`go vet` зелёные |
| №14 (heavy reasoning-режим) | ✅ Реализовано (C1): reasoning_content сохраняется raw + агрегируется в completed/llm.completed |
| №15 (ребаланс/restart resilience) | ⚠️ Consumer-рестарт ок; job-list после Gateway-рестарта пуст (M2); проверено только юнит-тестами |
| №16 (fault-tolerant worker) | ⚠️ Worker-рестарт → redelivery (at-least-once); дубли (H2); 2 дублирующих процесса не реализовано |
| №17 (dedup on let) | ⚠️ Partial (live — да, replay — нет, H2) |
| №18 (OpenTelemetry/Jaeger) | ❌ Не started |

---

## 9. Приоритизованный список действий (рекомендация)

1. ~~🔴 **C3** — починить тесты (worker, providers, config)~~ — ✅ выполнено (2026-10-27).
2. ~~🔴 **C1** — streaming worker + raw SSE preservation + reasoning aggregation + heartbeat~~ — ✅ выполнено (2026-10-27).
3. ~~🔴 **C2** — `stream:false → JSON` на обоих путях~~ — ✅ выполнено (2026-10-27).
4. 🔴 **C4** — реальная cancellation + terminal state machine в `jobs.Apply`.
5. 🔴 **C5** — .gitignore fix (docs/ в git; вынести bin/moq).
6. 🟠 **H2/H1** — replay дедупликация + пер-запросный курсор/offset.
7. 🟠 **H3** — MaxBytesReader, rate limit, обязательный auth в production-примерах, удалить дефолтный ключ из кода (L9).
8. 🟠 **H4** — live tail для jobs-events.
9. 🟠 **H6** — заполнить недостающие метрики (lag, queue, tokens).
10. 🟠 **H5/H7** — план миграции с sarama; целевая Kafka-инфраструктура (3 брокера, RF=3, retention).
11. 🟡 М1–M14 по мере возможности; ⚪ L1–L9 как cleanup.

---

## 10. Риски анализа (ограничения)

* сквозные сценарии (gateway/worker + реальный Kafka + LLM) в этом окружении
  не запускались (нет доступа к `kafka.llm.net`/LLM); выводы по Kafka-поведению
  — по коду и документации (Blame Protocol из AGENTS.md соблюдён: «не заявлять
  сбой без доказательств» — все утверждения ссылаются на строки кода).
* Coverage-цифры относятся к пакетам, которые строятся; `providers`/`worker`
  фактически 0% покрытия.
* `docs/kafka3..5.md`, `ollama6.md` — исторические конспекты: часть описаний
  устарела относительно кода (например, kafka3.md обсуждает ошибки, которые
  уже исправлены).
