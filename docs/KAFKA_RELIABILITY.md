# Kafka: устойчивость к ребалансингу, гарантии доставки и дубли (AUD-43)

Документ описывает **текущую реализацию** (как код работает
сейчас), гарантии доставки по каждому участнику цепочки, окна
возможных дублей, слои дедупликации и рекомендации по улучшению.
Схемы — mermaid.

## 1. Топики и группы

| Топик | Producer | Consumer (группа) |
|---|---|---|
| `llm.requests` | gateway (`request_id` как key) | worker (`heavy-llm-worker`) |
| `llm.events` | worker (`request_id` как key) | gateway (`gateway`) |
| `llm.completed` / `llm.failed` / `llm.dlq` | worker | внешний мониторинг / replay |

Key = `request_id` ⇒ все события одного request'а попадают в
одну partition ⇒ **порядок событий request'а сохраняется**
(включая повторные доставки: второй проход публикует в ту же
partition).

## 2. Producer: гарантии публикации

Конфигурация (`internal/kafka/producer.go`):

- `RequiredAcks = WaitForAll` (acks=all) — подтверждение от всех
  ISR; при replication=1 это фактически ACK единственной
  реплики, семантика переживёт переход на HA;
- `Idempotent = true` (+ `MaxOpenRequests = 1` — условие Sarama)
  — защита от producer-side дублей внутри сессии producer'а
  (retry на уровне sarama);
- `Retry.Max = 10`, `Retry.Backoff = 500ms`;
- `Publish(...) == nil` означает подтверждение брокера — после
  этого сообщение считается durable (контракт зафиксирован в
  комментарии к `Publish`).

**Гарантия:** gateway→requests и worker→events — at-least-once
с producer-side идемпотентностью в пределах сессии producer'а.
Дублей «из producer'а» между сессиями (restart producer'а) не
исключено: PID/epoch обновляются, повторная публикация того же
key/value возможен при retry на уровне приложения.

## 3. Consumer group: конфигурация и семантика

(`internal/kafka/producer.go`, `NewConsumerConfig`):

| Параметр | Значение | Смысл |
|---|---|---|
| `Rebalance.GroupStrategies` | RoundRobin | **eager**: stop-the-world ребаланс |
| `Offsets.AutoCommit.Enable` + `Interval` | true, 1s | фон-коммит помеченных offset'ов |
| `Group.Session.Timeout` | 30s | детект смерти member'а |
| `Group.Heartbeat.Interval` | 10s | heartbeat отдельно от обработки |
| `Group.Rebalance.Timeout` | 60s | лимит фазы rebalance |
| `ChannelBufferSize` | 1 | backpressure: очередь внутри sarama не растёт |
| `MaxWaitTime` | 500ms | не timeout LLM-обработки |
| `MaxProcessingTime` | 1s | не убивает handler; только «норма» fetch |

Семантика обработки (`ConsumeClaim` — синхронный, по partition
в goroutine'е sarama; `MarkMessage` **после** успешного handler'а):

- handler вернул `nil` → `session.MarkMessage` → offset попадёт
  в фоновый commit ≤1s;
- handler вернул ошибку → **без mark** → session завершается →
  внешний цикл `Consume` переподключается с паузой 2s →
  сообщение читается заново;
- `session.Context()` отменяется при rebalance/shutdown: worker
  использует его для slot'а и для provider-вызова, поэтому
  ин-флет работа при rebalance **прерывается и не помечается** →
  новый owner partition дочитает сообщение с начала.

## 4. Rebalance: таймлайн (eager RoundRobin)

```mermaid
sequenceDiagram
    participant B as Broker
    participant W1 as Worker A
    participant W2 as Worker B

    W1->>B: heartbeat / обработка сообщения
    Note over W1: ин-флет LLM-запрос (sessionCtx жив)
    W2->>B: join (масштабирование/рестарт)
    B->>W1: rebalance: partitions revoked
    W1->>W1: session.Context() cancel
    W1->>W1: handler видит ctx.Err():<br/>ин-флет прерван, offset НЕ помечен
    W1->>W1: Consume session end -> reconnect 2s
    B->>W2: assignment: partitions W1
    W2->>B: fetch с последнего committed offset
    B-->>W2: недоконмитченное сообщение (incl. прерванное)
    Note over W2: обработка с нуля; дубль возможен,<br/>если A успел mark+commit до revoke
```

Свойства eager-ребаланса (важно для эксплуатации):

- **stop-the-world**: на время rebalance (до `Rebalance.Timeout`)
  ни один consumer не получает сообщения;
- ин-флет LLM-запросы **не теряются, но и не завершаются** —
  работа прерывается на середине (sessionCtx), повтор — с нуля;
- окно дубля: message помечен, но не закоммичен (≤1s авто-коммита)
  в момент revoke → новый owner обработает повторно.

## 5. Гарантии доставки по звеньям

```mermaid
flowchart LR
    C[HTTP client] -->|Idempotency-Key| G[gateway]
    G -->|acks=all idempotent| K1[(llm.requests)]
    K1 -->|mark after process| W[worker]
    W -->|provider + retries| P[LLM provider]
    W -->|acks=all, key=request_id| K2[(llm.events)]
    K2 -->|mark after apply| G2[gateway event consumer]
    G2 -->|watermark по sequence| J[jobs store]
    G2 -->|lastSent по sequence| S[SSE client]
    G2 -->|replay: last по sequence| S
```

| Звено | Гарантия | Механизм |
|---|---|---|
| client→gateway | at-most-once + дедуп HTTP-ретраев | in-memory Idempotency-Key (TTL) |
| gateway→requests | at-least-once | acks=all, idempotent producer |
| requests→worker | at-least-once | mark после process; reconnect 2s |
| worker→events | at-least-once | acks=all; повторный проход = дубли seq |
| events→gateway | at-least-once + дедуп watermark | `jobs.Apply`: seq ≤ watermark → skip |
| gateway→SSE | exactly-once на уровне клиента | live-loop `lastSent`, replay `last` |

Итог: **end-to-end at-least-once с дедупликацией на приёме**;
потерь сообщений при rebalance/shutdown нет (mark только после
обработки, sessionCtx-прерывание без mark), дубли возможны и
нейтрализуются на границе gateway.

## 6. Окна дублей и их нейтрализация

| Окно | Почему возникает | Чем нейтрализуется |
|---|---|---|
| crash/restart между `MarkMessage` и авто-коммитом (≤1s) | offset не долетел до брокера | повторная обработка; watermark в jobs + lastSent в SSE |
| rebalance после mark, до commit | revoke с недокоммиченным offset'ом | то же |
| повторный проход worker'а (redelivery) | seqCounter стартует заново → дубли seq в топике | watermark `jobs.Apply` (AUD-43), replay `last` (AUD-43), live `lastSent` |
| retry attempt внутри process | seq продолжает расти между попытками | не дубль: seq монотонны |
| HTTP-ретрай клиента с тем же Idempotency-Key | in-memory map TTL | gateway возвращает существующий request_id |
| restart gateway | in-memory idem-карта и jobs store теряются | jobs store восстанавливается replay'ем из llm.events (durable log) |

**Известные дыры (см. рекомендации):**

- Idempotency-Key живёт только в памяти процесса: рестарт
  gateway обнуляет карту, ретрай клиента с тем же ключом после
  рестарта создаст второй request;
- `jobs.Events`-счётчик и `applyMetadata` раньше учитывали
  дубликаты — исправлено watermark'ом (AUD-43);
- replay до AUD-43 сравнивал seq с `after` (Last-Event-ID), а не
  с текущим `last`: дубликаты seq внутри топика проходили twice —
  исправлено.

## 7. Poison messages и отказы

- malformed request / пустой `request_id` → `handleInvalidRequest`:
  попытка опубликовать failed/DLQ и **разрешить mark** (иначе
  битое сообщение зацикливает consumer);
- malformed event в gateway → warn + `return nil` (mark, пропускаем);
- provider failure → retry с attempt/backoff до `maxRetry`
  (дефолт 3), затем terminal failed + опциональный DLQ;
- ошибка публикации terminal-события → offset не помечается →
  Kafka-retry всего сообщения;
- heartbeat-события держат job «живым», пока provider молчит.

## 8. Рекомендации по улучшению

1. **CooperativeSticky вместо RoundRobin (eager)** — инкрементальный
   ребаланс: отзываются только «освободившиеся» partitions,
   ин-флет работы на остальных partitions не прерывается. Цена:
   два rebalance-раунда на переход, риск stale-assignment в
   sarama при быстрых членах.
2. **Static membership** (`group.instance.id` + увеличенный
   `Session.Timeout`) — рестарт worker'а не триггерит rebalance
   вовсе (member возвращается в ту же session). Particularly
   полезно при `make stop/start` в проде.
3. **Синхронный `CommitOffsets` после terminal-события** request'а
   — сокращает окно дубля с ≤1s до нуля на границе commit'а; цена:
   +1 round-trip к брокеру на запрос.
4. **Persistent Idempotency-Key** (BoltDB/SQLite или Kafka-компакт
   топик) — закрывает дыру рестарта gateway; alternatively
   document'нуть ограничение и полагаться на watermark'ы.
5. **Transactional producer** для атомарной публикации
   «events + completed/failed» — сейчас это две отдельные
   публикации: crash между ними даёт terminal-событие без хвоста
   событий (видимо клиенту, видно replay'ю).
6. **HA-настройки брокера** (когда Kafka станет HA):
   `min.insync.replicas=2`, `replication=3`, отключить
   `unclean.leader.election.enable` — иначе acks=all не даёт
   durability при потере лидера partition.
7. **Метрики ребалансов и дублей**: счётчик `rebalance begin/end`
   (через `ConsumerGroupHandler.Setup/Cleanup` — сейчас no-op) и
   счётчик пропущенных watermark'ом событий; сейчас дубли видны
   только в debug-логах.
8. **`Setup/Cleanup` колбэки сейчас no-op**: в Cleanup уместен
   принудительный `session.CommitOffsets()` для помеченных
   offset'ов — дешёвое сокращение окна дубля при штатном revoke.
9. **Лимит на длину повторных проходов**: при хроническом
   redelivery (битый provider) seq-дубли растут линейно;
   watermark это скрывает, но топик пухнет — добавить retention
   bytes/limit для llm.events.
10. **Тесты на ребаланс с реальным брокером** (testcontainers):
    юнит-фейки не моделируют eager-rebalance и commit-гонки;
    сценарий: kill worker во время обработки → проверить, что
    сообщение обработано ровно один раз *на клиенте* (watermark).

## 9. Тесты, покрывающие поведение

- `internal/api/replay_dedup_test.go::TestReplayFromDeduplicatesDuplicateEvents` —
  дубликаты seq в топике выдаются клиенту один раз (AUD-43);
- `internal/jobs/manager_test.go::TestApplyDuplicateEventsWatermark` —
  повторная доставка не искажает Events/Sequence/Status (AUD-43);
- существующие replay-тесты: `TestJobEventsReplay`,
  `TestReplayFromWithLastEventID` — Last-Event-ID resume;
- `internal/kafka/producer_config_test.go` — конфиги producer/
  consumer (acks, idempotent, auto-commit, strategies);
- `internal/worker/worker_test.go` — retry/DLQ/poison-ветки process;
- live-проверка AUD-41/42: restart gateway/worker без потери
  offset'ов (consumer коммитит при возврате из Run).