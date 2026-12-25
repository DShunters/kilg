Ниже предлагаю оформить это как отдельную техническую документацию, которая одновременно объясняет **текущий Sarama consumer group**, его жизненный цикл и целевую архитектуру `llm.requests → LLM HTTP → llm.completed / llm.failed`.

Особенно важно: в текущей реализации есть несколько мест, которые для production-консьюмера лучше изменить — прежде всего обработка ошибок, `MarkMessage`, таймаут HTTP-запроса, graceful shutdown, DLQ и семантика commit offset.

# Kafka Consumer: архитектура, жизненный цикл и best practices

## 1. Назначение

Consumer предназначен для чтения запросов из Kafka-топика:

```text
llm.requests
```

с последующей обработкой каждого запроса через HTTP API LLM-провайдера:

```text
Kafka
  │
  │ llm.requests
  ▼
┌──────────────────────┐
│   LLM Kafka Consumer │
│                      │
│  1. Read message     │
│  2. Validate JSON    │
│  3. Call LLM HTTP    │
│  4. Process response │
└──────────┬───────────┘
           │
       ┌───┴────┐
       │        │
       ▼        ▼
llm.completed  llm.failed
```

На первом этапе предполагается простая модель обработки:

* запрос обрабатывается синхронно;
* LLM отвечает быстро;
* `stream=false`;
* модель не выполняет длительные reasoning/reasoning traces;
* один Kafka message соответствует одному LLM request;
* одновременно consumer обрабатывает ограниченное количество сообщений;
* после успешной обработки результат публикуется в `llm.completed`;
* при неисправимой ошибке сообщение может быть опубликовано в `llm.failed` или `llm.dlq`.

---

# 2. Kafka topology

Сейчас Kafka содержит следующие прикладные топики:

| Topic                  | Partitions | Назначение                   |
| ---------------------- | ---------: | ---------------------------- |
| `llm.requests`         |          3 | Входящие LLM-запросы         |
| `llm.completed`        |          3 | Успешно обработанные запросы |
| `llm.failed`           |          3 | Ошибки обработки             |
| `llm.dlq`              |          3 | Dead Letter Queue            |
| `llm.events`           |          3 | События системы              |
| `llm.gateway.selftest` |          1 | Self-test                    |
| `__consumer_offsets`   |         50 | Служебный topic Kafka        |

Основной pipeline:

```text
                  ┌──────────────────────┐
                  │      Producer        │
                  └──────────┬───────────┘
                             │
                             │
                             ▼
                     ┌──────────────┐
                     │ llm.requests │
                     │   P0 P1 P2   │
                     └───────┬──────┘
                             │
                    Consumer Group
                             │
             ┌───────────────┼───────────────┐
             │               │               │
             ▼               ▼               ▼
        Consumer-1      Consumer-2      Consumer-3
             │
             ▼
       HTTP LLM Provider
             │
       ┌─────┴─────┐
       │           │
       ▼           ▼
 llm.completed   llm.failed
                     │
                     ▼
                  llm.dlq
```

---

# 3. Почему используется Consumer Group

Consumer создаётся следующим образом:

```go
client, err := sarama.NewConsumerGroup(
    strings.Split(brokerAddress, ","),
    groupID,
    config,
)
```

Где:

```go
groupID = "consumer-group"
```

Consumer Group даёт Kafka возможность распределять partitions между экземплярами приложения.

Например:

```text
llm.requests

Partition 0 ──────── Consumer A
Partition 1 ──────── Consumer B
Partition 2 ──────── Consumer C
```

При наличии только одного экземпляра:

```text
P0 ─┐
P1 ─┼── Consumer A
P2 ─┘
```

При двух:

```text
P0 ───── Consumer A
P1 ───── Consumer A
P2 ───── Consumer B
```

При трёх:

```text
P0 ───── Consumer A
P1 ───── Consumer B
P2 ───── Consumer C
```

Это принципиально отличается от запуска трёх consumer'ов с разными `groupID`.

Если:

```text
consumer-a → group-a
consumer-b → group-b
consumer-c → group-c
```

то **каждая группа получит каждое сообщение**.

Если:

```text
consumer-a → group-llm
consumer-b → group-llm
consumer-c → group-llm
```

то сообщения будут распределяться между ними.

Для LLM worker'ов нужен именно второй вариант.

---

# 4. Текущая конфигурация Sarama

Создаётся стандартный конфиг:

```go
config := sarama.NewConfig()
```

Версия Kafka protocol:

```go
config.Version = sarama.V2_6_0_0
```

Это означает, что Sarama будет использовать Kafka protocol compatibility уровня 2.6.

Если Kafka broker поддерживает более новую версию, в production желательно явно выбрать версию, соответствующую broker'у.

---

# 5. Rebalance strategy

Используется:

```go
config.Consumer.Group.Rebalance.GroupStrategies =
    []sarama.BalanceStrategy{
        sarama.NewBalanceStrategyRoundRobin(),
    }
```

То есть:

```text
RoundRobin
```

Kafka распределяет partitions между consumer'ами группы.

Например:

```text
3 partitions
2 consumers
```

получится примерно:

```text
Consumer A:
    P0
    P2

Consumer B:
    P1
```

Для равномерного распределения это вполне подходящий вариант.

Но при более сложной topology следует отдельно рассматривать:

* RoundRobin;
* Range;
* Sticky;
* Cooperative Sticky, если поддерживается используемым стеком.

---

# 6. Начальная позиция чтения

Используется:

```go
config.Consumer.Offsets.Initial = sarama.OffsetOldest
```

Это означает:

> если для данного consumer group ещё нет сохранённого offset, начинать чтение с самого старого доступного сообщения.

Это **не означает**, что consumer каждый раз читает topic с начала.

Например:

```text
P0:

offset
  100
  101
  102
  103
  104
```

Если consumer group уже обработала:

```text
offset 103
```

при рестарте она продолжит примерно с:

```text
104
```

`OffsetOldest` применяется, когда committed offset отсутствует.

---

# 7. Структура Consumer

Текущий объект:

```go
type Consumer struct {
    ready chan bool
    id    string
}
```

### `id`

Используется исключительно для идентификации consumer в логах:

```text
[consumer-1] message received...
```

### `ready`

Канал используется для уведомления основного goroutine:

```text
Consumer Group session successfully started
```

В `Setup`:

```go
close(c.ready)
```

После этого:

```go
<-consumer.ready
```

разблокируется.

Таким образом:

```text
main goroutine
      │
      │ waiting
      ▼
consumer.ready
      ▲
      │ close()
      │
Setup()
```

---

# 8. Жизненный цикл Consumer Group

Очень важно понимать, что:

```go
client.Consume(...)
```

не является простым:

```text
while message := read()
```

Consumer Group работает через **sessions**.

Упрощённо:

```text
Consume()
   │
   ▼
Join Group
   │
   ▼
Rebalance
   │
   ▼
Setup()
   │
   ▼
ConsumeClaim()
   │
   │ messages
   │
   ▼
Cleanup()
   │
   ▼
session finished
   │
   ▼
Consume() returns
   │
   ▼
Consume() снова вызывается
```

Это одна из самых важных особенностей Sarama Consumer Group.

---

# 9. Почему `Consume()` вызывается в цикле

Текущий код:

```go
for {
    err := client.Consume(
        ctx,
        strings.Split(topicName, ","),
        &consumer,
    )

    ...

    if ctx.Err() != nil {
        return
    }

    log.Printf("[%s] rebalancing", consumer.id)

    consumer.ready = make(chan bool)
}
```

Это сделано намеренно.

`Consume()` возвращает управление при завершении текущей consumer group session.

Например, при:

```text
rebalance
```

происходит:

```text
Consume()
   ↓
return
   ↓
Consume()
   ↓
новая session
```

Поэтому:

```go
for {}
```

не является лишним циклом.

---

# 10. Rebalance

Rebalance происходит, например, когда:

* запускается новый consumer;
* consumer умирает;
* consumer выходит из группы;
* изменяется количество partitions;
* Kafka инициирует перераспределение;
* consumer слишком долго не отвечает;
* меняется состояние consumer group.

Например:

```text
До:

P0 ─ Consumer A
P1 ─ Consumer A
P2 ─ Consumer B
```

Запустили Consumer C:

```text
Rebalance
```

После:

```text
P0 ─ Consumer A
P1 ─ Consumer B
P2 ─ Consumer C
```

Поэтому приложение должно быть готово к тому, что `ConsumeClaim()` завершится и будет запущен заново.

---

# 11. `Setup()`

Метод:

```go
func (c *Consumer) Setup(
    sarama.ConsumerGroupSession,
) error
```

вызывается перед обработкой claims.

Сейчас:

```go
func (c *Consumer) Setup(
    sarama.ConsumerGroupSession,
) error {

    close(c.ready)

    log.Printf("[%s] consumer ready", c.id)

    return nil
}
```

Он сообщает:

```text
consumer group session готова
```

После этого:

```go
<-consumer.ready
```

разблокируется.

### Важный нюанс

`Setup()` вызывается **не один раз за весь lifetime процесса**.

Он вызывается для каждой новой session после rebalance.

---

# 12. `Cleanup()`

```go
func (c *Consumer) Cleanup(
    sarama.ConsumerGroupSession,
) error {

    log.Printf("[%s] consumer cleanup", c.id)

    return nil
}
```

`Cleanup()` вызывается при завершении session.

Например:

```text
ConsumeClaim()
     ↓
session cancelled
     ↓
Cleanup()
     ↓
Consume() returns
```

Здесь можно освобождать session-specific ресурсы.

---

# 13. `ConsumeClaim()`

Это основной обработчик Kafka messages:

```go
func (c *Consumer) ConsumeClaim(
    session sarama.ConsumerGroupSession,
    claim sarama.ConsumerGroupClaim,
) error
```

`claim` представляет набор partitions, назначенных этому consumer.

Например:

```text
Consumer A

claim:
    partition 0
    partition 2
```

Внутри:

```go
claim.Messages()
```

возвращает канал:

```go
<-chan *sarama.ConsumerMessage
```

---

# 14. Почему нельзя просто сделать бесконечный цикл без `session.Context()`

Текущий код правильно содержит:

```go
case <-session.Context().Done():
    return nil
```

Это критически важно.

Правильный lifecycle:

```text
Kafka
  │
  ▼
session active
  │
  ▼
ConsumeClaim()
  │
  ├── message
  ├── message
  ├── message
  │
  ▼
rebalance
  │
  ▼
session.Context().Done()
  │
  ▼
return
```

Если `ConsumeClaim()` не завершится, Kafka не сможет корректно закончить старую session.

Именно поэтому долгие операции внутри `ConsumeClaim()` должны быть cancellable.

---

# 15. Обработка закрытия Messages channel

Есть:

```go
message, ok := <-claim.Messages()

if !ok {
    log.Printf("[%s] message channel was closed", c.id)
    return nil
}
```

Если:

```go
ok == false
```

значит канал сообщений закрыт.

Это означает завершение claim.

Нельзя продолжать читать из него.

---

# 16. Kafka message

`Sarama ConsumerMessage` содержит:

```go
message.Key
message.Value
message.Headers
message.Topic
message.Partition
message.Offset
message.Timestamp
```

Для вашего сообщения:

```text
Key:

06GCN415CJYTA6RCCW1RZJ9DY4
```

и:

```json
{
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "provider": "heavy",
  "model": "mock-model",
  "created_at": "2026-09-22T19:20:39.524814Z",
  "attempt": 0,
  "payload": {
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }
}
```

---

# 17. Kafka key и request_id

В вашем случае:

```text
Kafka Key
    =
request_id
```

Это хорошая схема.

Например:

```text
06GCN415CJYTA6RCCW1RZJ9DY4
```

используется одновременно как:

```text
Kafka key
request_id
correlation ID
```

Это позволяет связывать:

```text
llm.requests
      │
      │ request_id
      ▼
HTTP request
      │
      ▼
llm.completed
```

---

# 18. Партиционирование

Топик:

```text
llm.requests
```

имеет:

```text
3 partitions
```

Если producer использует `request_id` как key, Kafka обычно будет стабильно направлять одинаковый key в одну и ту же partition.

Например:

```text
request_id=A → P0
request_id=B → P2
request_id=C → P1
request_id=A → P0
```

Это может быть полезно, если для одного `request_id` появляется несколько связанных событий.

---

# 19. Главная семантика Kafka: at-least-once

Это критически важный момент.

Consumer должен проектироваться исходя из:

> сообщение может быть обработано больше одного раза.

Например:

```text
Kafka message offset 100
        │
        ▼
HTTP LLM
        │
        ▼
LLM успешно ответил
        │
        ▼
publish llm.completed
        │
        ▼
process crashed
        │
        ▼
offset 100 ещё не committed
        │
        ▼
Kafka redelivers offset 100
```

В результате:

```text
LLM будет вызван второй раз
```

Поэтому **exactly-once здесь автоматически не существует**.

---

# 20. `MarkMessage()`

Текущий код:

```go
session.MarkMessage(message, "")
```

сообщает Sarama:

> это сообщение успешно обработано, его offset можно считать обработанным.

Но здесь есть очень важный architectural issue.

Сейчас `MarkMessage()` вызывается сразу после получения:

```go
log.Printf(...)

session.MarkMessage(message, "")
```

То есть фактически:

```text
Kafka message
     │
     ▼
получили
     │
     ▼
MarkMessage()
     │
     ▼
сообщение считается обработанным
```

Для будущего LLM consumer это **неправильно**.

Нужно:

```text
Kafka message
     │
     ▼
validate
     │
     ▼
HTTP LLM
     │
     ▼
получили ответ
     │
     ▼
publish llm.completed
     │
     ▼
MarkMessage()
```

То есть offset нужно помечать только после успешного завершения бизнес-операции.

---

# 21. Правильная транзакционная граница

Для вашего сценария:

```text
Consume Kafka
      │
      ▼
Deserialize
      │
      ▼
Validate
      │
      ▼
Call LLM
      │
      ▼
Validate LLM response
      │
      ▼
Publish llm.completed
      │
      ▼
MarkMessage
```

`MarkMessage()` — последняя операция.

Но даже здесь есть важная проблема.

---

# 22. Проблема Kafka → HTTP → Kafka

Рассмотрим:

```text
Kafka request
      │
      ▼
HTTP LLM
      │
      ▼
LLM response
      │
      ▼
Kafka completed
```

Нельзя атомарно выполнить:

```text
HTTP request
+
Kafka produce
+
Kafka offset commit
```

одной транзакцией.

Поэтому возможны ситуации:

### Сценарий A

```text
HTTP success
Kafka completed success
offset commit success
```

Идеально.

### Сценарий B

```text
HTTP success
Kafka completed success
consumer crashed
offset commit НЕ произошёл
```

После рестарта:

```text
HTTP LLM вызывается снова
```

и появится второй `llm.completed`.

### Сценарий C

```text
HTTP success
consumer crashed
Kafka completed НЕ отправлен
offset НЕ committed
```

После restart:

```text
HTTP вызывается повторно
```

### Сценарий D

```text
HTTP timeout
```

При этом LLM **может на самом деле обработать запрос**.

Это особенно важно для production.

---

# 23. Поэтому request_id должен быть idempotency key

Ваш:

```json
"request_id": "06GCN415CJYTA6RCCW1RZJ9DY4"
```

идеально подходит для этого.

Нужно считать:

```text
request_id
```

уникальным идентификатором операции.

В идеальной архитектуре downstream consumer должен уметь сказать:

```text
request_id уже обработан
```

и не создавать второй результат.

Например:

```text
request_id = ABC

first processing:
    → LLM
    → completed ABC

duplicate:
    → detect ABC
    → don't create second result
```

---

# 24. Целевая структура сообщения

Я бы рекомендовал сохранить envelope:

```json
{
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "provider": "heavy",
  "model": "mock-model",
  "created_at": "2026-09-22T19:20:39.524814Z",
  "attempt": 0,
  "payload": {
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }
}
```

Consumer не должен просто передавать весь Kafka message в LLM.

Он должен преобразовывать:

```text
Kafka DTO
```

в:

```text
LLM HTTP request DTO
```

---

# 25. Разделение DTO

Например:

```text
Kafka request:

LLMRequest
├── request_id
├── provider
├── model
├── created_at
├── attempt
└── payload
    ├── model
    └── messages
```

HTTP request:

```text
ChatCompletionRequest
├── model
├── messages
├── temperature
├── max_tokens
└── stream
```

Это позволяет не связывать Kafka protocol с HTTP API provider.

---

# 26. Преобразование запроса

Из Kafka:

```json
{
  "provider": "heavy",
  "payload": {
    "model": "heavy",
    "messages": [...]
  }
}
```

создаётся HTTP request:

```json
{
  "model": "/models/models/gemma-2-2b/gemma-2-2b-it-Q8_0.gguf",
  "messages": [...],
  "temperature": 0.7,
  "max_tokens": 1024,
  "stream": false
}
```

Обратите внимание:

```text
Kafka model:
    heavy

HTTP model:
    /models/models/gemma-2-2b/gemma-2-2b-it-Q8_0.gguf
```

Это должно быть частью конфигурации provider'а, а не захардкожено в Kafka consumer.

---

# 27. Provider abstraction

Архитектурно лучше иметь:

```text
Kafka Consumer
      │
      ▼
Provider Router
      │
      ├── heavy
      ├── fast
      ├── openai
      └── ...
```

Например:

```go
type LLMProvider interface {
    Chat(
        ctx context.Context,
        request ChatRequest,
    ) (*ChatResponse, error)
}
```

Consumer не должен знать:

```text
curl
http://31.28.27.171:8081
Authorization: Bearer mpQ123
```

Он должен знать только:

```go
provider.Chat(ctx, request)
```

---

# 28. HTTP timeout

Для LLM обязательно нужен timeout.

Нельзя использовать:

```go
http.DefaultClient
```

без контроля timeout.

Минимум:

```go
client := &http.Client{
    Timeout: 2 * time.Minute,
}
```

Но лучше использовать `context.Context`:

```go
ctx, cancel := context.WithTimeout(
    session.Context(),
    2*time.Minute,
)
defer cancel()
```

Тогда при Kafka rebalance:

```text
session.Context()
       │
       ▼
HTTP request cancelled
```

а не:

```text
Kafka session закончилась
       │
       └── HTTP request ещё висит
```

---

# 29. Почему HTTP request должен использовать session context

Очень важная цепочка:

```text
Kafka session
      │
      ▼
session.Context()
      │
      ▼
LLM HTTP request
      │
      ▼
provider
```

Если Kafka инициировала rebalance:

```text
session.Context().Done()
```

срабатывает.

HTTP request должен получить cancellation.

Это позволяет быстро освободить consumer.

---

# 30. Не использовать `log.Fatal()` внутри consumer

В текущем коде:

```go
log.Fatalf(
    "[%s] failed to consume: %v",
    consumer.id,
    err,
)
```

Это допустимо для учебного примера, но опасно для production.

`log.Fatal()` делает:

```go
os.Exit(1)
```

То есть consumer самостоятельно убивает весь процесс.

Лучше:

```go
return err
```

и решение о restart принимает верхний уровень приложения / orchestrator.

---

# 31. Ошибки необходимо разделять

Для LLM consumer полезно разделять:

### 1. Kafka error

Например:

```text
broker unavailable
rebalance
network error
```

### 2. Serialization error

Например:

```text
invalid JSON
```

### 3. Validation error

Например:

```text
request_id missing
messages empty
provider unknown
```

### 4. HTTP transport error

Например:

```text
connection refused
timeout
DNS
```

### 5. HTTP application error

Например:

```text
400
401
404
429
500
503
```

### 6. Invalid LLM response

Например:

```text
HTTP 200
```

но body:

```json
{
    "unexpected": "format"
}
```

---

# 32. Не все ошибки требуют retry

Это очень важно.

Например:

```text
invalid JSON
```

retry бессмысленен.

Так же:

```text
unknown provider
```

retry бессмысленен.

И:

```text
invalid request
```

retry бессмысленен.

Такие сообщения лучше направлять:

```text
llm.failed
```

или:

```text
llm.dlq
```

---

# 33. Какие ошибки retryable

Например:

```text
connection refused
timeout
502
503
429
temporary Kafka error
```

могут быть временными.

Для них имеет смысл:

```text
retry
```

Но retry должен быть ограниченным.

Например:

```text
attempt = 0
attempt = 1
attempt = 2
attempt = 3
```

после чего:

```text
llm.dlq
```

---

# 34. `attempt`

Ваш формат уже содержит:

```json
"attempt": 0
```

Это очень хорошее решение.

Можно использовать:

```text
attempt < max_attempts
```

например:

```text
max_attempts = 3
```

Pipeline:

```text
attempt 0
    │
    ├── success → completed
    │
    └── transient error
             │
             ▼
         attempt 1
             │
             ├── success
             │
             └── error
                  │
                  ▼
              attempt 2
                  │
                  └── error
                       │
                       ▼
                      DLQ
```

---

# 35. Retry внутри `ConsumeClaim()` — осторожно

Наивный вариант:

```go
for attempt := 0; attempt < 3; attempt++ {
    callLLM()
}
```

может заблокировать partition.

Например:

```text
P0
 │
 ├── request A
 │      │
 │      ├── timeout 60s
 │      ├── timeout 60s
 │      └── timeout 60s
 │
 └── request B
```

`request B` не будет обработан, пока A полностью не закончится.

На текущем этапе это может быть приемлемо, поскольку вы специально рассматриваете **быструю модель**.

Но это важное ограничение архитектуры.

---

# 36. Простая модель обработки сейчас

Для текущего MVP я бы использовал:

```text
1 Kafka message
       │
       ▼
1 HTTP request
       │
       ▼
1 HTTP response
       │
       ▼
1 Kafka result
```

То есть:

```text
ConsumeClaim
    │
    ├── receive
    ├── validate
    ├── call provider
    ├── publish result
    └── mark offset
```

Без сложного worker pool.

Это значительно проще для первого рабочего варианта.

---

# 37. Результат в `llm.completed`

Предлагаю не отправлять в `llm.completed` просто:

```json
{
    "answer": "..."
}
```

Лучше сохранить envelope.

Например:

```json
{
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "provider": "heavy",
  "model": "mock-model",
  "attempt": 0,
  "completed_at": "2026-09-22T19:20:42.123Z",
  "response": {
    "id": "chatcmpl-...",
    "model": "/models/models/gemma-2-2b/gemma-2-2b-it-Q8_0.gguf",
    "choices": [
      {
        "index": 0,
        "message": {
          "role": "assistant",
          "content": "..."
        },
        "finish_reason": "stop"
      }
    ]
  }
}
```

Так downstream сервис получает не только текст, но и metadata.

---

# 38. Что должно быть в `llm.failed`

Например:

```json
{
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "provider": "heavy",
  "attempt": 3,
  "failed_at": "2026-09-22T19:25:00.123Z",
  "error": {
    "type": "provider_timeout",
    "message": "LLM provider request timeout",
    "retryable": true
  }
}
```

Это позволяет downstream сервису понять причину.

---

# 39. `llm.dlq`

DLQ предназначен не просто для "любых ошибок".

Его задача:

> сохранить сообщение, которое система не смогла обработать автоматически.

Например:

```text
invalid JSON
unknown provider
max retries exceeded
invalid provider response
```

При этом в DLQ желательно сохранять оригинальный payload.

---

# 40. DLQ должна быть диагностируемой

Хороший DLQ message:

```json
{
  "request_id": "...",
  "original_topic": "llm.requests",
  "original_partition": 2,
  "original_offset": 1842,
  "attempt": 3,
  "failed_at": "...",
  "error_type": "provider_timeout",
  "error_message": "...",
  "original_message": {
    ...
  }
}
```

Это сильно упрощает расследование проблем.

---

# 41. Headers

Сейчас:

```text
Headers: {}
```

Но Kafka headers полезны.

Например:

```text
x-request-id
trace-id
correlation-id
content-type
producer
schema-version
```

Можно иметь:

```text
trace-id: 01J...
schema-version: 1
```

Это особенно полезно при дальнейшем переходе к distributed tracing.

---

# 42. Schema version

Я бы добавил:

```text
schema_version
```

например:

```json
{
  "schema_version": 1,
  "request_id": "...",
  ...
}
```

Потому что через некоторое время формат может измениться.

Например:

```text
v1:
payload.messages

v2:
payload.input
```

Consumer сможет поддерживать несколько версий.

---

# 43. Валидация Kafka message

До HTTP request:

```text
JSON decode
     │
     ▼
schema validation
     │
     ▼
business validation
```

Минимально проверить:

```text
request_id != ""
provider != ""
payload.messages != empty
```

Также:

```text
created_at valid
attempt >= 0
```

И желательно ограничить:

```text
max messages
max message size
max content length
```

---

# 44. Защита от слишком большого запроса

Kafka message может содержать огромный payload.

Например:

```text
messages:
    100 MB
```

Это может привести к:

* огромному RAM consumption;
* длинному HTTP request;
* OOM;
* блокировке partition.

Поэтому должен существовать лимит.

Например:

```text
max Kafka message
max prompt size
max number of messages
max individual content size
```

---

# 45. Authorization для LLM

Сейчас:

```text
Authorization: Bearer mpQ123
```

Не следует хранить:

```go
const token = "mpQ123"
```

в исходном коде.

Лучше:

```text
LLM_API_URL
LLM_API_TOKEN
LLM_MODEL
LLM_TIMEOUT
```

через environment/config.

Например:

```text
LLM_API_URL=http://31.28.27.171:8081
LLM_API_TOKEN=...
LLM_MODEL=/models/...
```

---

# 46. Не логировать Authorization

Нельзя писать:

```text
POST /v1/chat/completions
Authorization: Bearer mpQ123
```

в обычные application logs.

Также нежелательно логировать полный prompt и полный response без необходимости.

Потому что там могут находиться пользовательские данные.

---

# 47. Логирование

Для каждого запроса желательно иметь:

```text
request_id
topic
partition
offset
provider
attempt
duration
result
```

Например:

```text
request_id=06GC...
topic=llm.requests
partition=1
offset=1024
provider=heavy
attempt=0
duration=842ms
status=completed
```

Это гораздо полезнее, чем:

```text
message received
```

---

# 48. Метрики

Минимальный набор:

```text
llm_consumer_messages_total
llm_consumer_success_total
llm_consumer_failed_total
llm_consumer_retry_total
llm_consumer_dlq_total
```

Latency:

```text
llm_provider_request_duration_seconds
```

Kafka:

```text
llm_consumer_processing_duration_seconds
```

И желательно:

```text
llm_consumer_inflight
```

---

# 49. Kafka lag

Одна из главных метрик:

```text
consumer lag
```

Например:

```text
latest offset = 10000
consumer offset = 9700

lag = 300
```

Если LLM отвечает медленно:

```text
lag ↑
```

Это первый индикатор того, что consumer не успевает обрабатывать входящий поток.

---

# 50. Три partitions — естественный предел параллельного consumer group

У `llm.requests`:

```text
3 partitions
```

Максимально три consumer instance могут одновременно получить по partition:

```text
Consumer A → P0
Consumer B → P1
Consumer C → P2
```

Четвёртый:

```text
Consumer D → idle
```

пока partitions остаётся три.

Но внутри одного consumer можно сделать worker pool — это уже другая архитектура.

---

# 51. Важный нюанс с порядком

Kafka гарантирует порядок **внутри одной partition**.

Например:

```text
P0:

A
B
C
D
```

будут прочитаны:

```text
A → B → C → D
```

Но между partitions:

```text
P0: A B C
P1: X Y Z
```

глобального порядка нет.

Поэтому нельзя рассчитывать:

```text
A всегда раньше X
```

---

# 52. Если нужен порядок одного request

Использование:

```text
request_id → Kafka key
```

полезно именно поэтому.

Все сообщения одного ключа попадают в одну partition.

Но для текущего pipeline каждый `request_id` фактически уникален, поэтому это прежде всего correlation/idempotency mechanism.

---

# 53. Graceful shutdown

Текущий код уже делает правильную базовую вещь:

```go
signal.Notify(
    sigterm,
    syscall.SIGINT,
    syscall.SIGTERM,
)
```

после чего:

```go
cancel()
```

и:

```go
wg.Wait()
```

Это правильная последовательность:

```text
SIGTERM
   │
   ▼
cancel context
   │
   ▼
ConsumeClaim returns
   │
   ▼
Cleanup
   │
   ▼
Consume returns
   │
   ▼
wg.Wait
   │
   ▼
client.Close
```

---

# 54. Но shutdown должен учитывать HTTP request

Для будущего LLM consumer это особенно важно.

Если:

```text
HTTP request → 20 seconds
```

и приходит:

```text
SIGTERM
```

нужно:

```text
SIGTERM
  ↓
cancel context
  ↓
HTTP request cancelled
  ↓
ConsumeClaim returns
  ↓
consumer stops
```

Иначе Kubernetes/systemd может просто убить процесс.

---

# 55. Что происходит при rebalance во время LLM request

Это один из главных подводных камней.

Например:

```text
message A
   │
   ▼
LLM request
   │
   │ 30 seconds
   │
   ├───────────────┐
                   │
              Kafka rebalance
                   │
                   ▼
          session.Context().Done()
```

Если HTTP использует session context:

```text
HTTP request CANCELLED
```

После этого:

```text
ConsumeClaim → return
```

Kafka перераспределяет partition.

Но тут появляется сложная семантика:

**LLM мог уже обработать запрос, несмотря на cancellation HTTP-клиента.**

Поэтому повторная обработка возможна.

И снова возвращаемся к:

```text
request_id + idempotency
```

---

# 56. Текущий consumer и целевой consumer отличаются

Текущий:

```text
Kafka
 ↓
log
 ↓
MarkMessage
```

Целевой:

```text
Kafka
 ↓
decode
 ↓
validate
 ↓
provider selection
 ↓
HTTP LLM
 ↓
validate response
 ↓
Kafka completed
 ↓
MarkMessage
```

Это принципиальная разница.

---

# 57. Целевая архитектура

Для вашего MVP я бы разделил систему следующим образом:

```text
                    Kafka
                      │
                      ▼
              ┌───────────────┐
              │ llm.requests  │
              └───────┬───────┘
                      │
                      ▼
             ┌──────────────────┐
             │ Kafka Consumer   │
             │                  │
             │ Decode           │
             │ Validate         │
             │ Correlation      │
             └────────┬─────────┘
                      │
                      ▼
             ┌──────────────────┐
             │ Provider Router  │
             └────────┬─────────┘
                      │
                      ▼
             ┌──────────────────┐
             │ Heavy Provider   │
             │ HTTP Client      │
             └────────┬─────────┘
                      │
                      ▼
              OpenAI-compatible
                   API
                      │
                      ▼
              llama.cpp server
                      │
                      ▼
             ┌──────────────────┐
             │ ChatCompletion   │
             └────────┬─────────┘
                      │
                      ▼
                Kafka Producer
                 │          │
                 ▼          ▼
          llm.completed   llm.failed
```

---

# 58. Ответ LLM

Ваш provider возвращает OpenAI-compatible response:

```json
{
  "id": "chatcmpl-...",
  "object": "chat.completion",
  "created": 1758560000,
  "model": "...",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "..."
      },
      "finish_reason": "stop"
    }
  ]
}
```

Consumer должен извлечь:

```text
choices[0].message.content
```

но желательно сохранить также metadata.

---

# 59. Почему не стоит сразу передавать только `content`

Если сделать:

```json
{
    "request_id": "...",
    "answer": "..."
}
```

теряется:

```text
model
finish_reason
usage
provider response id
created
```

Для MVP это допустимо, но envelope лучше проектировать сразу.

---

# 60. `llm.completed` — событие, а не RPC response

Важно концептуально:

```text
llm.requests
```

не должен восприниматься как:

```text
HTTP request
```

а:

```text
command/event
```

Consumer:

```text
получил команду обработать LLM request
```

Producer:

```text
опубликовал результат
```

Другой сервис независимо подписывается:

```text
llm.completed
```

---

# 61. Почему нельзя ждать response через Kafka consumer

Не следует делать:

```text
request
 ↓
Kafka
 ↓
consumer
 ↓
LLM
 ↓
wait for another service
```

Ваша схема должна быть асинхронной:

```text
Producer
   │
   ▼
llm.requests
   │
   ▼
LLM Worker
   │
   ▼
llm.completed
   │
   ▼
Result Consumer
```

---

# 62. Idempotency на `llm.completed`

Нужно учитывать:

```text
same request_id
```

может попасть туда дважды.

Downstream сервис должен уметь обработать:

```text
completed ABC
completed ABC
```

без двойного эффекта.

Например, база:

```text
PRIMARY KEY(request_id)
```

и:

```sql
INSERT ...
ON CONFLICT (request_id) DO NOTHING;
```

---

# 63. Kafka producer для результата

Consumer должен иметь собственный producer.

Например концептуально:

```go
type ResultProducer interface {
    PublishCompleted(
        ctx context.Context,
        result CompletedResult,
    ) error

    PublishFailed(
        ctx context.Context,
        result FailedResult,
    ) error
}
```

Это лучше, чем непосредственно использовать Sarama producer внутри бизнес-кода.

---

# 64. Разделение ответственности

Хорошая структура:

```text
cmd/
    consumer/
        main.go

internal/
    kafka/
        consumer.go
        producer.go

    domain/
        request.go
        result.go

    provider/
        provider.go
        openai.go

    service/
        processor.go

    config/
        config.go
```

Логика:

```text
Kafka Consumer
     │
     ▼
Processor
     │
     ▼
Provider
     │
     ▼
Result
     │
     ▼
Kafka Producer
```

---

# 65. Consumer не должен знать про конкретный HTTP endpoint

Плохо:

```go
http.Post(
    "http://31.28.27.171:8081/v1/chat/completions",
    ...
)
```

в `ConsumeClaim()`.

Лучше:

```go
result, err := processor.Process(
    session.Context(),
    request,
)
```

А уже:

```text
processor
    ↓
provider
    ↓
HTTP client
```

знает endpoint.

---

# 66. Конфигурация

Минимально:

```yaml
kafka:
  brokers:
    - "31.28.27.171:9092"

  group_id: "llm-heavy-worker"

  request_topic: "llm.requests"

  completed_topic: "llm.completed"

  failed_topic: "llm.failed"

  dlq_topic: "llm.dlq"

llm:
  endpoint: "http://31.28.27.171:8081"
  token: "${LLM_API_TOKEN}"

  model: "/models/models/gemma-2-2b/gemma-2-2b-it-Q8_0.gguf"

  timeout: 2m

  temperature: 0.7
  max_tokens: 1024
```

---

# 67. Broker address

В предоставленной информации есть важная деталь:

```text
bootstrap:

31.28.27.171:9092
```

но metadata сообщает:

```text
broker 1 at 31.28.27.171:9093
```

Это означает, что:

```text
9092
```

используется как bootstrap endpoint, а Kafka затем сообщает клиенту broker:

```text
31.28.27.171:9093
```

Это **обязательно нужно проверить** с точки зрения `advertised.listeners`.

Если consumer подключается к `9092`, получает metadata, а затем не может подключиться к:

```text
31.28.27.171:9093
```

он будет получать сетевые ошибки.

Для Kafka это классическая проблема.

---

# 68. Проверка connectivity

На машине, где будет запущен consumer, должны работать оба этапа:

```text
TCP → 31.28.27.171:9092
```

и после metadata:

```text
TCP → 31.28.27.171:9093
```

Проверять необходимо именно с той машины/container/network namespace, где будет работать consumer.

---

# 69. Особенность Kafka в Kubernetes

Если consumer будет в Kubernetes, адрес:

```text
31.28.27.171
```

должен быть доступен из Pod network.

Кроме того, Kafka broker должен рекламировать адрес, доступный именно Pod'у.

То есть:

```text
advertised.listeners
```

должен быть корректно настроен.

---

# 70. Первый MVP pipeline

С учётом вашего требования — **быстрая модель без reasoning** — я бы не усложнял систему worker pool'ами и очередями.

MVP:

```text
                    llm.requests
                          │
                          ▼
                  ┌───────────────┐
                  │ Kafka Consumer│
                  └───────┬───────┘
                          │
                          ▼
                    JSON decode
                          │
                          ▼
                       validate
                          │
                          ▼
                    provider.Chat()
                          │
                          ▼
                  HTTP /v1/chat/completions
                          │
                          ▼
                       response
                          │
                    ┌─────┴─────┐
                    │           │
                  success      error
                    │           │
                    ▼           ▼
             llm.completed  llm.failed
                    │
                    ▼
              MarkMessage()
```

---

# 71. Самая важная последовательность

Для успешного сообщения:

```text
1. Read Kafka message
2. Deserialize JSON
3. Validate request
4. Resolve provider
5. Build HTTP request
6. Send HTTP request
7. Validate HTTP status
8. Decode LLM response
9. Build completed event
10. Publish llm.completed
11. MarkMessage
```

Нельзя делать:

```text
Read
 ↓
MarkMessage
 ↓
HTTP
```

---

# 72. Семантика `llm.failed`

Если ошибка считается окончательной:

```text
Read
 ↓
Validate
 ↓
failed
 ↓
publish llm.failed
 ↓
MarkMessage
```

То есть сообщение считается обработанным **после того, как информация об ошибке надёжно опубликована**.

---

# 73. Семантика DLQ

Для неисправимого сообщения:

```text
Read
 ↓
Detect permanent failure
 ↓
Publish DLQ
 ↓
MarkMessage
```

Если публикация DLQ не удалась:

```text
НЕ MarkMessage
```

Иначе сообщение потеряется.

---

# 74. Самая опасная ошибка

Нельзя делать:

```go
session.MarkMessage(message, "")

err := process(message)
```

Потому что:

```text
process() failed
```

а Kafka уже считает сообщение обработанным.

Результат:

```text
message lost
```

---

# 75. Что делать с HTTP 429

`429 Too Many Requests` обычно имеет смысл считать:

```text
retryable
```

и учитывать:

```text
Retry-After
```

если provider его возвращает.

Но retry должен быть ограниченным.

---

# 76. Что делать с HTTP 400

Например:

```text
400 Bad Request
```

обычно:

```text
non-retryable
```

Причина может быть:

```text
invalid model
invalid messages
invalid parameter
```

В таком случае:

```text
llm.failed / DLQ
```

а не бесконечный retry.

---

# 77. Что делать с HTTP 401

```text
401 Unauthorized
```

скорее всего configuration problem:

```text
invalid token
```

Повторять один и тот же запрос бессмысленно.

Это должна быть отдельная operational alert.

---

# 78. Что делать с HTTP 500/502/503

Такие ошибки потенциально retryable:

```text
500
502
503
504
```

Но:

```text
max attempts
+
backoff
```

обязательны.

---

# 79. Exponential backoff

Например:

```text
attempt 0 → immediate
attempt 1 → 500ms
attempt 2 → 1s
attempt 3 → 2s
```

с jitter:

```text
delay = exponential + random jitter
```

чтобы несколько consumer'ов не ударили provider одновременно.

---

# 80. Но для первого MVP retry можно не реализовывать

Поскольку сейчас задача:

```text
быстрая модель
простая схема
```

можно сделать:

```text
HTTP error
    ↓
llm.failed
```

а retry реализовать следующим этапом.

Это позволит сначала проверить весь pipeline:

```text
Kafka → LLM → Kafka
```

---

# 81. Что я считаю правильным первым production-like MVP

### Kafka

```text
broker:
31.28.27.171:9092

group:
llm-heavy-worker

input:
llm.requests

success:
llm.completed

error:
llm.failed

dead letter:
llm.dlq
```

### Processing

```text
concurrency = 1 per partition
```

### HTTP

```text
stream = false
timeout = configurable
Authorization = environment/secret
```

### Offset

```text
MarkMessage only after result published
```

### Error handling

```text
4xx → failed
5xx → failed initially
timeout → failed initially
invalid JSON → DLQ
```

А retry добавить после получения базовой telemetry.

---

# 82. Что будет при нескольких worker'ах

Например:

```text
llm-heavy-worker-1
llm-heavy-worker-2
llm-heavy-worker-3
```

в одной группе:

```text
group_id = llm-heavy-worker
```

Kafka распределит:

```text
P0 → worker-1
P1 → worker-2
P2 → worker-3
```

Если worker-2 падает:

```text
P1
 ↓
rebalance
 ↓
worker-1 / worker-3
```

получат его partition.

---

# 83. Не создавать group ID из consumer ID

Например, плохо:

```text
consumer-1 → group=consumer-1
consumer-2 → group=consumer-2
```

Это превращает consumers в независимых subscribers.

Нужно:

```text
consumer-1 → group=llm-heavy-worker
consumer-2 → group=llm-heavy-worker
consumer-3 → group=llm-heavy-worker
```

---

# 84. Что означает `consumerID`

Ваш:

```bash
./consumer -id consumer-1
```

не должен определять Kafka identity.

Он может использоваться только как:

```text
instance ID
```

для логов/metrics.

Kafka сама управляет membership consumer group.

---

# 85. Потенциальная проблема текущего `ready`

В текущем коде:

```go
consumer.ready = make(chan bool)
```

после rebalance.

Это работает для демонстрационного примера, но для production я бы не строил lifecycle вокруг этого канала.

Лучше разделить:

```text
application startup readiness
```

и:

```text
Kafka session readiness
```

Например, через health/readiness state.

---

# 86. Readiness

Для production можно иметь:

```text
/health/live
/health/ready
```

`ready=true`, когда:

```text
Kafka connected
+
consumer group joined
+
assigned partitions
```

При rebalance readiness можно временно менять в зависимости от требований приложения.

---

# 87. Health checks

Для consumer обычно нужны:

### Liveness

```text
process alive
```

### Readiness

```text
Kafka session active
```

### Metrics

```text
lag
processing latency
errors
throughput
```

---

# 88. Не использовать `os.Signal` бесконечно

После:

```go
signal.Notify(sigterm, ...)
```

хорошая практика:

```go
defer signal.Stop(sigterm)
```

после shutdown.

---

# 89. Контекст приложения

Вместо:

```go
ctx, cancel := context.WithCancel(context.Background())
```

для production можно использовать:

```go
signal.NotifyContext(...)
```

например концептуально:

```go
ctx, stop := signal.NotifyContext(
    context.Background(),
    syscall.SIGINT,
    syscall.SIGTERM,
)
defer stop()
```

Тогда signal напрямую становится cancellation context.

---

# 90. Общая модель shutdown

Идеальная последовательность:

```text
SIGTERM
   │
   ▼
Cancel root context
   │
   ├───────────────┐
   │               │
   ▼               ▼
Kafka Consumer   HTTP calls
   │               │
   ▼               ▼
stop reading    cancel
   │               │
   └───────┬───────┘
           ▼
     finish cleanup
           │
           ▼
     close producer
           │
           ▼
     close consumer
           │
           ▼
         exit
```

---

# 91. Что особенно важно для вашего LLM worker

В отличие от обычного Kafka consumer:

```text
Kafka message processing
```

теперь включает внешний network call:

```text
Kafka
  ↓
HTTP
  ↓
LLM
  ↓
HTTP
  ↓
Kafka
```

Поэтому processing latency может быть значительно больше Kafka polling latency.

Нельзя проектировать consumer так, будто обработка сообщения занимает:

```text
1-10ms
```

Даже если сейчас модель отвечает быстро.

---

# 92. Почему быстрый MVP всё равно нужно сразу сделать cancellation-safe

Сегодня:

```text
LLM = 500ms
```

завтра:

```text
LLM = 30s
```

послезавтра:

```text
LLM = 2min
```

Если context cancellation правильно встроен сейчас, архитектуру потом менять почти не придётся.

---

# 93. Основные подводные камни

### Критические

1. `MarkMessage()` до завершения обработки.
2. Отсутствие HTTP timeout.
3. HTTP request без `context`.
4. `log.Fatal()` внутри worker.
5. Потеря результата между Kafka produce и offset commit.
6. Дублирование LLM request.
7. Отсутствие idempotency по `request_id`.
8. Неправильный Kafka `advertised.listeners`.
9. Отсутствие DLQ.
10. Отсутствие retry policy.

### Средней важности

11. Огромные Kafka messages.
12. Логирование prompt/response.
13. Отсутствие metrics.
14. Отсутствие consumer lag monitoring.
15. Отсутствие schema version.
16. Отсутствие correlation ID.
17. Неправильное количество partitions.
18. Слишком большое количество concurrent HTTP requests.

---

# 94. Итоговая семантика обработки

Для успешного сообщения:

```text
                  Kafka
                    │
                    ▼
             read message
                    │
                    ▼
              deserialize
                    │
                    ▼
                validate
                    │
                    ▼
              provider.Chat
                    │
                    ▼
             HTTP response
                    │
                    ▼
             validate result
                    │
                    ▼
          publish llm.completed
                    │
                    ▼
             MarkMessage()
                    │
                    ▼
              next message
```

Для permanent error:

```text
Kafka
  │
  ▼
read
  │
  ▼
validate
  │
  ▼
permanent error
  │
  ▼
publish llm.failed / llm.dlq
  │
  ▼
MarkMessage()
```

Для transient error:

```text
Kafka
  │
  ▼
read
  │
  ▼
LLM
  │
  ▼
timeout / 503 / 429
  │
  ▼
retry policy
  │
  ├── success → completed
  │
  └── max attempts
          │
          ▼
         DLQ
          │
          ▼
      MarkMessage
```

---

# 95. Что предлагаю реализовать следующим этапом

С учётом того, что сейчас мы **специально не рассматриваем долгий reasoning и streaming**, я бы не усложнял проект worker pool'ом.

Целевой первый вариант:

```text
                    ┌─────────────────────┐
                    │     llm.requests    │
                    │       P0 P1 P2      │
                    └──────────┬──────────┘
                               │
                               ▼
                     ┌───────────────────┐
                     │  Kafka Consumer   │
                     │  Group            │
                     │                   │
                     │  Decode           │
                     │  Validate         │
                     └─────────┬─────────┘
                               │
                               ▼
                     ┌───────────────────┐
                     │ Provider Service  │
                     │                   │
                     │ provider=heavy    │
                     └─────────┬─────────┘
                               │
                               ▼
                     ┌───────────────────┐
                     │ HTTP Client       │
                     │                   │
                     │ /v1/chat/         │
                     │ completions       │
                     └─────────┬─────────┘
                               │
                               ▼
                         llama.cpp
                               │
                               ▼
                     ┌───────────────────┐
                     │ LLM response      │
                     └─────────┬─────────┘
                               │
                     ┌─────────┴─────────┐
                     │                   │
                     ▼                   ▼
              llm.completed          llm.failed
                     │
                     ▼
              MarkMessage()
```

При этом **главная гарантия MVP** должна быть не "exactly once", потому что такую гарантию через обычную связку Kafka → HTTP → Kafka получить нельзя, а:

> **at-least-once processing + idempotency по `request_id` + MarkMessage только после публикации результата.**

Это будет хорошей базой, на которую потом можно без архитектурного перелома добавить retries, DLQ, несколько provider'ов, worker pool, streaming и долгие reasoning-запросы.

