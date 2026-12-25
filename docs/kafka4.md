Да. По текущему коду я бы сделал рефакторинг именно вокруг **границы Kafka → Worker → LLM → Kafka**, не ломая существующий HTTP Gateway.

Сейчас есть две принципиальные проблемы:

1. `internal/kafka.Consumer` вызывает handler, но **в любом случае делает `MarkMessage()`**, даже если обработка сообщения завершилась ошибкой. Это может привести к потере задания. 
В текущем коде это прямо видно в `consumeOnce`: ошибка handler логируется, после чего сообщение всё равно маркируется обработанным. 
2. `worker.Run()` запускает обработку Kafka-сообщения в отдельной goroutine и **сразу возвращает `nil` consumer'у**. Значит Kafka считает сообщение обработанным ещё до завершения LLM и публикации результата. 

Для Kafka worker это особенно неприятно: при падении worker между `return nil` и фактической публикацией результата сообщение уже может иметь committed offset.
Кроме того, текущий worker реализован под streaming: он принудительно строит `stream=true`, пишет `raw_sse` события в `llm.events` и только потом `completed`.  
Для **текущего MVP**, который ты обозначил — быстрый ответ, `stream=false`, без reasoning — я предлагаю следующую схему:

```text
                         Kafka
                           │
                           │ llm.requests
                           ▼
                  ┌──────────────────┐
                  │      Worker      │
                  │                  │
                  │ consumer group   │
                  │ heavy-llm-worker │
                  └────────┬─────────┘
                           │
                           │ HTTP POST
                           │ stream=false
                           ▼
                  ┌──────────────────┐
                  │  Heavy LLM API   │
                  │  OpenAI-compatible│
                  └────────┬─────────┘
                           │
                           │ JSON
                           ▼
                  ┌──────────────────┐
                  │      Worker      │
                  └────────┬─────────┘
                           │
              ┌────────────┴─────────────┐
              │                          │
              ▼                          ▼
       llm.completed                 llm.events
       итоговый ответ              terminal event
              │                          │
              │                          ▼
              │                  ┌───────────────┐
              │                  │    Gateway    │
              │                  │ consumer group│
              │                  └───────┬───────┘
              │                          │
              └──────────────────────────┤
                                         ▼
                                  HTTP/SSE client
```

При этом **Gateway сейчас уже умеет получать ответ worker'а**, но через `llm.events`, а не напрямую через `llm.completed`: он запускает `RunEventConsumer`, читает `llm.events`, применяет событие к `jobs.Manager` и передаёт его в `Dispatcher`. 

То есть `llm.completed` сейчас является отдельным durable-result topic, а `llm.events` — каналом событий Gateway. Worker должен писать **оба**.

---

# 1. `internal/kafka/producer.go`

Главное изменение — контракт consumer.

Handler теперь получает `context.Context`, принадлежащий **конкретной Kafka session**, а offset помечается **только после успешного handler**.

```go
// Package kafka provides the Kafka producer/consumer abstraction used by
// the gateway and worker.
//
// Важный принцип этого пакета:
//
//   Kafka message -> handler -> успешное завершение обработки -> MarkMessage
//
// Мы НЕ считаем Kafka-сообщение обработанным в момент его чтения.
//
// Для worker это особенно важно:
//
//   1. прочитали llm.requests;
//   2. вызвали LLM;
//   3. записали llm.completed / llm.failed;
//   4. только после этого MarkMessage.
//
// Таким образом мы получаем at-least-once semantics.
//
// Возможный duplicate после crash/rebalance всё равно возможен:
//
//   LLM успешно ответил
//       |
//       +--> llm.completed записан
//       |
//       X worker умер до commit offset
//       |
//       +--> Kafka отдаст request повторно
//
// Поэтому request_id должен использоваться как correlation/idempotency key.
package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/IBM/sarama"
)

// EventProducer publishes records to Kafka.
type EventProducer interface {
	Publish(ctx context.Context, topic, key string, value []byte) error
	Close() error
}

// Record is a Kafka record exposed to application code.
//
// Мы намеренно не передаём sarama.ConsumerMessage наружу.
//
// Это позволяет остальному приложению не зависеть от конкретной Kafka
// библиотеки.
type Record struct {
	Topic     string
	Key       []byte
	Value     []byte
	Offset    int64
	Partition int32
}

// EventConsumer consumes records from a Kafka consumer group.
//
// Context, переданный handler'у, является session context конкретной
// ConsumerGroup session.
//
// Это критически важно:
//
// если Kafka начинает rebalance, session.Context() отменяется.
//
// Worker должен передать этот context дальше:
//
// Kafka session
//     -> worker handler
//         -> process()
//             -> HTTP request to LLM
//
// В результате rebalance может корректно отменить HTTP request.
type EventConsumer interface {
	Consume(
		ctx context.Context,
		handler func(context.Context, Record) error,
	) error

	Close() error
}

// Producer is a sarama-based async producer configured for durability.
type Producer struct {
	p sarama.AsyncProducer
}

// NewProducer builds a durable async producer.
func NewProducer(brokers []string) (*Producer, error) {
	return NewProducerWithRewrite(brokers, "")
}

// NewProducerWithRewrite builds a durable async producer with optional
// advertised-address rewrite.
func NewProducerWithRewrite(brokers []string, rewrite string) (*Producer, error) {
	cfg := sarama.NewConfig()

	// В текущем проекте Kafka используется с API уровня 2.4.
	cfg.Version = sarama.V2_4_0_0

	// Ждём подтверждение от всех ISR.
	//
	// Для replication=1 это фактически ACK единственной реплики,
	// но при дальнейшем увеличении replication semantics останется
	// правильной.
	cfg.Producer.RequiredAcks = sarama.WaitForAll

	// Retry публикации.
	cfg.Producer.Retry.Max = 10
	cfg.Producer.Retry.Backoff = 500 * time.Millisecond

	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	// Idempotent producer защищает от части producer-side duplicates.
	cfg.Producer.Idempotent = true

	cfg.Producer.Timeout = 30 * time.Second

	// Обязательное условие Sarama для idempotent producer.
	cfg.Net.MaxOpenRequests = 1

	cfg.Net.DialTimeout = 10 * time.Second
	cfg.Net.ReadTimeout = 30 * time.Second
	cfg.Net.WriteTimeout = 30 * time.Second

	applyRewrite(cfg, rewrite)

	p, err := sarama.NewAsyncProducer(brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: %w", err)
	}

	return &Producer{p: p}, nil
}

// Publish sends a record and waits until Sarama receives either:
//
//   - producer success;
//   - producer error;
//   - context cancellation.
//
// Поэтому для вызывающего кода:
//
//     Publish(...) == nil
//
// означает, что Kafka producer получил подтверждение успешной публикации.
//
// Именно после такого результата worker может считать результат durable.
func (p *Producer) Publish(
	ctx context.Context,
	topic string,
	key string,
	value []byte,
) error {
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(value),
	}

	// ВАЖНО:
	//
	// Не используем отдельную goroutine для Input().
	// AsyncProducer имеет собственный input channel.
	select {
	case p.p.Input() <- msg:
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case resp := <-p.p.Successes():
		_ = resp
		return nil

	case resp := <-p.p.Errors():
		return fmt.Errorf("kafka publish %s: %w", topic, resp.Err)

	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close flushes and stops the producer.
func (p *Producer) Close() error {
	return p.p.Close()
}

// Consumer is a Sarama-based consumer-group consumer for one topic.
type Consumer struct {
	brokers []string
	group   string
	topic   string
	start   string
	rewrite string
	log     *slog.Logger
}

// NewConsumer builds a consumer for one topic in a consumer group.
func NewConsumer(
	brokers []string,
	group string,
	topic string,
	start string,
) *Consumer {
	return &Consumer{
		brokers: brokers,
		group:   group,
		topic:   topic,
		start:   start,
		log:     slog.Default(),
	}
}

// SetRewrite sets advertised-address rewrite rules.
//
// Например:
//
// 31.28.27.171:9093=31.28.27.171:9092
//
// Kafka bootstrap может вернуть broker address :9093,
// хотя из контейнера доступен :9092.
func (c *Consumer) SetRewrite(spec string) {
	c.rewrite = spec
}

// Consume starts consuming records.
//
// Важный lifecycle:
//
//   Consume()
//      |
//      +--> Kafka ConsumerGroup session
//              |
//              +--> ConsumeClaim()
//                      |
//                      +--> handler(session.Context(), record)
//                              |
//                              +--> nil
//                                      |
//                                      +--> MarkMessage()
//
// Если handler вернул ошибку:
//
//     handler()
//         |
//         +--> error
//                 |
//                 +--> NO MarkMessage
//                 |
//                 +--> session завершается
//                 |
//                 +--> Kafka message будет доступен повторно
//
// Это сознательная at-least-once semantics.
func (c *Consumer) Consume(
	ctx context.Context,
	handler func(context.Context, Record) error,
) error {
	cfg := sarama.NewConfig()

	cfg.Version = sarama.V2_4_0_0

	// Initial offset применяется только если у consumer group
	// ещё нет committed offset.
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest

	if c.start == "earliest" {
		cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	}

	// Commit происходит асинхронно после MarkMessage.
	//
	// MarkMessage сам по себе не означает немедленный broker commit.
	// Это нормально: после crash сообщение может быть обработано повторно.
	cfg.Consumer.Offsets.AutoCommit.Enable = true
	cfg.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	// RoundRobin хорошо подходит для трёх partitions.
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}

	// Для worker очень важно не создавать большую очередь сообщений
	// внутри consumer.
	//
	// Мы хотим контролировать backpressure на уровне worker.
	cfg.ChannelBufferSize = 1

	// Время fetch.
	cfg.Consumer.MaxWaitTime = 500 * time.Millisecond

	// Это НЕ timeout LLM processing.
	//
	// Worker может обрабатывать сообщение дольше этого значения.
	// Здесь только ограничивается время, в течение которого Sarama
	// считает нормальным отсутствие передачи сообщений из broker
	// в application channel.
	cfg.Consumer.MaxProcessingTime = 1 * time.Second

	// Обязательно оставляем heartbeat отдельно от application processing.
	cfg.Consumer.Group.Session.Timeout = 30 * time.Second
	cfg.Consumer.Group.Heartbeat.Interval = 10 * time.Second

	// Rebalance должен завершаться быстро.
	//
	// Для текущего MVP LLM отвечает быстро, поэтому стандартного
	// значения достаточно.
	cfg.Consumer.Group.Rebalance.Timeout = 60 * time.Second

	applyRewrite(cfg, c.rewrite)

	client, err := sarama.NewConsumerGroup(
		c.brokers,
		c.group,
		cfg,
	)
	if err != nil {
		return fmt.Errorf("kafka consumer group: %w", err)
	}

	defer func() {
		if err := client.Close(); err != nil {
			c.log.Error(
				"kafka consumer group close failed",
				"err",
				err,
			)
		}
	}()

	for ctx.Err() == nil {
		err := c.consumeOnce(ctx, client, handler)

		if ctx.Err() != nil {
			return nil
		}

		if err == nil {
			// Sarama Consume может штатно завершить session из-за
			// rebalance. В этом случае сразу создаём новую session.
			continue
		}

		// Не делаем log.Fatal / os.Exit внутри consumer.
		//
		// Consumer должен уметь восстановиться самостоятельно.
		c.log.Error(
			"kafka consume session ended, reconnecting",
			"err",
			err,
		)

		timer := time.NewTimer(2 * time.Second)

		select {
		case <-ctx.Done():
			timer.Stop()
			return nil

		case <-timer.C:
		}
	}

	return nil
}

// consumeOnce runs one Sarama consumer-group session.
func (c *Consumer) consumeOnce(
	ctx context.Context,
	client sarama.ConsumerGroup,
	handler func(context.Context, Record) error,
) error {
	return client.Consume(
		ctx,
		[]string{c.topic},
		&sessionHandler{
			log: c.log,

			handler: func(
				session sarama.ConsumerGroupSession,
				msg *sarama.ConsumerMessage,
			) error {
				rec := Record{
					Topic:     msg.Topic,
					Key:       msg.Key,
					Value:     msg.Value,
					Offset:    msg.Offset,
					Partition: msg.Partition,
				}

				// Используем session.Context(), а не родительский ctx.
				//
				// Это принципиально:
				//
				// parent ctx:
				//     worker process жив
				//
				// session ctx:
				//     worker всё ещё владеет конкретной partition.
				//
				// Если partition ушла при rebalance, session.Context()
				// будет отменён.
				if err := handler(session.Context(), rec); err != nil {
					c.log.Error(
						"message processing failed; offset will NOT be marked",
						"topic", msg.Topic,
						"partition", msg.Partition,
						"offset", msg.Offset,
						"err", err,
					)

					return err
				}

				// КРИТИЧЕСКОЕ МЕСТО.
				//
				// Message считается успешно обработанным только после
				// того, как handler вернул nil.
				//
				// Для worker это означает:
				//
				// HTTP LLM -> completed -> Kafka ACK -> MarkMessage.
				session.MarkMessage(msg, "")

				return nil
			},
		},
	)
}

type sessionHandler struct {
	log     *slog.Logger
	handler func(
		sarama.ConsumerGroupSession,
		*sarama.ConsumerMessage,
	) error
}

func (h *sessionHandler) Setup(
	sarama.ConsumerGroupSession,
) error {
	return nil
}

func (h *sessionHandler) Cleanup(
	sarama.ConsumerGroupSession,
) error {
	return nil
}

// ConsumeClaim must remain synchronous.
//
// Sarama itself invokes ConsumeClaim in a goroutine for each partition.
// Поэтому создавать ещё одну goroutine для каждого message здесь НЕ нужно.
//
// Если вынести обработку сообщения в goroutine:
//
//     go handler(msg)
//     return nil
//
// Sarama сможет завершить session/rebalance и commit offsets,
// пока goroutine ещё работает.
//
// Именно это было проблемой предыдущей реализации worker.
func (h *sessionHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for {
		select {
		case <-session.Context().Done():
			// При rebalance/shutdown прекращаем работу текущей claim.
			return nil

		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			if err := h.handler(session, msg); err != nil {
				// Не MarkMessage.
				//
				// Возвращаем ошибку, чтобы Consume session завершилась.
				// Следующая session получит непрокоммиченный message.
				return err
			}
		}
	}
}

// Close is intentionally a no-op.
//
// Sarama consumer group создаёт client внутри Consume() и закрывает
// его после завершения Consume().
func (c *Consumer) Close() error {
	return nil
}
```

Семантика `MarkMessage` здесь соответствует Sarama: отметка offset не обязательно немедленно попадает в Kafka, поэтому повторная обработка после crash всё равно возможна и обработка должна быть идемпотентной. ([GitHub][1])

---

# 2. `internal/providers/openai_client.go`

В существующий OpenAI-compatible client нужно добавить **non-streaming** метод.

Существующий `buildBody()` принудительно устанавливает `"stream": true`.  Поэтому нельзя просто использовать существующий `Complete()`.

Добавь/замени следующие части в `internal/providers/openai_client.go`.

```go
// buildBody constructs the upstream streaming request body.
//
// Важно:
//
// Эта функция исторически используется streaming provider'ом,
// поэтому stream здесь всегда true.
func buildBody(req *ChatRequest) ([]byte, error) {
	return buildBodyWithStream(req, true)
}

// buildNonStreamingBody constructs an OpenAI-compatible non-streaming
// request.
//
// Для текущего Worker MVP именно этот вариант используется:
//
//     "stream": false
//
// Мы берём оригинальный request из Extra, чтобы не потерять:
//
//   - temperature
//   - max_tokens
//   - top_p
//   - stop
//   - response_format
//   - provider-specific поля
//
// При этом model и stream контролируем сами.
func buildNonStreamingBody(req *ChatRequest) ([]byte, error) {
	return buildBodyWithStream(req, false)
}

// buildBodyWithStream is the common implementation for streaming and
// non-streaming OpenAI-compatible requests.
func buildBodyWithStream(
	req *ChatRequest,
	stream bool,
) ([]byte, error) {
	if len(req.Extra) > 0 {
		var obj map[string]json.RawMessage

		if err := json.Unmarshal(req.Extra, &obj); err == nil {
			model, err := json.Marshal(req.Model)
			if err != nil {
				return nil, err
			}

			streamValue, err := json.Marshal(stream)
			if err != nil {
				return nil, err
			}

			obj["model"] = model
			obj["stream"] = streamValue

			return json.Marshal(obj)
		}
	}

	// Fallback для случаев, когда Extra отсутствует.
	body := map[string]any{
		"model":    req.Model,
		"messages": req.Messages,
		"stream":   stream,
	}

	return json.Marshal(body)
}
```

А в тот же `OpenAIClient` добавь:

```go
// CompleteSync executes one non-streaming OpenAI-compatible completion.
//
// Это основной HTTP метод для текущего Worker MVP.
//
// Flow:
//
//     Kafka request
//          |
//          v
//     CompleteSync()
//          |
//          | POST /v1/chat/completions
//          | stream=false
//          v
//     JSON response
//          |
//          v
//     Worker -> llm.completed
//
// Метод НЕ использует SSE.
//
// Это важно, потому что текущий MVP сознательно не обрабатывает
// streaming/reasoning.
func (c *OpenAIClient) CompleteSync(
	ctx context.Context,
	req *ChatRequest,
) (*protocol.ChatResponse, error) {
	body, err := buildNonStreamingBody(req)
	if err != nil {
		return nil, fmt.Errorf("build provider request: %w", err)
	}

	// Общий timeout всей генерации.
	//
	// http.Client.Timeout намеренно не используется, поскольку тот
	// же OpenAIClient может использоваться streaming-провайдерами.
	genCtx, cancel := context.WithTimeout(
		ctx,
		c.cfg.GenerationTimeout,
	)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(
		genCtx,
		http.MethodPost,
		strings.TrimRight(c.cfg.BaseURL, "/")+"/chat/completions",
		bytes.NewReader(body),
	)
	if err != nil {
		return nil, fmt.Errorf("create provider request: %w", err)
	}

	httpReq.Header.Set(
		"Content-Type",
		"application/json",
	)

	httpReq.Header.Set(
		"Accept",
		"application/json",
	)

	if c.cfg.APIKey != "" {
		httpReq.Header.Set(
			"Authorization",
			"Bearer "+c.cfg.APIKey,
		)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		// Если Kafka session был отменён из-за rebalance,
		// http.Client вернёт context cancellation.
		return nil, fmt.Errorf("provider request: %w", err)
	}

	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(
			io.LimitReader(resp.Body, 4096),
		)

		err := fmt.Errorf(
			"provider status %d: %s",
			resp.StatusCode,
			strings.TrimSpace(string(msg)),
		)

		// 4xx — ошибка запроса, повторять бессмысленно.
		if resp.StatusCode >= 400 &&
			resp.StatusCode < 500 {
			err = fmt.Errorf(
				"%w: %v",
				ErrNonRetryable,
				err,
			)
		}

		return nil, err
	}

	var result protocol.ChatResponse

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf(
			"decode provider response: %w",
			err,
		)
	}

	if len(result.Choices) == 0 {
		return nil, fmt.Errorf(
			"provider response contains no choices",
		)
	}

	return &result, nil
}
```

Это соответствует OpenAI-compatible non-streaming response: результат содержит `choices[].message`, `finish_reason` и `usage`. ([OpenAI Developers][2])

---

# 3. `internal/providers/heavy/client.go`

Полный файл здесь можно оставить очень небольшим:

```go
// Package heavy implements the heavy LLM provider.
//
// Heavy provider используется worker'ом и отделён от HTTP Gateway.
//
// В текущем MVP worker использует non-streaming CompleteSync():
//
//     Kafka -> Worker -> Heavy -> HTTP -> JSON -> Worker -> Kafka
//
// Позже сюда можно вернуть streaming Complete(), reasoning,
// tool calls и т.д. — это не требуется для текущего этапа.
package heavy

import (
	"context"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// Client is the heavy LLM provider.
type Client struct {
	inner *providers.OpenAIClient
}

// New builds the heavy provider client.
func New(cfg config.Config) *Client {
	return &Client{
		inner: providers.NewOpenAIClient(
			providers.OpenAIConfig{
				BaseURL: cfg.HeavyBaseURL,
				Model:   cfg.HeavyModel,
				APIKey:  cfg.HeavyAPIKey,

				// TCP connect + TLS handshake.
				ConnectTimeout: 10 * time.Second,

				// В non-streaming режиме ждём HTTP response headers.
				HeaderTimeout: 60 * time.Second,

				// Оставляем для совместимости с текущим
				// OpenAIClient.
				IdleTimeout: cfg.HeavyIdle,

				// Максимальное время одной генерации.
				GenerationTimeout: cfg.HeavyTimeout,
			},
		),
	}
}

// Name implements providers.Provider.
func (c *Client) Name() string {
	return "heavy"
}

// Model implements providers.Provider.
func (c *Client) Model() string {
	return c.inner.Model()
}

// CompleteSync performs a non-streaming completion.
//
// Это основной метод worker'а текущего MVP.
func (c *Client) CompleteSync(
	ctx context.Context,
	req *providers.ChatRequest,
) (*protocol.ChatResponse, error) {
	return c.inner.CompleteSync(ctx, req)
}

// Complete оставляем для совместимости с существующим
// providers.Provider и Gateway.
//
// Gateway напрямую heavy worker не использует.
func (c *Client) Complete(
	ctx context.Context,
	req *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	return c.inner.Complete(ctx, req, events)
}
```

---

# 4. `internal/worker/worker.go`

Это главное изменение.

Здесь больше **нет ситуации**:

```text
Kafka message
    ↓
go process()
    ↓
return nil
    ↓
MarkMessage()
    ↓
process() ещё работает
```

Теперь:

```text
Kafka message
    ↓
process()
    ↓
HTTP LLM
    ↓
llm.completed
    ↓
llm.events completed
    ↓
return nil
    ↓
MarkMessage()
```

Полный файл:

```go
// Package worker implements the heavy LLM worker.
//
// Текущий MVP намеренно простой:
//
//     llm.requests
//          |
//          v
//     Kafka consumer
//          |
//          v
//     HTTP POST /chat/completions
//          |
//          | stream=false
//          v
//     JSON response
//          |
//          +----> llm.completed
//          |
//          +----> llm.events (terminal event для Gateway)
//          |
//          v
//     MarkMessage()
//
// В этой версии НЕТ:
//
//   - streaming;
//   - reasoning aggregation;
//   - raw SSE;
//   - heartbeat events;
//   - tool calls;
//   - сложной event choreography.
//
// Всё это можно вернуть следующим этапом.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/protocol"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// SyncProvider is the minimal interface required by this worker.
//
// Worker не должен знать, как именно устроен HTTP client.
//
// Ему достаточно:
//
//     CompleteSync(ctx, request) -> response
//
// Сейчас реализация — heavy.Client.
type SyncProvider interface {
	CompleteSync(
		context.Context,
		*providers.ChatRequest,
	) (*protocol.ChatResponse, error)
}

// Worker processes durable Kafka requests.
type Worker struct {
	producer kafka.EventProducer
	provider SyncProvider
	topics   kafka.Topics

	metrics *observability.Metrics
	log     *slog.Logger

	// Максимальное количество одновременных LLM generation.
	workers int

	// Максимальное количество попыток одной Kafka request.
	maxRetry int
}

// New builds a worker.
func New(
	producer kafka.EventProducer,
	provider SyncProvider,
	topics kafka.Topics,
	metrics *observability.Metrics,
	log *slog.Logger,
	workers int,
	maxRetry int,
	_ time.Duration, // heartbeat больше не нужен в non-streaming MVP
) *Worker {
	if workers <= 0 {
		workers = 2
	}

	if maxRetry <= 0 {
		maxRetry = 3
	}

	return &Worker{
		producer: producer,
		provider: provider,
		topics:   topics,

		metrics: metrics,
		log:     log,

		workers:  workers,
		maxRetry: maxRetry,
	}
}

// Run consumes llm.requests.
//
// Важнейшее отличие от старой реализации:
//
//     handler НЕ запускает process() в detached goroutine.
//
// Он ждёт завершения process().
//
// Поэтому consumer не делает MarkMessage до завершения обработки.
//
// При этом semaphore всё равно позволяет обрабатывать несколько
// partition параллельно:
//
//     partition 0 -> worker slot 1
//     partition 1 -> worker slot 2
//     partition 2 -> ждёт свободный slot
//
// Для текущих 3 Kafka partitions и HEAVY_WORKERS=2 это именно
// ожидаемая модель.
func (w *Worker) Run(
	ctx context.Context,
	consumer kafka.EventConsumer,
) error {
	sem := make(chan struct{}, w.workers)

	return consumer.Consume(
		ctx,
		func(sessionCtx context.Context, rec kafka.Record) error {
			var req protocol.Request

			if err := json.Unmarshal(
				rec.Value,
				&req,
			); err != nil {
				// Невалидный Kafka message — это poison message.
				//
				// Нельзя просто вернуть ошибку бесконечно:
				// иначе consumer будет постоянно получать один и тот
				// же битый message.
				//
				// Поэтому для malformed request пытаемся записать
				// failure/DLQ и после этого позволяем MarkMessage.
				w.log.Error(
					"invalid Kafka request",
					"topic", rec.Topic,
					"partition", rec.Partition,
					"offset", rec.Offset,
					"err", err,
				)

				return w.handleInvalidRequest(
					sessionCtx,
					rec,
					err,
				)
			}

			if req.RequestID == "" {
				return w.handleInvalidRequest(
					sessionCtx,
					rec,
					errors.New("request_id is empty"),
				)
			}

			w.log.Info(
				"job received",
				"request_id", req.RequestID,
				"provider", req.Provider,
				"model", req.Model,
				"attempt", req.Attempt,
				"partition", rec.Partition,
				"offset", rec.Offset,
			)

			// Получаем worker slot.
			//
			// Используем select, а не простой:
			//
			//     sem <- struct{}{}
			//
			// чтобы rebalance/shutdown мог отменить ожидание.
			select {
			case sem <- struct{}{}:

			case <-sessionCtx.Done():
				return sessionCtx.Err()
			}

			defer func() {
				<-sem
			}()

			// КРИТИЧЕСКИ ВАЖНО:
			//
			// process() выполняется синхронно.
			//
			// Только после его успешного завершения consumer сможет
			// сделать MarkMessage().
			err := w.process(
				sessionCtx,
				req,
			)

			if err != nil {
				// Если session была отменена из-за rebalance/shutdown,
				// message НЕ помечаем.
				//
				// Новый owner partition получит его снова.
				if sessionCtx.Err() != nil {
					return sessionCtx.Err()
				}

				return err
			}

			return nil
		},
	)
}

// process executes one request with retries.
//
// Семантика:
//
// provider success
//     -> completed
//     -> nil
//
// provider failure
//     -> retry if retryable
//     -> failed + optional DLQ after maxRetry
//     -> nil, если terminal failure успешно опубликован
//
// Ошибка публикации terminal result
//     -> error
//     -> offset НЕ MarkMessage
//     -> Kafka retry.
func (w *Worker) process(
	ctx context.Context,
	req protocol.Request,
) error {
	start := time.Now()

	attempt := req.Attempt

	for {
		attempt++

		response, err := w.runOnce(
			ctx,
			req,
			attempt,
		)

		if err == nil {
			w.metricsCompleted(req.Provider, start)

			w.log.Info(
				"job completed",
				"request_id", req.RequestID,
				"provider", req.Provider,
				"model", req.Model,
				"attempt", attempt,
				"duration", time.Since(start).String(),
			)

			return nil
		}

		// Kafka session cancellation.
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Ошибка, которую нельзя retry.
		if !providers.IsRetryable(err) {
			w.log.Error(
				"non-retryable job failure",
				"request_id", req.RequestID,
				"attempt", attempt,
				"err", err,
			)

			return w.publishFailed(
				ctx,
				req,
				attempt,
				err,
			)
		}

		// Retry exhausted.
		if attempt >= w.maxRetry {
			w.log.Error(
				"job retries exhausted",
				"request_id", req.RequestID,
				"attempt", attempt,
				"err", err,
			)

			return w.publishFailed(
				ctx,
				req,
				attempt,
				err,
			)
		}

		w.log.Warn(
			"retrying job",
			"request_id", req.RequestID,
			"attempt", attempt,
			"max_retry", w.maxRetry,
			"err", err,
		)

		// Простой exponential-ish backoff для MVP.
		backoff := time.Duration(attempt) * 2 * time.Second

		timer := time.NewTimer(backoff)

		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()

		case <-timer.C:
		}
	}
}

// runOnce performs one non-streaming LLM request.
func (w *Worker) runOnce(
	ctx context.Context,
	req protocol.Request,
	attempt int,
) (*protocol.ChatResponse, error) {
	var chatReq protocol.ChatRequest

	if err := json.Unmarshal(
		req.Payload,
		&chatReq,
	); err != nil {
		return nil, fmt.Errorf(
			"decode chat payload: %w",
			err,
		)
	}

	// Kafka envelope содержит authoritative model.
	//
	// Не доверяем model из payload, если Gateway уже выбрал
	// конкретную модель.
	chatReq.Model = req.Model

	// Для текущего MVP worker всегда использует non-streaming.
	chatReq.Stream = false

	// providers.ChatRequest используется только как internal DTO.
	// Extra сохраняет оригинальный JSON request, включая:
	//
	// temperature
	// max_tokens
	// top_p
	// и т.д.
	providerReq := &providers.ChatRequest{
		Model:    req.Model,
		Stream:   false,
		Extra:    req.Payload,
	}

	for _, message := range chatReq.Messages {
		content := string(message.Content)

		// Content может быть JSON string.
		var text string
		if json.Unmarshal(
			message.Content,
			&text,
		) == nil {
			content = text
		}

		providerReq.Messages = append(
			providerReq.Messages,
			providers.Message{
				Role:    message.Role,
				Content: content,
			},
		)
	}

	if w.metrics != nil {
		w.metrics.RequestsActive.Inc()
		defer w.metrics.RequestsActive.Dec()
	}

	startedAt := time.Now().UTC()

	// Публикуем started event.
	//
	// Gateway может перевести job:
	//
	// queued -> running
	//
	// Event sequence 0 оставляем за queued,
	// поэтому started получает sequence 1,
	// completed получает sequence 2.
	if err := w.publishEvent(
		ctx,
		req,
		1,
		protocol.TypeStarted,
		protocol.StartedPayload{
			Provider: req.Provider,
			Model:    req.Model,
		},
	); err != nil {
		return nil, fmt.Errorf(
			"publish started event: %w",
			err,
		)
	}

	// Основной HTTP вызов к heavy LLM.
	response, err := w.provider.CompleteSync(
		ctx,
		providerReq,
	)
	if err != nil {
		return nil, err
	}

	if len(response.Choices) == 0 {
		return nil, errors.New(
			"LLM response contains no choices",
		)
	}

	choice := response.Choices[0]

	content := ""

	// protocol.ChatMessage.Content — json.RawMessage.
	//
	// В стандартном OpenAI-compatible response это:
	//
	//     "content": "text"
	//
	// Но некоторые серверы могут вернуть null/object.
	if len(choice.Message.Content) > 0 &&
		string(choice.Message.Content) != "null" {

		var text string

		if err := json.Unmarshal(
			choice.Message.Content,
			&text,
		); err == nil {
			content = text
		} else {
			// Если content не string, сохраняем JSON как есть.
			content = string(choice.Message.Content)
		}
	}

	finishReason := ""

	if choice.FinishReason != nil {
		finishReason = *choice.FinishReason
	}

	if finishReason == "" {
		finishReason = "stop"
	}

	var usage json.RawMessage

	if response.Usage != nil {
		b, err := json.Marshal(response.Usage)
		if err != nil {
			return nil, fmt.Errorf(
				"marshal usage: %w",
				err,
			)
		}

		usage = b
	}

	completedAt := time.Now().UTC()

	payload := protocol.CompletedPayload{
		FinishReason:       finishReason,
		Usage:              usage,
		Content:            content,
		Reasoning:          "",
		ReasoningAvailable: false,
		Events:             2,
		DurationMS:         time.Since(startedAt).Milliseconds(),
	}

	// Terminal event в llm.events.
	//
	// Именно его сейчас читает Gateway.
	//
	// Поэтому Gateway не обязан читать llm.completed для live response.
	if err := w.publishEvent(
		ctx,
		req,
		2,
		protocol.TypeCompleted,
		payload,
	); err != nil {
		return nil, fmt.Errorf(
			"publish completed event: %w",
			err,
		)
	}

	// Aggregate result в llm.completed.
	//
	// Это уже не event log, а готовый результат для downstream services.
	completion := protocol.Completion{
		RequestID:   req.RequestID,
		Status:      protocol.StatusCompleted,
		Provider:    req.Provider,
		Model:       req.Model,
		Content:     content,
		Reasoning:   "",
		Usage:       usage,
		Events:      2,
		StartedAt:   startedAt,
		CompletedAt: completedAt,
	}

	data, err := json.Marshal(completion)
	if err != nil {
		return nil, fmt.Errorf(
			"marshal completion: %w",
			err,
		)
	}

	if err := w.publish(
		ctx,
		w.topics.Completed,
		req.RequestID,
		data,
	); err != nil {
		return nil, fmt.Errorf(
			"publish completion: %w",
			err,
		)
	}

	return response, nil
}

// publishEvent writes an event to llm.events.
func (w *Worker) publishEvent(
	ctx context.Context,
	req protocol.Request,
	sequence uint64,
	eventType string,
	payload any,
) error {
	ev, err := protocol.NewEvent(
		req.RequestID,
		sequence,
		eventType,
		payload,
	)
	if err != nil {
		return err
	}

	ev.Provider = req.Provider
	ev.Model = req.Model

	data, err := json.Marshal(ev)
	if err != nil {
		return err
	}

	return w.publish(
		ctx,
		w.topics.Events,
		req.RequestID,
		data,
	)
}

// publishFailed writes terminal failure information.
//
// Важно:
//
// Если llm.failed не удалось записать, мы возвращаем ошибку.
//
// Тогда consumer НЕ делает MarkMessage.
//
// Kafka сможет отдать request повторно.
//
// Это лучше, чем потерять request.
func (w *Worker) publishFailed(
	ctx context.Context,
	req protocol.Request,
	attempt int,
	providerErr error,
) error {
	retryable := providers.IsRetryable(
		providerErr,
	)

	payload := protocol.FailedPayload{
		Error:     providerErr.Error(),
		Retryable: retryable,
		Attempt:   attempt,
	}

	// Sequence 2 соответствует terminal event после started.
	if err := w.publishEvent(
		ctx,
		req,
		2,
		protocol.TypeFailed,
		payload,
	); err != nil {
		return fmt.Errorf(
			"publish failed event: %w",
			err,
		)
	}

	failure := protocol.Failure{
		RequestID: req.RequestID,
		Provider:  req.Provider,
		Model:     req.Model,
		Error:     providerErr.Error(),
		Retryable: retryable,
		Attempt:   attempt,
		Timestamp: time.Now().UTC(),
	}

	data, err := json.Marshal(failure)
	if err != nil {
		return fmt.Errorf(
			"marshal failure: %w",
			err,
		)
	}

	if err := w.publish(
		ctx,
		w.topics.Failed,
		req.RequestID,
		data,
	); err != nil {
		return fmt.Errorf(
			"publish failure: %w",
			err,
		)
	}

	// После исчерпания retry дополнительно сохраняем исходный request
	// в DLQ.
	//
	// DLQ является secondary durable storage.
	//
	// Даже если DLQ publish не удался, llm.failed уже записан,
	// поэтому request не должен теряться.
	if attempt >= w.maxRetry &&
		retryable {
		w.publishDLQ(
			ctx,
			req,
			attempt,
			providerErr,
		)
	}

	if w.metrics != nil {
		w.metrics.RequestsFailed.
			WithLabelValues(req.Provider).
			Inc()

		w.metrics.RequestsTotal.
			WithLabelValues(req.Provider, "failed").
			Inc()
	}

	return nil
}

// publishDLQ writes an exhausted request to llm.dlq.
//
// Ошибка DLQ здесь логируется, но не возвращается.
//
// Причина:
//
// llm.failed уже является terminal result.
//
// Иначе временная недоступность DLQ заставит заново запускать
// потенциально дорогую LLM generation.
func (w *Worker) publishDLQ(
	ctx context.Context,
	req protocol.Request,
	attempt int,
	providerErr error,
) {
	record := protocol.DLQRecord{
		RequestID: req.RequestID,
		Attempt:   attempt,
		Error:     providerErr.Error(),
		Timestamp: time.Now().UTC(),
		Original:  req.Payload,
	}

	data, err := json.Marshal(record)
	if err != nil {
		w.log.Error(
			"marshal DLQ record failed",
			"request_id", req.RequestID,
			"err", err,
		)
		return
	}

	if err := w.publish(
		ctx,
		w.topics.DLQ,
		req.RequestID,
		data,
	); err != nil {
		w.log.Error(
			"publish DLQ failed",
			"request_id", req.RequestID,
			"err", err,
		)
	}
}

// handleInvalidRequest handles malformed llm.requests records.
//
// Мы не хотим бесконечно retry'ить JSON, который невозможно распарсить.
//
// Поэтому отправляем его в llm.dlq и возвращаем nil только если
// DLQ удалось записать.
func (w *Worker) handleInvalidRequest(
	ctx context.Context,
	rec kafka.Record,
	parseErr error,
) error {
	reqID := string(rec.Key)

	if reqID == "" {
		reqID = fmt.Sprintf(
			"%s/%d/%d",
			rec.Topic,
			rec.Partition,
			rec.Offset,
		)
	}

	dlq := protocol.DLQRecord{
		RequestID: reqID,
		Attempt:   0,
		Error:     parseErr.Error(),
		Timestamp: time.Now().UTC(),
		Original:  rec.Value,
	}

	data, err := json.Marshal(dlq)
	if err != nil {
		return fmt.Errorf(
			"marshal invalid request DLQ: %w",
			err,
		)
	}

	if err := w.publish(
		ctx,
		w.topics.DLQ,
		string(rec.Key),
		data,
	); err != nil {
		return fmt.Errorf(
			"publish invalid request DLQ: %w",
			err,
		)
	}

	return nil
}

func (w *Worker) publish(
	ctx context.Context,
	topic string,
	key string,
	value []byte,
) error {
	if w.metrics != nil {
		if err := w.producer.Publish(
			ctx,
			topic,
			key,
			value,
		); err != nil {
			w.metrics.KafkaPublish.
				WithLabelValues(topic, "error").
				Inc()

			w.metrics.KafkaPublishErr.
				WithLabelValues(topic).
				Inc()

			return err
		}

		w.metrics.KafkaPublish.
			WithLabelValues(topic, "ok").
			Inc()

		return nil
	}

	return w.producer.Publish(
		ctx,
		topic,
		key,
		value,
	)
}

func (w *Worker) metricsCompleted(
	provider string,
	start time.Time,
) {
	if w.metrics == nil {
		return
	}

	w.metrics.GenerationDur.
		WithLabelValues(provider).
		Observe(time.Since(start).Seconds())

	w.metrics.RequestsTotal.
		WithLabelValues(provider, "completed").
		Inc()
}

// Compile-time assertion.
//
// Если heavy.Client перестанет реализовывать SyncProvider,
// проект не соберётся.
var _ SyncProvider = (*syncProviderCompileCheck)(nil)

// syncProviderCompileCheck существует только для документации интерфейса.
// Реальный provider передаётся из cmd/worker.
type syncProviderCompileCheck struct{}

func (*syncProviderCompileCheck) CompleteSync(
	context.Context,
	*providers.ChatRequest,
) (*protocol.ChatResponse, error) {
	return nil, nil
}

// Защищаемся от случайного удаления sync import'ов в будущем.
var _ = sync.Mutex{}
```

В последнем файле `sync` фактически больше не нужен — его лучше **удалить из import и удалить compile-check block**. Я оставил его здесь только чтобы показать границу интерфейса; в production-версии финальный конец файла должен быть таким:

```go
// Compile-time interface check для реального heavy.Client находится
// в internal/providers/heavy/client.go:
//
//     var _ worker.SyncProvider = (*Client)(nil)
//
// Здесь дополнительного dummy implementation не требуется.
```

И соответственно из imports `sync` нужно убрать.

---

## 5. `cmd/worker/main.go`

Здесь архитектура почти не меняется. Текущий `main.go` уже правильно создаёт `heavy.New(cfg)`, `worker.New(...)` и `kafka.NewConsumer(...)`. 

Я бы только убрал теперь неиспользуемую логику `errCh` и сделал shutdown немного чище:

```go
// Command worker runs the heavy LLM worker.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/kafka"
	"github.com/kafka-llm-gateway/gateway/internal/observability"
	"github.com/kafka-llm-gateway/gateway/internal/providers/heavy"
	"github.com/kafka-llm-gateway/gateway/internal/worker"
)

func main() {
	cfg := config.Load()

	log := observability.NewLogger(
		cfg.LogLevel,
	)

	reg := prometheus.NewRegistry()
	metrics := observability.NewMetrics(reg)

	producer, err := kafka.NewProducerWithRewrite(
		cfg.KafkaBrokers,
		cfg.KafkaAddressRewrite,
	)
	if err != nil {
		log.Error(
			"kafka producer init failed",
			"err", err,
		)
		os.Exit(1)
	}
	defer producer.Close()

	topics := kafka.Topics{
		Requests:  cfg.KafkaRequestTopic,
		Events:    cfg.KafkaEventsTopic,
		Completed: cfg.KafkaCompletedTopic,
		Failed:    cfg.KafkaFailedTopic,
		DLQ:       cfg.KafkaDLQTopic,
	}

	if cfg.KafkaAutoCreate {
		if err := ensureTopics(
			cfg,
			topics,
		); err != nil {
			// Не останавливаем worker:
			//
			// production Kafka может запретить auto-create/admin API,
			// хотя сами topics уже существуют.
			log.Warn(
				"ensure topics failed (continuing)",
				"err", err,
			)
		}
	}

	// Heavy provider отвечает за HTTP communication с LLM.
	provider := heavy.New(cfg)

	w := worker.New(
		producer,
		provider,
		topics,
		metrics,
		log,
		cfg.HeavyWorkers,
		cfg.HeavyMaxRetry,
		cfg.HeavyHeartbeat,
	)

	// Worker health/metrics HTTP server.
	mux := http.NewServeMux()

	mux.Handle(
		"/metrics",
		promhttp.HandlerFor(
			reg,
			promhttp.HandlerOpts{},
		),
	)

	mux.HandleFunc(
		"/health",
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		},
	)

	httpServer := &http.Server{
		Addr: cfg.WorkerHTTPAddr,
		Handler: mux,

		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Kafka consumer group worker.
	//
	// Все replicas worker используют один group:
	//
	//     heavy-llm-worker
	//
	// Поэтому Kafka сама распределяет partitions.
	consumer := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaWorkerGroup,
		cfg.KafkaRequestTopic,
		cfg.KafkaConsumerStart,
	)

	consumer.SetRewrite(
		cfg.KafkaAddressRewrite,
	)

	go func() {
		log.Info(
			"worker HTTP server listening",
			"addr", cfg.WorkerHTTPAddr,
		)

		if err := httpServer.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {

			log.Error(
				"worker HTTP server stopped",
				"err", err,
			)

			stop()
		}
	}()

	log.Info(
		"worker starting",
		"group", cfg.KafkaWorkerGroup,
		"topic", cfg.KafkaRequestTopic,
		"concurrency", cfg.HeavyWorkers,
	)

	// Run блокирует до shutdown или фатальной ошибки consumer.
	runErr := w.Run(
		ctx,
		consumer,
	)

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	_ = httpServer.Shutdown(
		shutdownCtx,
	)

	if runErr != nil &&
		ctx.Err() == nil {

		log.Error(
			"worker stopped with error",
			"err", runErr,
		)

		os.Exit(1)
	}

	log.Info("worker stopped")
}

func ensureTopics(
	cfg config.Config,
	topics kafka.Topics,
) error {
	return kafka.EnsureTopicsWithRewrite(
		context.Background(),
		cfg.KafkaBrokers,
		topics,
		cfg.KafkaPartitions,
		cfg.KafkaReplication,
		cfg.KafkaAddressRewrite,
	)
}
```

---

# Gateway менять не обязательно

Это важный момент.

Текущий Gateway уже делает:

```text
Kafka
  │
  │ llm.events
  ▼
RunEventConsumer()
  │
  ├── jobs.Apply(event)
  │
  └── dispatch.Dispatch(event)
             │
             ▼
        SSE client
```

Именно это реализовано здесь: `RunEventConsumer()` читает `llm.events`, вызывает `s.jobs.Apply(ev)` и передаёт event в `Dispatcher`. 

А `writeEvent()` уже умеет превращать `TypeCompleted` в terminal SSE response. 

Поэтому после нового worker flow:

```text
llm.requests
      │
      ▼
    Worker
      │
      ├──────────────► llm.completed
      │
      └──────────────► llm.events
                            │
                            ▼
                         Gateway
                            │
                            ▼
                         Client
```

Gateway получит:

```json
{
  "event_id": "06GCN415CJYTA6RCCW1RZJ9DY4-0000000002",
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "sequence": 2,
  "type": "completed",
  "provider": "heavy",
  "model": "mock-model",
  "payload": {
    "finish_reason": "stop",
    "content": "История про программиста и кота...",
    "reasoning_available": false,
    "events": 2,
    "duration_ms": 1234
  }
}
```

и `Gateway` уже превратит это в terminal SSE event.

---

# Но есть один важный архитектурный нюанс

**Gateway не читает `llm.completed` в текущей реализации.**

Он читает:

```text
llm.events
```

а `llm.completed` используется как:

```text
готовый aggregate result
```

для других downstream consumers.

Это нормально и я бы **не объединял эти два топика**.

Получается чёткое разделение:

| Topic           | Назначение                               |
| --------------- | ---------------------------------------- |
| `llm.requests`  | очередь заданий Worker                   |
| `llm.events`    | event log для Gateway/SSE/replay         |
| `llm.completed` | готовый результат генерации              |
| `llm.failed`    | terminal failure                         |
| `llm.dlq`       | сообщения, которые не удалось обработать |

Текущий Gateway именно так и построен: `jobs.Manager` считает Kafka event log источником истины и может восстанавливать состояние через replay. 

---

# Что теперь происходит с конкретным запросом

Для твоего:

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
        "content": "Ты популярный детский писатель."
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }
}
```

worker делает:

### 1. Kafka

```text
group = heavy-llm-worker
topic = llm.requests
partition = например 1
offset = N
```

### 2. Parse

Получает:

```text
request_id = 06GCN415CJYTA6RCCW1RZJ9DY4
provider   = heavy
model      = mock-model
```

### 3. LLM request

Отправляет:

```http
POST /v1/chat/completions
Content-Type: application/json
Authorization: Bearer ...
```

с:

```json
{
  "model": "mock-model",
  "messages": [
    {
      "role": "system",
      "content": "Ты популярный детский писатель."
    },
    {
      "role": "user",
      "content": "Расскажи историю про программиста и кота"
    }
  ],
  "stream": false
}
```

То есть теперь worker действительно соответствует твоему текущему MVP, а не старой streaming-архитектуре.

---

# 4. После успешного ответа

Допустим LLM вернул:

```json
{
  "id": "chatcmpl-123",
  "object": "chat.completion",
  "created": 1790100000,
  "model": "mock-model",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "Жил-был программист..."
      },
      "finish_reason": "stop"
    }
  ],
  "usage": {
    "prompt_tokens": 35,
    "completion_tokens": 120,
    "total_tokens": 155
  }
}
```

Worker записывает **два результата**.

### `llm.completed`

```json
{
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "status": "completed",
  "provider": "heavy",
  "model": "mock-model",
  "content": "Жил-был программист...",
  "reasoning": "",
  "usage": {
    "prompt_tokens": 35,
    "completion_tokens": 120,
    "total_tokens": 155
  },
  "events": 2,
  "started_at": "...",
  "completed_at": "..."
}
```

### `llm.events`

```json
{
  "event_id": "06GCN415CJYTA6RCCW1RZJ9DY4-0000000002",
  "request_id": "06GCN415CJYTA6RCCW1RZJ9DY4",
  "sequence": 2,
  "type": "completed",
  "provider": "heavy",
  "model": "mock-model",
  "payload": {
    "finish_reason": "stop",
    "content": "Жил-был программист...",
    "reasoning_available": false,
    "events": 2,
    "duration_ms": 1234
  }
}
```

И **только после успешного `Publish()`** consumer делает:

```go
session.MarkMessage(msg, "")
```

Sarama сохраняет именно marked offset; при падении до этого момента сообщение может быть прочитано повторно, что соответствует at-least-once модели. ([GitHub][1])

---

# 5. Что происходит при падении Worker

Это теперь самое важное.

### Было

```text
Kafka message
     ↓
worker handler
     ↓
go process()
     ↓
return nil
     ↓
MarkMessage()
     ↓
      💥 worker crash
     ↓
LLM result потерян
```

### Стало

```text
Kafka message
     ↓
worker handler
     ↓
HTTP LLM
     ↓
publish llm.events
     ↓
publish llm.completed
     ↓
return nil
     ↓
MarkMessage()
```

Если worker падает здесь:

```text
publish llm.completed
        ↓
       💥
```

offset не был отмечен.

Следующий worker получает тот же `request_id`.

Это **at-least-once**, а не exactly-once.

Sarama также прямо указывает, что marked offset может быть ещё не committed к моменту crash, поэтому обработчики должны быть идемпотентными. ([GitHub][1])

---

# 6. Ещё один важный подводный камень: rebalance

У тебя `llm.requests` имеет 3 partitions:

```text
partition 0
partition 1
partition 2
```

и:

```env
HEAVY_WORKERS=2
```

Поэтому одновременно будет максимум:

```text
partition 0 ──► LLM #1
partition 1 ──► LLM #2
partition 2 ──► wait
```

Но при rebalance:

```text
session.Context()
       │
       ▼
    cancelled
       │
       ▼
HTTP request
       │
       ▼
cancelled
```

Это важно, потому что Sarama требует, чтобы `ConsumeClaim()` завершался при окончании session; иначе rebalance может не завершиться в допустимое время. ([GitHub][3])

Именно поэтому я передаю:

```go
session.Context()
```

в:

```go
w.process(sessionCtx, req)
```

а затем:

```go
w.provider.CompleteSync(sessionCtx, providerReq)
```

а дальше этот context доходит до:

```go
http.NewRequestWithContext(...)
```

Таким образом Kafka rebalance действительно способен отменить текущий HTTP request.

---

# 7. Что я намеренно НЕ делаю сейчас

Для текущего MVP я бы не добавлял:

* streaming;
* `raw_sse`;
* heartbeat;
* reasoning;
* отдельные reasoning events;
* tool calls;
* отдельный worker queue внутри процесса;
* Redis;
* database;
* exactly-once;
* транзакции Kafka;
* сложный retry scheduler.

Сейчас достаточно:

```text
Kafka
  ↓
Worker
  ↓
HTTP stream=false
  ↓
llm.completed
  ↓
llm.events / Gateway
```

Это значительно проще отлаживать.

---

## И ещё одно изменение, которое я считаю обязательным

В твоём `example.env` сейчас:

```env
KAFKA_CONSUMER_START=latest
```

Для production это правильно, **если consumer group уже существует и offsets сохранены**.

Но при первом запуске нового:

```text
heavy-llm-worker
```

он начнёт с новых сообщений, а старые `llm.requests` не обработает.

Если хочешь один раз вычитать накопившиеся заявки, запускай worker с:

```env
KAFKA_CONSUMER_START=earliest
```

После того как consumer group получит committed offsets, возвращение на `latest` уже не заставит Kafka перескочить через эти committed offsets: initial offset применяется только когда для partition нет существующего committed offset. ([IBM Cloud][4])

Для твоего текущего тестирования я бы временно использовал:

```env
KAFKA_CONSUMER_START=earliest
```

чтобы гарантированно увидеть существующий `llm.requests`.

### Итоговая схема после рефакторинга

```text
                     ┌─────────────────────┐
                     │     HTTP Gateway     │
                     │     :18080           │
                     └──────────┬──────────┘
                                │
                                │ publish
                                ▼
                         ┌──────────────┐
                         │ llm.requests │
                         │ 3 partitions │
                         └──────┬───────┘
                                │
                    consumer group:
                    heavy-llm-worker
                                │
                    ┌───────────┴───────────┐
                    │                       │
                 Worker #1              Worker #2
                    │                       │
                    └───────────┬───────────┘
                                │
                                ▼
                       HTTP OpenAI API
                       stream=false
                                │
                                ▼
                       ┌────────────────┐
                       │ LLM response   │
                       └───────┬────────┘
                               │
                 ┌─────────────┼──────────────┐
                 ▼             ▼              ▼
          llm.completed   llm.events      on failure
                 │             │              │
                 │             ▼              ├── llm.failed
                 │         Gateway             │
                 │         consumer             └── llm.dlq
                 │             │
                 │             ▼
                 │          Dispatcher
                 │             │
                 └─────────────┤
                               ▼
                            Client
```

Главное исправление здесь не в количестве goroutine, а в **моменте подтверждения Kafka offset**: `MarkMessage()` теперь означает именно «бизнес-операция над сообщением завершена», а не «мы прочитали bytes из Kafka». Это устраняет основной риск потери `llm.requests` в текущей реализации. 

[1]: https://github.com/IBM/sarama/blob/main/offset_manager.go?utm_source=chatgpt.com "sarama/offset_manager.go at main · IBM/sarama · GitHub"
[2]: https://developers.openai.com/api/reference/cli/resources/chat/subresources/completions/methods/retrieve?utm_source=chatgpt.com "Get chat completion | OpenAI API Reference"
[3]: https://github.com/IBM/sarama/blob/main/consumer_group.go?utm_source=chatgpt.com "sarama/consumer_group.go at main · IBM/sarama · GitHub"
[4]: https://cloud.ibm.com/docs/EventStreams?topic=EventStreams-consuming_messages&utm_source=chatgpt.com "Consuming messages | IBM Cloud Docs"

