# LTS


Да. Здесь проблема уже не в `crypto/tls` и не в `req.Temperature`: текущий `openai_client.go` был частично смешан из двух разных версий `ChatRequest`. 
В вашей актуальной архитектуре `providers.ChatRequest` содержит только `Model`, `Messages`, `Stream` и `Extra`; дополнительные поля должны проходить через `Extra`. Это подтверждается текущим `providers.ChatRequest`. 

Ошибка на строках `852+` — следствие повреждённой структуры/тегов после предыдущих правок. Я бы **не исправлял отдельные строки**, а полностью заменил `internal/providers/openai_client.go` на чистую версию ниже.

Она сохраняет:

* `stream: false` → обычный JSON от llama.cpp/LiteLLM/Ollama;
* `stream: true` → upstream SSE;
* `temperature`, `max_tokens`, `top_p`, `stop`, `response_format`, `stream_options` и любые дополнительные поля через `req.Extra`;
* длинные генерации;
* idle timeout;
* generation timeout;
* TLS/connect timeout;
* `EventRawSSE`;
* `EventDone`;
* `EventError`;
* `CompleteSync()` для текущего worker-кода heavy;
* преобразование non-streaming JSON в SSE-compatible chunks для Gateway.

Ваша текущая реализация `litellm` уже использует именно этот общий `OpenAIClient`, а Ollama направляет его на `/v1/chat/completions`, поэтому менять их из-за этой ошибки не требуется. 

### `internal/providers/openai_client.go`

```go
package providers

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

// OpenAIConfig configures an OpenAI-compatible provider.
type OpenAIConfig struct {
	BaseURL string
	Model   string
	APIKey  string

	// ConnectTimeout bounds TCP connect + TLS handshake.
	ConnectTimeout time.Duration

	// HeaderTimeout bounds waiting for HTTP response headers.
	HeaderTimeout time.Duration

	// IdleTimeout bounds the maximum gap between upstream SSE events.
	IdleTimeout time.Duration

	// GenerationTimeout bounds the whole generation.
	GenerationTimeout time.Duration
}

// OpenAIClient is a client for OpenAI-compatible endpoints.
//
// Supported backends:
//
//   - llama.cpp
//   - LiteLLM
//   - Ollama /v1
//
// The provider is intentionally transport-agnostic. The only assumption is
// that the endpoint implements:
//
//	POST /chat/completions
//
// with OpenAI-compatible JSON/SSE semantics.
type OpenAIClient struct {
	cfg  OpenAIConfig
	http *http.Client
}

// NewOpenAIClient creates an OpenAI-compatible client.
//
// http.Client.Timeout is intentionally not configured because long-running
// reasoning models may generate for a long time. GenerationTimeout is handled
// through request context instead.
func NewOpenAIClient(cfg OpenAIConfig) *OpenAIClient {
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}

	if cfg.HeaderTimeout <= 0 {
		cfg.HeaderTimeout = 60 * time.Second
	}

	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 10 * time.Minute
	}

	if cfg.GenerationTimeout <= 0 {
		cfg.GenerationTimeout = 2 * time.Hour
	}

	dialer := &net.Dialer{
		Timeout:   cfg.ConnectTimeout,
		KeepAlive: 30 * time.Second,
	}

	transport := &http.Transport{
		DialContext: func(
			ctx context.Context,
			network string,
			addr string,
		) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},

		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},

		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		ResponseHeaderTimeout: cfg.HeaderTimeout,

		MaxIdleConns:    16,
		IdleConnTimeout: 90 * time.Second,
	}

	return &OpenAIClient{
		cfg: cfg,
		http: &http.Client{
			Transport: transport,

			// IMPORTANT:
			// Do not set Timeout here.
			//
			// Long reasoning generations can legitimately take many minutes.
			// GenerationTimeout is handled with context.WithTimeout below.
		},
	}
}

// Name implements Provider.
func (c *OpenAIClient) Name() string {
	return "openai"
}

// Model implements Provider.
func (c *OpenAIClient) Model() string {
	return c.cfg.Model
}

// buildBody builds the request sent to the upstream provider.
//
// The original HTTP request JSON is stored in req.Extra.
//
// We use it as the base document so that fields unknown to the gateway are
// not lost:
//
//	temperature
//	top_p
//	max_tokens
//	max_completion_tokens
//	stop
//	response_format
//	stream_options
//	tools
//	tool_choice
//	etc.
//
// Only model and stream are controlled by the gateway.
//
// This is important because providers.ChatRequest intentionally contains
// only provider-agnostic fields:
//
//	Model
//	Messages
//	Stream
//	Extra
func buildBody(req *ChatRequest) ([]byte, error) {
	if req == nil {
		return nil, errors.New("nil chat request")
	}

	// Preferred path: preserve the original HTTP request.
	if len(req.Extra) > 0 {
		var obj map[string]json.RawMessage

		if err := json.Unmarshal(req.Extra, &obj); err == nil {
			model, err := json.Marshal(req.Model)
			if err != nil {
				return nil, fmt.Errorf("marshal model: %w", err)
			}

			stream, err := json.Marshal(req.Stream)
			if err != nil {
				return nil, fmt.Errorf("marshal stream: %w", err)
			}

			obj["model"] = model
			obj["stream"] = stream

			return json.Marshal(obj)
		}
	}

	// Fallback when Extra is unavailable.
	messages := make([]map[string]string, 0, len(req.Messages))

	for _, message := range req.Messages {
		messages = append(messages, map[string]string{
			"role":    message.Role,
			"content": message.Content,
		})
	}

	body := map[string]any{
		"model":    req.Model,
		"messages": messages,
		"stream":   req.Stream,
	}

	return json.Marshal(body)
}

// buildNonStreamingBody builds a request with stream=false.
//
// It is kept separately because CompleteSync is still used by the worker
// for providers such as heavy.
func buildNonStreamingBody(req *ChatRequest) ([]byte, error) {
	if req == nil {
		return nil, errors.New("nil chat request")
	}

	if len(req.Extra) > 0 {
		var obj map[string]json.RawMessage

		if err := json.Unmarshal(req.Extra, &obj); err == nil {
			model, err := json.Marshal(req.Model)
			if err != nil {
				return nil, fmt.Errorf("marshal model: %w", err)
			}

			stream, err := json.Marshal(false)
			if err != nil {
				return nil, fmt.Errorf("marshal stream: %w", err)
			}

			obj["model"] = model
			obj["stream"] = stream

			return json.Marshal(obj)
		}
	}

	messages := make([]map[string]string, 0, len(req.Messages))

	for _, message := range req.Messages {
		messages = append(messages, map[string]string{
			"role":    message.Role,
			"content": message.Content,
		})
	}

	body := map[string]any{
		"model":    req.Model,
		"messages": messages,
		"stream":   false,
	}

	return json.Marshal(body)
}

// CompleteSync executes a non-streaming OpenAI-compatible completion.
//
// This is used by the worker when it wants a complete JSON response.
//
// Flow:
//
//	Kafka request
//	    |
//	    v
//	CompleteSync()
//	    |
//	    v
//	POST /chat/completions
//	    |
//	    v
//	JSON
//	    |
//	    v
//	Worker -> Kafka
func (c *OpenAIClient) CompleteSync(
	ctx context.Context,
	req *ChatRequest,
) (*protocol.ChatResponse, error) {
	body, err := buildNonStreamingBody(req)
	if err != nil {
		return nil, fmt.Errorf(
			"build provider request: %w",
			err,
		)
	}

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
		return nil, fmt.Errorf(
			"create provider request: %w",
			err,
		)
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
		return nil, fmt.Errorf(
			"provider request: %w",
			err,
		)
	}

	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, c.providerHTTPError(resp)
	}

	var result protocol.ChatResponse

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf(
			"decode provider response: %w",
			err,
		)
	}

	if len(result.Choices) == 0 {
		return nil, errors.New(
			"provider response contains no choices",
		)
	}

	return &result, nil
}

// Complete executes a completion.
//
// req.Stream controls the upstream transport:
//
//	stream=false
//	    provider returns JSON
//
//	stream=true
//	    provider returns SSE
//
// IMPORTANT:
//
// The Gateway itself exposes SSE to the client. Therefore a non-streaming
// provider response is converted into one or two OpenAI-compatible SSE
// chunks before being emitted as ProviderEvent values.
func (c *OpenAIClient) Complete(
	ctx context.Context,
	req *ChatRequest,
	events chan<- ProviderEvent,
) error {
	defer close(events)

	if req == nil {
		err := errors.New("nil chat request")

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	body, err := buildBody(req)
	if err != nil {
		err = fmt.Errorf(
			"build provider request: %w",
			err,
		)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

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
		err = fmt.Errorf(
			"create provider request: %w",
			err,
		)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	httpReq.Header.Set(
		"Content-Type",
		"application/json",
	)

	if req.Stream {
		httpReq.Header.Set(
			"Accept",
			"text/event-stream",
		)
	} else {
		httpReq.Header.Set(
			"Accept",
			"application/json",
		)
	}

	if c.cfg.APIKey != "" {
		httpReq.Header.Set(
			"Authorization",
			"Bearer "+c.cfg.APIKey,
		)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		err = fmt.Errorf(
			"provider request: %w",
			err,
		)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err = c.providerHTTPError(resp)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	// ------------------------------------------------------------
	// NON-STREAMING UPSTREAM
	// ------------------------------------------------------------
	//
	// The upstream provider returns one JSON ChatResponse.
	//
	// We convert it into OpenAI-compatible SSE chunks so the rest of
	// the Gateway does not need a second response path.
	//
	if !req.Stream {
		return c.completeNonStreaming(resp, events)
	}

	// ------------------------------------------------------------
	// STREAMING UPSTREAM
	// ------------------------------------------------------------

	return c.completeStreaming(
		genCtx,
		resp,
		events,
	)
}

// completeNonStreaming converts a JSON completion into SSE-compatible
// ProviderEvent values.
func (c *OpenAIClient) completeNonStreaming(
	resp *http.Response,
	events chan<- ProviderEvent,
) error {
	var result protocol.ChatResponse

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		err = fmt.Errorf(
			"decode provider response: %w",
			err,
		)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	if len(result.Choices) == 0 {
		err := errors.New(
			"provider response contains no choices",
		)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	choice := result.Choices[0]

	// Extract content from protocol.ChatMessage.
	//
	// ChatMessage.Content is json.RawMessage, therefore it may contain:
	//
	//	"hello"
	//
	// or, depending on the provider:
	//
	//	{"type":"text","text":"hello"}
	//
	// The normal OpenAI-compatible response is a JSON string.
	content := rawMessageToString(choice.Message.Content)

	// Emit the actual assistant content.
	//
	// This is the critical part that ensures that a non-streaming
	// llama.cpp/LiteLLM/Ollama response is not reduced to only
	// finish_reason=stop.
	if content != "" {
		chunk := protocol.ChatChunk{
			ID:      result.ID,
			Object:  "chat.completion.chunk",
			Created: result.Created,
			Model:   result.Model,
			Choices: []protocol.ChunkChoice{
				{
					Index: 0,
					Delta: protocol.ChatMessage{
						Role:    "assistant",
						Content: mustJSONRaw(content),
					},
					FinishReason: nil,
				},
			},
		}

		data, err := json.Marshal(chunk)
		if err != nil {
			err = fmt.Errorf(
				"marshal content chunk: %w",
				err,
			)

			events <- ProviderEvent{
				Type: EventError,
				Err:  err,
			}

			return err
		}

		events <- ProviderEvent{
			Type: EventRawSSE,
			Raw:  string(data),
		}
	}

	// Emit final chunk.
	finishReason := "stop"

	if choice.FinishReason != nil &&
		*choice.FinishReason != "" {
		finishReason = *choice.FinishReason
	}

	finishChunk := protocol.ChatChunk{
		ID:      result.ID,
		Object:  "chat.completion.chunk",
		Created: result.Created,
		Model:   result.Model,
		Choices: []protocol.ChunkChoice{
			{
				Index: 0,
				Delta: protocol.ChatMessage{},
				FinishReason: &finishReason,
			},
		},
		Usage: result.Usage,
	}

	finishData, err := json.Marshal(finishChunk)
	if err != nil {
		err = fmt.Errorf(
			"marshal finish chunk: %w",
			err,
		)

		events <- ProviderEvent{
			Type: EventError,
			Err:  err,
		}

		return err
	}

	events <- ProviderEvent{
		Type: EventRawSSE,
		Raw:  string(finishData),
	}

	events <- ProviderEvent{
		Type: EventDone,
	}

	return nil
}

// completeStreaming reads upstream SSE and forwards each data payload
// without modifying it.
func (c *OpenAIClient) completeStreaming(
	genCtx context.Context,
	resp *http.Response,
	events chan<- ProviderEvent,
) error {
	// Idle timeout is different from GenerationTimeout.
	//
	// GenerationTimeout:
	//
	//	whole request may not exceed N
	//	seconds/hours.
	//
	// IdleTimeout:
	//
	//	there may not be a gap of more than N
	//	between two upstream events.
	idleCtx, idleCancel := context.WithCancel(genCtx)
	defer idleCancel()

	idleTimer := time.NewTimer(c.cfg.IdleTimeout)
	defer idleTimer.Stop()

	go func() {
		select {
		case <-idleTimer.C:
			idleCancel()

		case <-genCtx.Done():
		}
	}()

	reader := bufio.NewReaderSize(
		resp.Body,
		64*1024,
	)

	finished := false

	for {
		data, err := readSSEData(reader)

		if data != "" {
			idleReset(
				idleTimer,
				c.cfg.IdleTimeout,
			)

			if data == "[DONE]" {
				finished = true
				break
			}

			events <- ProviderEvent{
				Type: EventRawSSE,
				Raw:  data,
			}
		}

		if err != nil {
			if idleCtx.Err() != nil &&
				genCtx.Err() == nil {

				err = fmt.Errorf(
					"idle timeout after %s",
					c.cfg.IdleTimeout,
				)

				events <- ProviderEvent{
					Type: EventError,
					Err:  err,
				}

				return err
			}

			if genCtx.Err() != nil {
				err = fmt.Errorf(
					"generation timeout after %s",
					c.cfg.GenerationTimeout,
				)

				events <- ProviderEvent{
					Type: EventError,
					Err:  err,
				}

				return err
			}

			if err != io.EOF {
				err = fmt.Errorf(
					"read stream: %w",
					err,
				)

				events <- ProviderEvent{
					Type: EventError,
					Err:  err,
				}

				return err
			}

			break
		}
	}

	if finished {
		events <- ProviderEvent{
			Type: EventDone,
		}
	}

	return nil
}

// providerHTTPError converts an upstream HTTP error into a useful error.
//
// 4xx errors are marked non-retryable because they usually indicate:
//
//	invalid request
//	invalid model
//	authentication failure
//	unsupported parameter
func (c *OpenAIClient) providerHTTPError(
	resp *http.Response,
) error {
	msg, _ := io.ReadAll(
		io.LimitReader(resp.Body, 4096),
	)

	err := fmt.Errorf(
		"provider status %d: %s",
		resp.StatusCode,
		strings.TrimSpace(string(msg)),
	)

	if resp.StatusCode >= 400 &&
		resp.StatusCode < 500 {
		return fmt.Errorf(
			"%w: %v",
			ErrNonRetryable,
			err,
		)
	}

	return err
}

// idleReset safely resets an idle timer.
func idleReset(
	timer *time.Timer,
	duration time.Duration,
) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	timer.Reset(duration)
}

// readSSEData reads one SSE event and returns its data payload.
//
// Example:
//
//	id: 123
//	data: {"choices":[...]}
//	data: {"more":true}
//
//	<empty line>
//
// returns:
//
//	{"choices":[...]}
//	{"more":true}
func readSSEData(
	reader *bufio.Reader,
) (string, error) {
	var datas []string

	for {
		line, err := reader.ReadString('\n')

		if len(line) > 0 {
			line = strings.TrimRight(
				line,
				"\r\n",
			)

			if line == "" {
				if len(datas) > 0 {
					return strings.Join(
						datas,
						"\n",
					), err
				}

				if err != nil {
					return "", err
				}

				continue
			}

			if strings.HasPrefix(line, "data:") {
				data := strings.TrimPrefix(
					line,
					"data:",
				)

				data = strings.TrimPrefix(
					data,
					" ",
				)

				datas = append(
					datas,
					data,
				)
			}

			// id:
			// event:
			// retry:
			// comments:
			//
			// are intentionally ignored.
		}

		if err != nil {
			if len(datas) > 0 {
				return strings.Join(
					datas,
					"\n",
				), err
			}

			return "", err
		}
	}
}

// rawMessageToString converts json.RawMessage containing a JSON string
// into a normal Go string.
//
// If the value is not a JSON string, the raw JSON is returned as-is.
//
// This makes the client tolerant of providers returning either:
//
//	"hello"
//
// or:
//
//	{"type":"text","text":"hello"}
func rawMessageToString(
	raw json.RawMessage,
) string {
	if len(raw) == 0 {
		return ""
	}

	var value string

	if err := json.Unmarshal(
		raw,
		&value,
	); err == nil {
		return value
	}

	// Some providers may already give us a plain JSON-compatible
	// object/array. Preserve it rather than silently dropping it.
	return string(raw)
}

// mustJSONRaw converts a string to json.RawMessage.
//
// The function is intentionally small and only fails if json.Marshal
// somehow fails for a Go string, which cannot happen in practice.
func mustJSONRaw(value string) json.RawMessage {
	data, err := json.Marshal(value)
	if err != nil {
		return json.RawMessage(`""`)
	}

	return json.RawMessage(data)
}
```

### Почему эта версия исправляет именно вашу ошибку

В актуальном `providers.ChatRequest` нет `Temperature`, `TopP`, `MaxTokens` и т. д. — там только:

```go
type ChatRequest struct {
    Model    string
    Messages []Message
    Stream   bool
    Extra    []byte
}
```

Это соответствует вашему текущему исходнику.  Поэтому в `openai_client.go` **нельзя** обращаться к:

```go
req.Temperature
req.TopP
req.MaxTokens
req.Stop
```

Все эти параметры должны браться из исходного JSON в `req.Extra`. Именно поэтому новая `buildBody()` делает:

```go
json.Unmarshal(req.Extra, &obj)

obj["model"] = model
obj["stream"] = stream
```

и остальные поля оставляет нетронутыми.

То есть запрос:

```json
{
  "model": "litellm",
  "messages": [...],
  "temperature": 0.7,
  "max_tokens": 2048,
  "stream": false
}
```

уйдёт в llama.cpp как:

```json
{
  "model": "litellm",
  "messages": [...],
  "temperature": 0.7,
  "max_tokens": 2048,
  "stream": false
}
```

### Ключевое исправление для `stream:false`

Именно здесь была логическая проблема предыдущей версии.

Если llama.cpp возвращает:

```json
{
  "choices": [
    {
      "message": {
        "role": "assistant",
        "content": "Программист и кот..."
      },
      "finish_reason": "stop"
    }
  ]
}
```

старый код фактически мог свести результат к финальному:

```json
{
  "choices": [
    {
      "delta": {},
      "finish_reason": "stop"
    }
  ]
}
```

В новой версии сначала отправляется chunk с **реальным content**:

```json
{
  "object": "chat.completion.chunk",
  "choices": [
    {
      "index": 0,
      "delta": {
        "role": "assistant",
        "content": "Программист и кот..."
      }
    }
  ]
}
```

а затем отдельный финальный chunk:

```json
{
  "object": "chat.completion.chunk",
  "choices": [
    {
      "index": 0,
      "delta": {},
      "finish_reason": "stop"
    }
  ]
}
```

И только после этого:

```text
data: [DONE]
```

То есть для вашего Kafka → Gateway → SSE pipeline теперь есть полноценная последовательность:

```text
HTTP client
    |
    | stream=false
    v
Gateway
    |
    v
Kafka request
    |
    v
Worker
    |
    v
LiteLLM / Ollama / heavy
    |
    | JSON
    v
ProviderEvent
    |
    | content chunk
    v
Kafka llm.events
    |
    v
Gateway event consumer
    |
    v
SSE
    |
    +--> delta.content
    |
    +--> finish_reason=stop
    |
    +--> [DONE]
```

### `stream:true` и долгие reasoning-модели

Эта версия также сохраняет настоящий streaming upstream.

При:

```json
{
  "model": "heavy",
  "stream": true
}
```

в `buildBody()` реально уйдёт:

```json
"stream": true
```

а HTTP-клиент установит:

```http
Accept: text/event-stream
```

После чего `readSSEData()` будет читать каждый SSE event и передавать его дальше как:

```go
ProviderEvent{
    Type: EventRawSSE,
    Raw:  data,
}
```

Это особенно важно для reasoning-моделей: **`GenerationTimeout` и `IdleTimeout` — разные вещи**.

Например:

```text
GenerationTimeout = 2h
IdleTimeout       = 10m
```

означает:

```text
00:00  request
00:01  thinking chunk
00:02  thinking chunk
00:05  thinking chunk
...
01:10  answer chunk
01:11  answer chunk
01:12  [DONE]
```

и такая генерация является нормальной.

Но если модель после последнего chunk молчит 10 минут:

```text
chunk
 |
 | 10 min silence
 v
idle timeout
```

запрос будет завершён с `EventError`.

При этом ваш текущий `litellm` уже правильно оборачивает тот же `OpenAIClient`, используя `LiteLLMURL`, `LiteLLMModel` и `LiteLLMAPIKey`.  Ollama аналогично использует OpenAI-compatible `/v1/chat/completions`. 

### После замены

Сразу запустите:

```bash
gofmt -w internal/providers/openai_client.go

go build ./...
```

Если сборка пройдёт, затем:

```bash
make swagger
```

И после этого тестируйте сначала `stream:false`:

```bash
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQ123' \
  -d '{
    "model": "litellm",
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
    "temperature": 0.7,
    "max_tokens": 2048,
    "stream": false
  }'
```

Ожидаемый принципиальный результат теперь:

```text
id: ...
data: {"id":"...","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"**Программист и кот..."}}]}

id: ...
data: {"id":"...","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

А уже следующим шагом имеет смысл отдельно проверить **`stream:true` через Kafka**, потому что там есть архитектурный вопрос: если worker сейчас публикует только `completed`, то настоящий token-by-token streaming клиенту ещё не будет виден, даже если `OpenAIClient` правильно читает SSE. Это уже находится на границе `worker → llm.events → Gateway SSE`, а не в `openai_client.go`.



## LITELLM


Да. В обоих файлах проблема именно синтаксическая: у полей структур отсутствуют обратные кавычки вокруг JSON-тегов, а в `litellm/client.go` одна из комментарийных строк фактически стала кодом.


### `internal/providers/litellm/client.go`

```go
package litellm

// Package litellm implements the LiteLLM-compatible provider.
//
// LiteLLM использует OpenAI-compatible API:
//
// POST /v1/chat/completions
//
// Поэтому фактический HTTP client общий с heavy provider.

import (
	"context"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/config"
	"github.com/kafka-llm-gateway/gateway/internal/providers"
)

// Client is the LiteLLM provider.
type Client struct {
	inner *providers.OpenAIClient
}

// New builds the LiteLLM provider client.
func New(cfg config.Config) *Client {
	return &Client{
		inner: providers.NewOpenAIClient(
			providers.OpenAIConfig{
				BaseURL: cfg.LiteLLMURL,
				Model:   cfg.LiteLLMModel,
				APIKey:  cfg.LiteLLMAPIKey,

				ConnectTimeout: 10 * time.Second,

				// llama.cpp может долго загружать модель
				// или ждать начала generation.
				HeaderTimeout: 2 * time.Minute,

				// Для streaming важно не считать нормальную
				// паузу между chunks ошибкой.
				IdleTimeout: 10 * time.Minute,

				// Общий timeout всей генерации.
				GenerationTimeout: cfg.LiteLLMTimeout,
			},
		),
	}
}

// Name implements providers.Provider.
func (c *Client) Name() string {
	return "litellm"
}

// Model implements providers.Provider.
func (c *Client) Model() string {
	return c.inner.Model()
}

// Complete implements providers.Provider.
//
// Поддерживает:
//
// stream=true
// -> raw SSE passthrough
//
// stream=false
// -> OpenAI JSON completion преобразуется в SSE chunks
// на уровне OpenAIClient.
func (c *Client) Complete(
	ctx context.Context,
	req *providers.ChatRequest,
	events chan<- providers.ProviderEvent,
) error {
	return c.inner.Complete(ctx, req, events)
}
```

После замены обоих файлов выполни:

```bash
gofmt -w \
  internal/providers/ollama/client.go \
  internal/providers/litellm/client.go
```

и затем:

```bash
go test ./internal/providers/...
```

Если эти два файла теперь компилируются, следующий важный момент — **`OpenAIClient` должен корректно передавать `stream=true` в llama.cpp и не закрывать Kafka/SSE цепочку раньше `EventDone`**. Именно это нужно проверить следующим шагом для долгих `stream: true` запросов.




# RIP

Проблема локализована точно: **Kafka → Worker → `llm.events` работает**, а Gateway получает `completed` event, но при преобразовании `protocol.CompletedPayload` в SSE намеренно выбрасывает `Content`.

Сейчас `terminalChunk()` делает:

```json
{
  "choices": [
    {
      "delta": {},
      "finish_reason": "stop"
    }
  ]
}
```

хотя `CompletedPayload` уже содержит полноценный:

```json
"content": "**Программист и кот...**"
```

Это видно непосредственно в текущем коде: `CompletedPayload` содержит поле `Content`, но `terminalChunk()` его не использует.  При этом `RunEventConsumer` корректно десериализует событие, обновляет job и отправляет его в `Dispatcher`. 

Поэтому **Kafka consumer менять не нужно**. `streamJobWith()` тоже менять не нужно: он уже получает event из `stream.Ch`, вызывает `writeEvent()`, а после terminal event отправляет `[DONE]`.  

Нужно минимально изменить **только `internal/api/chat.go`**.

---

# 1. Полностью исправленный `internal/api/chat.go`

Изменение принципиально одно: `terminalChunk()` теперь передаёт `CompletedPayload.Content` в `choices[0].delta.content`.

Я также сделал формирование JSON через `json.Marshal`, а не через конкатенацию строк. Это небольшое, но важное исправление: ответ модели может содержать `"`, `\`, переводы строк, Unicode и т. д.

```go
package api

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

// handleChat implements POST /v1/chat/completions.
//
// Сейчас Gateway поддерживает два принципиально разных пути:
//
//  1. Kafka-backed route:
//     Gateway -> llm.requests -> Worker -> LLM
//             -> llm.events -> Gateway -> SSE client
//
//  2. Direct provider route:
//     Gateway -> Provider -> SSE client
//
// Для heavy route используется первый вариант.
//
// @Summary Create chat completion
// @Description Creates a chat completion. Supports streaming, async mode, and idempotency.
// @Tags chat
// @Accept json
// @Produce json
// @Produce text/event-stream
// @Param request body protocol.ChatRequest true "Chat completion request"
// @Param Prefer header string false "Set to 'respond-async' for async job mode"
// @Param Idempotency-Key header string false "Idempotency key to prevent duplicate requests"
// @Success 200 {object} protocol.ChatResponse "Synchronous completion"
// @Success 202 {object} protocol.JobAccepted "Async job accepted"
// @Failure 400 {object} map[string]any "Bad request"
// @Failure 401 {object} map[string]any "Unauthorized"
// @Failure 503 {object} map[string]any "Service unavailable"
// @Security BearerAuth
// @Router /chat/completions [post]
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	var req protocol.ChatRequest

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(
			w,
			http.StatusBadRequest,
			"invalid JSON body: "+err.Error(),
		)
		return
	}

	if len(req.Messages) == 0 {
		writeJSONError(
			w,
			http.StatusBadRequest,
			"messages is required",
		)
		return
	}

	// Если model не передан, используем DefaultModel.
	//
	// Это позволяет клиенту отправить:
	//
	//     {
	//       "messages": [...]
	//     }
	//
	// если на сервере заранее определена модель по умолчанию.
	if req.Model == "" {
		req.Model = s.cfg.DefaultModel
	}

	req.Model = strings.TrimSpace(req.Model)

	if req.Model == "" {
		writeJSONError(
			w,
			http.StatusBadRequest,
			"model is required",
		)
		return
	}

	route := s.router.Route(req.Model)

	requestID := NewULID()
	reused := false

	// Idempotency:
	//
	// Если клиент повторяет запрос с тем же Idempotency-Key,
	// Gateway использует уже существующий request ID.
	if key := r.Header.Get("Idempotency-Key"); key != "" {
		if existing := s.idempotentGet(key); existing != "" {
			requestID = existing
			reused = true
		} else {
			s.idempotentSet(key, requestID)
		}
	}

	// Сохраняем нормализованный запрос как payload Kafka.
	rawBody, _ := json.Marshal(req)

	// ------------------------------------------------------------
	// ASYNC MODE
	// ------------------------------------------------------------
	//
	// Prefer: respond-async
	//
	// В этом режиме клиент получает только job ID и может
	// самостоятельно читать:
	//
	//     GET /v1/jobs/{id}
	//     GET /v1/jobs/{id}/events
	//
	if isAsync(r) {
		if !reused {
			if err := s.enqueue(
				r.Context(),
				requestID,
				route,
				rawBody,
				keyOf(r),
			); err != nil {
				writeJSONError(
					w,
					http.StatusServiceUnavailable,
					"failed to enqueue: "+err.Error(),
				)
				return
			}
		}

		status := protocol.StatusQueued

		if j, ok := s.jobs.Store().Get(requestID); ok {
			status = j.Status
		}

		writeJSON(
			w,
			http.StatusAccepted,
			protocol.JobAccepted{
				ID:     requestID,
				Object: "chat.completion.job",
				Status: status,
			},
		)

		return
	}

	// ------------------------------------------------------------
	// KAFKA-BACKED ASYNC ROUTE
	// ------------------------------------------------------------
	//
	// Heavy provider работает через Worker:
	//
	//     HTTP client
	//          |
	//          v
	//     Gateway
	//          |
	//          v
	//     llm.requests
	//          |
	//          v
	//       Worker
	//          |
	//          v
	//       LLM API
	//          |
	//          v
	//     llm.events
	//          |
	//          v
	//       Gateway
	//          |
	//          v
	//       SSE client
	//
	// Очень важно зарегистрировать Dispatcher ДО публикации
	// llm.requests.
	//
	// Иначе Worker может оказаться достаточно быстрым и успеть
	// записать started/completed event раньше регистрации SSE
	// subscriber.
	if route.Async {
		stream := s.dispatch.Register(requestID)

		if !reused {
			if err := s.enqueue(
				r.Context(),
				requestID,
				route,
				rawBody,
				keyOf(r),
			); err != nil {
				s.dispatch.Unregister(requestID)

				writeJSONError(
					w,
					http.StatusServiceUnavailable,
					"failed to enqueue: "+err.Error(),
				)

				return
			}
		}

		s.streamJobWith(
			w,
			r,
			requestID,
			stream,
		)

		return
	}

	// ------------------------------------------------------------
	// DIRECT PROVIDER ROUTE
	// ------------------------------------------------------------
	//
	// Например:
	//
	//     litellm
	//     ollama
	//
	// Эти provider'ы не проходят через Worker/Kafka.
	s.streamDirect(
		w,
		r,
		requestID,
		route,
		req,
		rawBody,
	)
}

// handleGetCompletion implements GET /v1/chat/completions/{id}.
//
// @Summary Get completion by ID
// @Description Retrieves a chat completion job by ID (alias for GET /v1/jobs/{id})
// @Tags chat
// @Produce json
// @Param id path string true "Completion ID"
// @Success 200 {object} protocol.JobInfo
// @Failure 404 {object} map[string]any
// @Security BearerAuth
// @Router /chat/completions/{id} [get]
func (s *Server) handleGetCompletion(
	w http.ResponseWriter,
	r *http.Request,
) {
	s.handleJob(w, r)
}

// handleCancelCompletion implements DELETE /v1/chat/completions/{id}.
//
// @Summary Cancel completion
// @Description Cancels a running or queued chat completion
// @Tags chat
// @Produce json
// @Param id path string true "Completion ID"
// @Success 200 {object} map[string]string
// @Failure 404 {object} map[string]any
// @Security BearerAuth
// @Router /chat/completions/{id} [delete]
func (s *Server) handleCancelCompletion(
	w http.ResponseWriter,
	r *http.Request,
) {
	s.handleCancelJob(w, r)
}

// handleGetCompletionMessages implements
// GET /v1/chat/completions/{id}/messages.
//
// @Summary Get completion messages
// @Description Streams all events/messages for a completion (alias for GET /v1/jobs/{id}/events)
// @Tags chat
// @Produce text/event-stream
// @Param id path string true "Completion ID"
// @Param Last-Event-ID header string false "Resume from this event ID"
// @Success 200 {string} string "SSE stream"
// @Failure 404 {object} map[string]any
// @Security BearerAuth
// @Router /chat/completions/{id}/messages [get]
func (s *Server) handleGetCompletionMessages(
	w http.ResponseWriter,
	r *http.Request,
) {
	s.handleJobEvents(w, r)
}

func keyOf(r *http.Request) string {
	return r.Header.Get("Idempotency-Key")
}

// isAsync reports whether the client requested async mode.
func isAsync(r *http.Request) bool {
	p := r.Header.Get("Prefer")

	for _, part := range splitComma(p) {
		if part == "respond-async" {
			return true
		}
	}

	return false
}

func splitComma(s string) []string {
	var out []string

	cur := ""

	appendCurrent := func() {
		value := trimSpace(cur)

		if value != "" {
			out = append(out, value)
		}
	}

	for _, c := range s {
		if c == ',' {
			appendCurrent()
			cur = ""
			continue
		}

		cur += string(c)
	}

	appendCurrent()

	return out
}

func trimSpace(s string) string {
	start, end := 0, len(s)

	for start < end &&
		(s[start] == ' ' || s[start] == '\t') {
		start++
	}

	for end > start &&
		(s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}

	return s[start:end]
}

// enqueue publishes the job to Kafka and records it in the job store.
func (s *Server) enqueue(
	ctx context.Context,
	requestID string,
	route router.Route,
	rawBody []byte,
	idemKey string,
) error {
	now := time.Now().UTC()

	// Создаём локальное состояние job.
	s.jobs.Ensure(
		requestID,
		route.Provider,
		route.Model,
	)

	s.jobs.Update(
		requestID,
		func(j *jobs.Job) {
			j.Status = protocol.StatusQueued
		},
	)

	// Kafka envelope.
	//
	// Именно этот объект попадёт в llm.requests.
	jobReq := protocol.Request{
		RequestID:      requestID,
		Provider:       route.Provider,
		Model:          route.Model,
		CreatedAt:      now,
		Attempt:        0,
		IdempotencyKey: idemKey,
		Payload:        rawBody,
	}

	b, err := json.Marshal(jobReq)
	if err != nil {
		return err
	}

	if err := s.producer.Publish(
		ctx,
		s.topics.Requests,
		requestID,
		b,
	); err != nil {
		return err
	}

	// queued event имеет sequence=0.
	//
	// Worker затем создаёт:
	//
	//     sequence=1 -> started
	//     sequence=2 -> completed / failed
	ev, err := protocol.NewEvent(
		requestID,
		0,
		protocol.TypeQueued,
		map[string]string{
			"provider": route.Provider,
			"model":    route.Model,
		},
	)

	if err == nil {
		ev.Provider = route.Provider
		ev.Model = route.Model

		if eb, merr := json.Marshal(ev); merr == nil {
			_ = s.producer.Publish(
				ctx,
				s.topics.Events,
				requestID,
				eb,
			)
		}
	}

	s.metrics.RequestsTotal.
		WithLabelValues(route.Provider, "queued").
		Inc()

	s.log.Info(
		"job enqueued",
		"request_id", requestID,
		"provider", route.Provider,
		"model", route.Model,
	)

	return nil
}

// streamJob streams a Kafka-backed job to the client as SSE.
func (s *Server) streamJob(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
) {
	stream := s.dispatch.Register(requestID)

	s.streamJobWith(
		w,
		r,
		requestID,
		stream,
	)
}

// streamJobWith streams using an already-registered stream.
//
// Kafka event flow:
//
//     llm.events
//          |
//          v
//     RunEventConsumer
//          |
//          v
//     Dispatcher.Dispatch()
//          |
//          v
//     stream.Ch
//          |
//          v
//     streamJobWith()
//          |
//          v
//     writeEvent()
//          |
//          v
//     SSE client
func (s *Server) streamJobWith(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	stream *streaming.Stream,
) {
	flusher, ok := w.(http.Flusher)

	if !ok {
		s.dispatch.Unregister(requestID)

		writeJSONError(
			w,
			http.StatusInternalServerError,
			"streaming unsupported",
		)

		return
	}

	streaming.SSEHeaders(w)

	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	defer s.dispatch.Unregister(requestID)

	var lastSent uint64

	// Reconnect support:
	//
	// Клиент может передать:
	//
	//     Last-Event-ID: <request-id>-0000000001
	//
	// В этом случае Gateway сначала читает недостающие события
	// непосредственно из Kafka.
	if lastID := r.Header.Get("Last-Event-ID"); lastID != "" {
		s.metrics.Reconnects.Inc()

		var terminal bool
		var err error

		lastSent, terminal, err =
			s.replayFrom(
				r.Context(),
				requestID,
				lastID,
				w,
				flusher,
			)

		if err != nil {
			s.log.Warn(
				"replay failed",
				"request_id", requestID,
				"err", err,
			)
		}

		if terminal {
			return
		}
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	for {
		select {
		case <-ctx.Done():
			s.metrics.Disconnects.Inc()
			return

		case ev, ok := <-stream.Ch:
			if !ok {
				return
			}

			// Защита от повторной доставки event.
			if ev.Sequence <= lastSent {
				continue
			}

			if err := s.writeEvent(
				w,
				flusher,
				ev,
			); err != nil {
				s.metrics.Disconnects.Inc()
				return
			}

			lastSent = ev.Sequence

			// completed / failed / cancelled завершают SSE.
			if isTerminal(ev.Type) {
				_ = streaming.WriteDone(
					w,
					flusher,
				)

				return
			}
		}
	}
}

// streamDirect runs a direct provider and streams raw SSE to the client.
func (s *Server) streamDirect(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	route router.Route,
	req protocol.ChatRequest,
	rawBody []byte,
) {
	flusher, ok := w.(http.Flusher)

	if !ok {
		writeJSONError(
			w,
			http.StatusInternalServerError,
			"streaming unsupported",
		)

		return
	}

	prov, ok := s.providers[route.Provider]

	if !ok {
		writeJSONError(
			w,
			http.StatusBadGateway,
			"provider not configured: "+route.Provider,
		)

		return
	}

	streaming.SSEHeaders(w)

	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	s.jobs.Ensure(
		requestID,
		route.Provider,
		route.Model,
	)

	s.jobs.Update(
		requestID,
		func(j *jobs.Job) {
			j.Status = protocol.StatusRunning
		},
	)

	s.metrics.RequestsTotal.
		WithLabelValues(route.Provider, "started").
		Inc()

	pReq := &providers.ChatRequest{
		Model:  route.Model,
		Stream: true,
		Extra:  rawBody,
	}

	for _, m := range req.Messages {
		content := string(m.Content)

		var str string

		if json.Unmarshal(m.Content, &str) == nil {
			content = str
		}

		pReq.Messages = append(
			pReq.Messages,
			providers.Message{
				Role:    m.Role,
				Content: content,
			},
		)
	}

	events := make(chan providers.ProviderEvent, 64)
	done := make(chan error, 1)

	go func() {
		done <- prov.Complete(
			r.Context(),
			pReq,
			events,
		)
	}()

	for ev := range events {
		switch ev.Type {

		case providers.EventRawSSE:
			if err := streaming.WriteEvent(
				w,
				flusher,
				requestID,
				ev.Raw,
			); err != nil {
				s.metrics.Disconnects.Inc()
				return
			}

		case providers.EventDone:
			s.jobs.Update(
				requestID,
				func(j *jobs.Job) {
					j.Status = protocol.StatusCompleted
				},
			)

			_ = streaming.WriteDone(
				w,
				flusher,
			)

			return

		case providers.EventError:
			s.metrics.RequestsFailed.
				WithLabelValues(route.Provider).
				Inc()

			s.jobs.Update(
				requestID,
				func(j *jobs.Job) {
					j.Status = protocol.StatusFailed
					j.Error = ev.Err.Error()
				},
			)

			_ = streaming.WriteEvent(
				w,
				flusher,
				requestID,
				`{"error":{"message":"`+
					jsonEscape(ev.Err.Error())+
					`"}}`,
			)

			_ = streaming.WriteDone(
				w,
				flusher,
			)

			return
		}
	}

	if err := <-done; err != nil {
		s.log.Warn(
			"direct provider error",
			"request_id", requestID,
			"err", err,
		)
	}
}

// writeEvent converts an internal Kafka event into an SSE event.
//
// Для Worker-backed heavy request здесь происходит важнейшее
// преобразование:
//
//     protocol.TypeStarted
//         -> metadata SSE
//
//     protocol.TypeCompleted
//         -> OpenAI-compatible final chunk
//
//     protocol.TypeFailed
//         -> SSE error
//
//     protocol.TypeRawSSE
//         -> raw provider SSE
func (s *Server) writeEvent(
	w http.ResponseWriter,
	flusher http.Flusher,
	ev protocol.Event,
) error {
	switch ev.Type {

	case protocol.TypeRawSSE:
		var p protocol.RawSSEPayload

		if json.Unmarshal(ev.Payload, &p) == nil {
			return streaming.WriteEvent(
				w,
				flusher,
				ev.EventID,
				p.Data,
			)
		}

		return nil

	case protocol.TypeCompleted,
		protocol.TypeFailed,
		protocol.TypeCancelled:

		return streaming.WriteEvent(
			w,
			flusher,
			ev.EventID,
			terminalChunk(ev),
		)

	default:
		return streaming.WriteEvent(
			w,
			flusher,
			ev.EventID,
			metaChunk(ev),
		)
	}
}

func isTerminal(t string) bool {
	return t == protocol.TypeCompleted ||
		t == protocol.TypeFailed ||
		t == protocol.TypeCancelled
}

// terminalChunk converts a terminal internal event to an
// OpenAI-compatible SSE chunk.
//
// ВАЖНО:
//
// Раньше completed event:
//
//     {
//       "payload": {
//         "content": "ответ модели"
//       }
//     }
//
// превращался в:
//
//     {
//       "choices": [{
//         "delta": {},
//         "finish_reason": "stop"
//       }]
//     }
//
// Поэтому клиент видел только факт завершения.
//
// Теперь Content попадает в:
//
//     choices[0].delta.content
//
// То есть клиент получит:
//
//     data: {
//       "id":"...",
//       "object":"chat.completion.chunk",
//       "choices":[{
//         "index":0,
//         "delta":{
//           "content":"ответ модели"
//         },
//         "finish_reason":"stop"
//       }]
//     }
//
// Это минимальное изменение, потому что Worker уже сохранил
// весь результат в CompletedPayload.Content.
func terminalChunk(ev protocol.Event) string {
	if ev.Type == protocol.TypeFailed {
		var p protocol.FailedPayload

		_ = json.Unmarshal(
			ev.Payload,
			&p,
		)

		payload := struct {
			ID      string `json:"id"`
			Object  string `json:"object"`
			Choices []struct {
				Index        int `json:"index"`
				Delta        struct{} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Error *struct {
				Message string `json:"message"`
			} `json:"error"`
		}{
			ID:     ev.RequestID,
			Object: "chat.completion.chunk",
		}

		payload.Error = &struct {
			Message string `json:"message"`
		}{
			Message: p.Error,
		}

		data, _ := json.Marshal(payload)

		return string(data)
	}

	var p protocol.CompletedPayload

	_ = json.Unmarshal(
		ev.Payload,
		&p,
	)

	fr := p.FinishReason

	if fr == "" {
		fr = "stop"
	}

	// Сначала формируем обычный OpenAI-compatible chunk.
	//
	// Content помещается именно в delta.content.
	//
	// Это важно для клиентов, которые ожидают стандартный
	// streaming Chat Completions формат.
	type delta struct {
		Content string `json:"content,omitempty"`
	}

	type choice struct {
		Index        int     `json:"index"`
		Delta        delta   `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	}

	payload := struct {
		ID      string   `json:"id"`
		Object  string   `json:"object"`
		Choices []choice `json:"choices"`
	}{
		ID:     ev.RequestID,
		Object: "chat.completion.chunk",
		Choices: []choice{
			{
				Index: 0,
				Delta: delta{
					Content: p.Content,
				},
				FinishReason: &fr,
			},
		},
	}

	data, _ := json.Marshal(payload)

	return string(data)
}

// metaChunk creates a small OpenAI-compatible chunk containing
// Gateway metadata.
//
// Например:
//
//     {
//       "id": "...",
//       "object": "chat.completion.chunk",
//       "_meta": {
//         "type": "started",
//         "sequence": 1
//       }
//     }
func metaChunk(ev protocol.Event) string {
	return `{"id":"` +
		ev.RequestID +
		`","object":"chat.completion.chunk","_meta":{"type":"` +
		ev.Type +
		`","sequence":` +
		itoa(ev.Sequence) +
		`}}`
}

// jsonEscape is retained for error payloads that are assembled manually.
func jsonEscape(s string) string {
	b, _ := json.Marshal(s)

	if len(b) < 2 {
		return ""
	}

	return string(
		b[1 : len(b)-1],
	)
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}

	var b [20]byte
	i := len(b)

	for v > 0 {
		i--

		b[i] = byte('0' + v%10)
		v /= 10
	}

	return string(b[i:])
}

func (s *Server) idempotentGet(key string) string {
	s.idemMu.Lock()
	defer s.idemMu.Unlock()

	return s.idem[key]
}

func (s *Server) idempotentSet(
	key string,
	id string,
) {
	s.idemMu.Lock()
	defer s.idemMu.Unlock()

	s.idem[key] = id
}
```

### Что конкретно изменилось

Фактически важная часть вот эта:

```go
var p protocol.CompletedPayload

_ = json.Unmarshal(ev.Payload, &p)

fr := p.FinishReason
if fr == "" {
	fr = "stop"
}

payload := struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Choices []choice `json:"choices"`
}{
	ID:     ev.RequestID,
	Object: "chat.completion.chunk",
	Choices: []choice{
		{
			Index: 0,
			Delta: delta{
				Content: p.Content,
			},
			FinishReason: &fr,
		},
	},
}

data, _ := json.Marshal(payload)

return string(data)
```

То есть теперь существующий:

```json
"payload": {
  "content": "..."
}
```

не теряется на границе Kafka → SSE.

---

# 2. `RunEventConsumer` менять не нужно

Текущий consumer Gateway уже делает именно то, что требуется:

```go
return consumer.Consume(ctx, func(rec kafka.Record) error {
	var ev protocol.Event

	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		log.Warn("bad event record", "err", err)
		return nil
	}

	s.jobs.Apply(ev)
	s.dispatch.Dispatch(ev)

	return nil
})
```

Это правильная архитектура: Kafka consumer не должен заниматься форматированием SSE. Он только принимает durable event и передаёт его в Dispatcher. 

Цепочка теперь получается:

```text
                        Kafka
                          │
                          │ llm.events
                          ▼
                ┌───────────────────┐
                │ RunEventConsumer   │
                └─────────┬─────────┘
                          │
                          │ protocol.Event
                          ▼
                ┌───────────────────┐
                │ Dispatcher        │
                └─────────┬─────────┘
                          │
                          │ stream.Ch
                          ▼
                ┌───────────────────┐
                │ streamJobWith()   │
                └─────────┬─────────┘
                          │
                          ▼
                    writeEvent()
                          │
             ┌────────────┴────────────┐
             │                         │
          started                   completed
             │                         │
             ▼                         ▼
       metaChunk()              terminalChunk()
                                       │
                                       │ p.Content
                                       ▼
                               delta.content
                                       │
                                       ▼
                                    SSE
                                       │
                                       ▼
                                    Client
```

Dispatcher уже рассчитан именно на такую доставку событий в live SSE stream. 

---

# 3. Что теперь должен получить клиент

После исправления ваш запрос:

```bash
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{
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
  }'
```

должен получить примерно:

```text
id: 06GCV1216CN3NX3KHVM539ZG5G-0000000001
data: {"id":"06GCV1216CN3NX3KHVM539ZG5G","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}

id: 06GCV1216CN3NX3KHVM539ZG5G-0000000002
data: {"id":"06GCV1216CN3NX3KHVM539ZG5G","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"**Программист и кот, который чинил программы**\n\nЖил-был программист..."}, "finish_reason":"stop"}]}

data: [DONE]
```

То есть **ответ LLM теперь реально попадёт пользователю**.

---

# 4. Почему я пока не предлагаю менять `streaming/sse.go`

Ваш `WriteEvent()` уже корректно умеет отправлять многострочный JSON:

```go
for _, line := range strings.Split(data, "\n") {
	fmt.Fprintf(&b, "data: %s\n", line)
}
```

Поэтому Markdown:

```text
**Программист и кот**

Жил-был программист...
```

будет корректно преобразован в:

```text
data: {"...":"**Программист и кот**\n
data: \n
data: Жил-был программист..."}
```

SSE-клиент после парсинга получит исходный JSON. Сам механизм `WriteEvent` для этой задачи менять не требуется. 

---

# 5. Важный момент: это пока НЕ настоящий streaming от Worker

Здесь есть архитектурное различие, которое сейчас важно не потерять.

Сейчас ваша схема:

```text
Client
  │
  │ stream=true/false
  ▼
Gateway
  │
  │ Kafka
  ▼
llm.requests
  │
  ▼
Worker
  │
  │ HTTP stream=false
  ▼
LLM
  │
  │ ВСЯ генерация
  ▼
Worker
  │
  │ completed.content = "весь ответ"
  ▼
llm.events
  │
  ▼
Gateway
  │
  │ один большой content chunk
  ▼
Client
```

То есть `stream=true` со стороны клиента **пока не означает streaming между Worker и LLM**.

Ваш Worker специально делает:

```go
chatReq.Stream = false
```

а `CompleteSync()` строит:

```json
{
  "stream": false
}
```

Поэтому для текущего MVP это **buffered completion**, а не token streaming.

Это согласуется с текущей архитектурой Worker: `CompleteSync()` получает целиком `protocol.ChatResponse`, после чего Worker формирует `CompletedPayload.Content`.

---

# 6. Что потребуется для `stream=true` и думающих моделей

Здесь я бы **не смешивал две задачи**.

## Этап A — текущий MVP

Оставить:

```text
Kafka request
      ↓
Worker
      ↓
LLM stream=false
      ↓
полный response
      ↓
llm.events completed
      ↓
Gateway
      ↓
SSE
```

Это уже исправляется одним изменением выше.

---

# Этап B — настоящий streaming

Для:

```json
{
  "model": "heavy",
  "stream": true
}
```

нужно сделать другую семантику.

Например:

```text
Kafka
  │
  ▼
Worker
  │
  │ stream=true
  ▼
LLM
  │
  ├── reasoning chunk
  ├── reasoning chunk
  ├── reasoning chunk
  ├── content chunk
  ├── content chunk
  ├── content chunk
  └── final chunk
  │
  ▼
Worker
  │
  ├── llm.events sequence=1 started
  ├── llm.events sequence=2 reasoning
  ├── llm.events sequence=3 reasoning
  ├── llm.events sequence=4 content
  ├── llm.events sequence=5 content
  ├── ...
  └── llm.events sequence=N completed
  │
  ▼
Gateway
  │
  ▼
SSE
```

И вот здесь появляется принципиально важная проблема.

## Kafka message = единица durable processing

Нельзя делать:

```text
получил Kafka message
    ↓
запустил goroutine
    ↓
MarkMessage()
    ↓
генерация ещё идёт
```

Потому что Kafka уже будет считать request обработанным.

Правильнее:

```text
Kafka request
     │
     ▼
Worker processing
     │
     ├── publish started
     ├── publish chunk 1
     ├── publish chunk 2
     ├── publish chunk 3
     ├── ...
     ├── publish completed
     │
     ▼
return nil
     │
     ▼
MarkMessage()
```

То есть **offset подтверждается только после terminal event**.

---

# 7. Главный подводный камень с long-running reasoning

Для думающей модели:

```text
HTTP request
       │
       ▼
LLM
       │
       │ 10 секунд reasoning
       │
       │ 20 секунд reasoning
       │
       │ 30 секунд reasoning
       ▼
content
```

нельзя полагаться только на общий timeout:

```env
HEAVY_LLM_TIMEOUT=2h
```

Нужны минимум три независимых ограничения:

```text
ConnectTimeout
HeaderTimeout
IdleTimeout
GenerationTimeout
```

У вас они уже предусмотрены в `OpenAIConfig`, а `http.Client.Timeout` специально не используется, поскольку генерация может длиться часами.

Это правильная база для дальнейшего streaming.

---

# 8. Но есть ещё более важный Kafka-подводный камень

У вас сейчас:

```env
KAFKA_PARTITIONS=3
HEAVY_WORKERS=2
```

Если модель начинает думать несколько минут:

```text
partition 0 -> generation 5 min
partition 1 -> generation 5 min
partition 2 -> waiting
```

это нормально для вашего текущего semaphore-based Worker.

Но появляется проблема Kafka consumer group rebalance.

Во время очень длинной обработки нельзя допускать, чтобы `ConsumeClaim()` зависал навсегда и не реагировал на:

```go
session.Context().Done()
```

У вас это уже учтено в Worker:

```go
case <-sessionCtx.Done():
	return sessionCtx.Err()
```

И HTTP request к LLM также должен быть связан с этим context:

```go
CompleteSync(sessionCtx, ...)
```

чтобы при rebalance:

```text
Kafka session cancelled
       ↓
HTTP context cancelled
       ↓
LLM HTTP request cancelled
       ↓
Worker returns
       ↓
partition can move
```

Это особенно важно для `stream=true`.

---

# 9. Для настоящего streaming я бы изменил protocol

Сейчас:

```go
CompletedPayload {
    Content
    Reasoning
    Usage
    FinishReason
}
```

идеален для buffered response.

Но для streaming лучше иметь отдельное событие, например:

```go
type DeltaPayload struct {
	Content   string `json:"content,omitempty"`
	Reasoning string `json:"reasoning,omitempty"`
}
```

и:

```text
started
   sequence 1

delta
   sequence 2
   content="..."

delta
   sequence 3
   content="..."

delta
   sequence 4
   reasoning="..."

delta
   sequence 5
   reasoning="..."

completed
   sequence 6
   usage=...
   finish_reason=stop
```

Тогда Gateway сможет непосредственно преобразовывать:

```json
{
  "type": "delta",
  "payload": {
    "content": "Жил-был "
  }
}
```

в:

```text
data: {
  "id":"...",
  "object":"chat.completion.chunk",
  "choices":[{
    "index":0,
    "delta":{
      "content":"Жил-был "
    },
    "finish_reason":null
  }]
}
```

Следующий:

```text
data: {
  ...
  "delta":{
    "content":"программист "
  }
}
```

и т. д.

---

# 10. Reasoning нельзя смешивать с content

Для reasoning-моделей я бы сохранил две независимые сущности:

```json
{
  "reasoning": "..."
}
```

и:

```json
{
  "content": "..."
}
```

Worker должен агрегировать их отдельно:

```text
reasoning accumulator
        │
        ├── "Сначала..."
        ├── "Нужно понять..."
        └── "Следовательно..."
        
content accumulator
        │
        ├── "Программист..."
        ├── "сидел..."
        └── "за компьютером..."
```

И только в `completed`:

```json
{
  "content": "...",
  "reasoning": "...",
  "reasoning_available": true
}
```

Это особенно важно для моделей, которые используют:

```json
"reasoning_content": "..."
```

или:

```json
"reasoning": "..."
```

Ваш `ParseChunk()` уже частично подготовлен именно к этому: он умеет извлекать `content`, `reasoning_content`, `reasoning`, `finish_reason` и `usage`. Поэтому существующий provider layer уже содержит хорошую основу для следующего этапа.

---

# 11. Ещё один важный момент: `stream=true` должен дойти до Kafka

Сейчас Gateway делает:

```go
rawBody, _ := json.Marshal(req)
```

и кладёт исходный request в:

```text
llm.requests
```

Это хорошо.

Поэтому `stream` должен просто оставаться частью:

```go
protocol.ChatRequest
```

и не теряться при:

```text
Gateway
   ↓
Request.Payload
   ↓
Kafka
   ↓
Worker
```

Сейчас же Worker сознательно переопределяет:

```go
chatReq.Stream = false
```

для MVP.

Для следующей версии логика должна стать примерно:

```go
stream := chatReq.Stream

providerReq := &providers.ChatRequest{
    Model:    req.Model,
    Stream:   stream,
    Extra:    req.Payload,
}
```

То есть **не заставлять Worker всегда использовать `false`**.

Но это изменение нельзя делать изолированно: если просто поменять `false` на `chatReq.Stream`, Worker начнёт получать streaming response, а текущий `SyncProvider` ожидает целый `ChatResponse`. Это уже другой execution path.

---

# 12. Поэтому последовательность изменений я бы оставил такой

### Сейчас — минимальный фикс

```text
Worker
  |
  | stream=false
  v
LLM
  |
  | complete response
  v
CompletedPayload.Content
  |
  v
llm.events
  |
  v
Gateway
  |
  v
terminalChunk()
  |
  v
delta.content
  |
  v
SSE client
```

**Меняем только `internal/api/chat.go`.**

---

### Следующий этап — streaming Worker

Добавить:

```text
Worker
  |
  | stream=true
  v
OpenAIClient.Complete()
  |
  +--> EventRawSSE / Delta
  |
  +--> EventDone
```

и Kafka protocol:

```text
started
delta*
completed
```

---

### После этого — reasoning

Добавить:

```text
delta.reasoning
delta.content
```

с независимой агрегацией.

---

### И только после этого — heartbeat

Для очень долгих reasoning generation:

```text
started
heartbeat
heartbeat
heartbeat
reasoning
reasoning
content
content
completed
```

Heartbeat нужен прежде всего для operational visibility и контроля idle/liveness, а не для имитации токенов.

---

## Итог

У вас сейчас **Worker уже успешно генерирует правильный `CompletedPayload.Content`**. Проблема находится исключительно на последнем преобразовании:

```text
CompletedPayload.Content
          ↓
      terminalChunk()
          ↓
        delta:{}
```

Нужно сделать:

```text
CompletedPayload.Content
          ↓
      terminalChunk()
          ↓
delta:{"content":"..."}
```

После этого текущая архитектура:

```text
Gateway
  ↓
llm.requests
  ↓
Worker
  ↓
LLM
  ↓
llm.events
  ↓
Gateway consumer
  ↓
Dispatcher
  ↓
SSE
  ↓
Client
```

начнёт передавать **не только `started/completed`, но и фактический ответ модели**.

Для `stream=true` я бы пока **не трогал Worker `CompleteSync()`**: сначала зафиксировать этот buffered path, а затем отдельным изменением добавить durable `delta` events в `llm.events`. Это позволит не смешать две разные модели доставки и сохранить корректную семантику Kafka offset/ack при много­минутном reasoning.



Да. Сейчас проблема в архитектуре **не Kafka**, а в том, что Gateway уже отправляет клиенту `started` и финальный `stop`, но **не превращает `llm.completed` в SSE chunk с `content`**.

У вас фактически происходит:

```text
Client
  │
  │ POST /v1/chat/completions
  ▼
Gateway
  │
  ├── llm.requests ───────────────► Kafka
  │
  ▼
SSE
  │
  ├── started
  │
  └── stop
       ↑
       │
       └── Gateway считает запрос завершённым
```

А Worker параллельно делает:

```text
Kafka llm.requests
       │
       ▼
Worker
       │
       ▼
LLM
       │
       ▼
Kafka llm.completed
       │
       │ content = "Программист и кот..."
       ▼
     НИКУДА В SSE
```

То есть `llm.completed` сейчас записывается корректно, но Gateway его не использует для формирования ответа клиенту.

## Как клиент должен получать ответ

Для вашего текущего **non-streaming MVP** я бы не усложнял архитектуру.

Клиент должен получить:

```text
id: ...-0000000001
data: {"_meta":{"type":"started","sequence":1}}

id: ...-0000000002
data: {
  "id":"06GCV...",
  "object":"chat.completion.chunk",
  "choices":[{
    "index":0,
    "delta":{
      "content":"**Программист и кот..."
    }
  }]
}

id: ...-0000000003
data: {
  "id":"06GCV...",
  "object":"chat.completion.chunk",
  "choices":[{
    "index":0,
    "delta":{},
    "finish_reason":"stop"
  }]
}

data: [DONE]
```

Причём **источником текста должен быть `llm.completed`**.

---

# Минимальный фикс

Судя по текущему контракту Worker, у вас уже есть:

```text
llm.events
    started
    completed

llm.completed
    полный результат
```

Для минимального исправления Gateway должен при получении terminal `completed` event **загрузить соответствующий `llm.completed` и отправить `content` клиенту**.

Но здесь есть важный момент: если Gateway уже получает `TypeCompleted` из `llm.events`, ему вообще не обязательно отдельно ждать `llm.completed`, **если `CompletedPayload` уже содержит `Content`**.

У вас Worker публикует:

```go
payload := protocol.CompletedPayload{
    FinishReason:       finishReason,
    Usage:              usage,
    Content:            content,
    Reasoning:          "",
    ReasoningAvailable: false,
    Events:             2,
    DurationMS:         time.Since(startedAt).Milliseconds(),
}
```

То есть **самый минимальный фикс — использовать `Content` из `llm.events`**.

Сейчас Gateway, судя по результату:

```text
started
stop
DONE
```

обрабатывает:

```text
TypeStarted
TypeCompleted
```

примерно как:

```go
case protocol.TypeStarted:
    // SSE started

case protocol.TypeCompleted:
    // SSE finish
```

А нужно:

```go
case protocol.TypeCompleted:
    // сначала отправить content
    // затем finish
```

### Логика должна стать такой

```go
case protocol.TypeCompleted:
    // 1. отправить content
    // 2. отправить finish_reason=stop
    // 3. [DONE]
```

---

## Что конкретно добавить

Если ваш обработчик `completed` получает:

```go
protocol.CompletedPayload
```

то минимально:

```go
case protocol.TypeCompleted:
	var payload protocol.CompletedPayload

	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("decode completed event: %w", err)
	}

	// Сначала отдаём пользователю фактический текст модели.
	if payload.Content != "" {
		if err := sse.Write(
			ChatCompletionChunk{
				ID:     requestID,
				Object: "chat.completion.chunk",
				Choices: []Choice{
					{
						Index: 0,
						Delta: Delta{
							Content: payload.Content,
						},
					},
				},
			},
		); err != nil {
			return err
		}
	}

	// Затем финальный chunk.
	if err := sse.Write(
		ChatCompletionChunk{
			ID:     requestID,
			Object: "chat.completion.chunk",
			Choices: []Choice{
				{
					Index:        0,
					Delta:        Delta{},
					FinishReason: ptr("stop"),
				},
			},
		},
	); err != nil {
		return err
	}

	// И только после этого закрываем SSE.
	return sse.Done()
```

Но **не вставляйте этот код вслепую** — у вас уже есть собственные типы SSE/Gateway, поэтому названия `sse.Write`, `ChatCompletionChunk`, `Choice` и т.д. могут отличаться.

---

# Ещё важнее: `llm.completed` сейчас вообще не нужен Gateway

Для вашей текущей схемы я бы оставил разделение следующим:

```text
                     ┌─────────────────────┐
                     │     llm.requests    │
                     └──────────┬──────────┘
                                │
                                ▼
                         ┌─────────────┐
                         │   Worker    │
                         └──────┬──────┘
                                │
                                ▼
                              LLM
                                │
                ┌───────────────┴───────────────┐
                │                               │
                ▼                               ▼
          llm.events                       llm.completed
          event stream                    durable result
                │
                ▼
             Gateway
                │
                ▼
              SSE
                │
                ▼
             Client
```

### `llm.events`

Используется для **live lifecycle**:

```text
queued
started
completed
failed
```

Именно Gateway слушает этот поток.

### `llm.completed`

Используется для **durable result**:

```json
{
  "request_id": "...",
  "status": "completed",
  "content": "...",
  "usage": {}
}
```

Его могут использовать:

* audit service;
* history service;
* RAG;
* billing;
* persistence;
* аналитика;
* повторная выдача результата.

Gateway для текущего live-запроса может вообще его не читать.

---

# Но есть одна проблема в вашем текущем выводе

Сейчас Gateway показывает:

```text
id: ...0000000001
data: {"_meta":{"type":"started","sequence":1}}

id: ...0000000002
data: {
    "choices":[{
        "delta":{},
        "finish_reason":"stop"
    }]
}

data: [DONE]
```

Это означает, что Gateway **уже получает `completed` event**, потому что именно Worker публикует:

```go
protocol.TypeCompleted
```

с sequence `2`.

Следовательно, минимальный фикс почти наверняка находится **в обработчике `TypeCompleted` Gateway**, а не в Kafka consumer Worker.

Нужно изменить его с логики:

```text
completed event
      ↓
finish chunk
      ↓
DONE
```

на:

```text
completed event
      ↓
payload.Content
      ↓
content chunk
      ↓
finish chunk
      ↓
DONE
```

---

## Какой должен быть результат

После фикса ваш `curl -N` должен получать примерно:

```text
id: 06GCV1216CN3NX3KHVM539ZG5G-0000000001

data: {"id":"06GCV1216CN3NX3KHVM539ZG5G","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}

id: 06GCV1216CN3NX3KHVM539ZG5G-0000000002

data: {"id":"06GCV1216CN3NX3KHVM539ZG5G","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"**Программист и кот, который чинил программы**\n\nЖил-был программист..."}}]}

id: 06GCV1216CN3NX3KHVM539ZG5G-0000000003

data: {"id":"06GCV1216CN3NX3KHVM539ZG5G","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

При этом **не нужно сейчас переделывать Worker на streaming**. Он уже правильно делает:

```text
LLM → полный response → llm.events + llm.completed
```

Для вашего текущего MVP достаточно исправить **Gateway consumer `llm.events` → SSE**, чтобы `CompletedPayload.Content` реально попадал клиенту.

Если покажете текущие файлы Gateway, которые обрабатывают `llm.events` и формируют SSE (скорее всего `internal/gateway/...` / `internal/http/...`), я могу дать **точечный минимальный patch без изменения архитектуры**.

