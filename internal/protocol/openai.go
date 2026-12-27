package protocol

import "encoding/json"

// SwaggerChatMessage описывает ChatMessage для OpenAPI.
//
// Реальный ChatMessage использует json.RawMessage, потому что OpenAI-compatible
// API допускает различные формы content. Swag не умеет корректно раскрывать
// json.RawMessage, поэтому для документации используется отдельная модель.
type SwaggerChatMessage struct {
	Role    string `json:"role" example:"user"`
	Content string `json:"content" example:"Расскажи историю про программиста и кота"`
	Name    string `json:"name,omitempty" example:"user"`
}

// SwaggerChatRequest описывает входящий OpenAI-compatible request.
//
// Это исключительно документационная модель. Runtime продолжает использовать
// ChatRequest с json.RawMessage и Extra.
type SwaggerChatRequest struct {
	Model               string               `json:"model" example:"heavy"`
	Messages            []SwaggerChatMessage `json:"messages"`
	Stream              bool                 `json:"stream,omitempty" example:"false"`
	Temperature         *float64             `json:"temperature,omitempty" example:"0.7"`
	TopP                *float64             `json:"top_p,omitempty" example:"0.9"`
	MaxTokens           *int                 `json:"max_tokens,omitempty" example:"1024"`
	MaxCompletionTokens *int                 `json:"max_completion_tokens,omitempty" example:"1024"`
	Stop                string               `json:"stop,omitempty"`
	PresencePenalty     *float64             `json:"presence_penalty,omitempty" example:"0"`
	FrequencyPenalty    *float64             `json:"frequency_penalty,omitempty" example:"0"`
}

// ChatMessage is an OpenAI-compatible chat message. Extra provider-specific
// fields are preserved via Extra.
type ChatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content,omitempty"`
	Name    string          `json:"name,omitempty"`
	// ToolCallID обязателен для tool-сообщений (результат
	// выполнения тулзы хarness'ом) — AUD-38.
	ToolCallID string `json:"tool_call_id,omitempty"`
	// Refusal — отказ модели при response_format (OpenAI).
	Refusal          *string                    `json:"refusal,omitempty"`
	ReasoningContent string                     `json:"reasoning_content,omitempty"`
	ToolCalls        []ToolCall                 `json:"tool_calls,omitempty"`
	Extra            map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields.
func (m *ChatMessage) UnmarshalJSON(b []byte) error {
	type alias ChatMessage

	var a alias
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}

	*m = ChatMessage(a)

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		return err
	}

	m.Extra = map[string]json.RawMessage{}

	for k, v := range fields {
		switch k {
		case "role", "content", "name", "tool_call_id", "refusal":
		default:
			m.Extra[k] = v
		}
	}

	return nil
}

// MarshalJSON emits known and preserved unknown fields.
func (m ChatMessage) MarshalJSON() ([]byte, error) {
	type alias ChatMessage

	base, err := json.Marshal(alias(m))
	if err != nil {
		return nil, err
	}

	if len(m.Extra) == 0 {
		return base, nil
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(base, &obj); err != nil {
		return nil, err
	}

	for k, v := range m.Extra {
		if _, ok := obj[k]; !ok {
			obj[k] = v
		}
	}

	return json.Marshal(obj)
}

// ChatRequest is an OpenAI-compatible chat completion request.
// Unknown top-level fields are preserved in Extra so provider-specific
// parameters are not lost when forwarding to upstream providers.
type ChatRequest struct {
	Model               string          `json:"model"`
	Messages            []ChatMessage   `json:"messages"`
	Stream              bool            `json:"stream,omitempty"`
	Temperature         *float64        `json:"temperature,omitempty"`
	TopP                *float64        `json:"top_p,omitempty"`
	MaxTokens           *int            `json:"max_tokens,omitempty"`
	MaxCompletionTokens *int            `json:"max_completion_tokens,omitempty"`
	Stop                json.RawMessage `json:"stop,omitempty"`
	PresencePenalty     *float64        `json:"presence_penalty,omitempty"`
	FrequencyPenalty    *float64        `json:"frequency_penalty,omitempty"`
	ResponseFormat      json.RawMessage `json:"response_format,omitempty"`
	StreamOptions       json.RawMessage `json:"stream_options,omitempty"`

	// AUD-38: поля OpenAI Chat Completions, ранее шедшие только
	// passthrough-ом через Extra. Типизация даёт валидацию и
	// KILG-обработку; passthrough в провайдера не изменён
	// (providers.ChatRequest.Extra — исходный JSON).
	N         *int               `json:"n,omitempty"`
	LogitBias map[string]float64 `json:"logit_bias,omitempty"`
	User      string             `json:"user,omitempty"`
	Seed      *int64             `json:"seed,omitempty"`
	Tools     []ToolDefinition   `json:"tools,omitempty"`
	// ToolChoice — строка ("none"|"auto"|"required") либо объект
	// {"type":"function","function":{"name":...}}; RawMessage
	// сохраняет точный вид для passthrough.
	ToolChoice        json.RawMessage            `json:"tool_choice,omitempty"`
	ParallelToolCalls *bool                      `json:"parallel_tool_calls,omitempty"`
	ReasoningEffort   string                     `json:"reasoning_effort,omitempty"`
	Metadata          map[string]string          `json:"metadata,omitempty"`
	ServiceTier       string                     `json:"service_tier,omitempty"`
	Modalities        []string                   `json:"modalities,omitempty"`
	Audio             *AudioOptions              `json:"audio,omitempty"`
	Extra             map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields.
func (r *ChatRequest) UnmarshalJSON(b []byte) error {
	type alias ChatRequest

	var a alias
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}

	*r = ChatRequest(a)

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		return err
	}

	r.Extra = map[string]json.RawMessage{}

	for k, v := range fields {
		switch k {
		case "model", "messages", "stream", "temperature", "top_p",
			"max_tokens", "max_completion_tokens", "stop",
			"presence_penalty", "frequency_penalty", "response_format",
			"stream_options", "n", "logit_bias",
			responsesRoleUser, "seed",
			"tools", "tool_choice", "parallel_tool_calls",
			"reasoning_effort", "metadata", "service_tier",
			"modalities", "audio":
		default:
			r.Extra[k] = v
		}
	}

	return nil
}

// MarshalJSON emits known and preserved unknown fields.
func (r ChatRequest) MarshalJSON() ([]byte, error) {
	type alias ChatRequest

	base, err := json.Marshal(alias(r))
	if err != nil {
		return nil, err
	}

	if len(r.Extra) == 0 {
		return base, nil
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(base, &obj); err != nil {
		return nil, err
	}

	for k, v := range r.Extra {
		if _, ok := obj[k]; !ok {
			obj[k] = v
		}
	}

	return json.Marshal(obj)
}

// ChatResponse is a non-streaming OpenAI-compatible response.
type ChatResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []Choice `json:"choices"`
	Usage   *Usage   `json:"usage,omitempty"`
}

// Choice is one completion choice.
type Choice struct {
	Index        int         `json:"index"`
	Message      ChatMessage `json:"message"`
	FinishReason *string     `json:"finish_reason"`
}

// ToolCall is one tool/function call returned by the model.
//
// Index используется только для склейки streaming-дельт по OpenAI-спеке;
// в non-streaming ответе он опускается (omitempty).
type ToolCall struct {
	Index    int          `json:"index,omitempty"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function ToolFunction `json:"function"`
}

// ToolFunction carries the name and raw JSON arguments of a tool call.
type ToolFunction struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// ToolDefinition — описание тулзы в tools[] запроса (AUD-38).
// KILG не исполняет тулзы: определения только валидируются и
// передаются провайдеру как есть.
type ToolDefinition struct {
	Type     string                 `json:"type"`
	Function ToolDefinitionFunction `json:"function"`
}

// ToolDefinitionFunction — function-схема тулзы (JSON Schema
// в Parameters сохраняется как есть).
type ToolDefinitionFunction struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
	Strict      *bool           `json:"strict,omitempty"`
}

// AudioOptions — audio-настройки запроса (OpenAI audio modality).
type AudioOptions struct {
	Voice  string               `json:"voice,omitempty"`
	Format *AudioResponseFormat `json:"format,omitempty"`
}

// AudioResponseFormat — формат аудио в ответе.
type AudioResponseFormat struct {
	Format string `json:"format,omitempty"`
}

// MergeToolCallDeltas merges streaming tool call deltas into dst by
// index: id/type/name overwrite when non-empty, arguments accumulate.
//
// Дельты без поля index (non-streaming объект) не склеиваются —
// используйте прямое присваивание.
func MergeToolCallDeltas(dst []ToolCall, src []ToolCall) []ToolCall {
	for _, s := range src {
		merged := false

		for i := range dst {
			if dst[i].Index != s.Index {
				continue
			}

			if s.ID != "" {
				dst[i].ID = s.ID
			}

			if s.Type != "" {
				dst[i].Type = s.Type
			}

			if s.Function.Name != "" {
				dst[i].Function.Name = s.Function.Name
			}

			dst[i].Function.Arguments += s.Function.Arguments
			merged = true

			break
		}

		if !merged {
			dst = append(dst, s)
		}
	}

	return dst
}

// Usage reports token accounting.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
	// ReasoningTokens — опционально, AUD-34: часть
	// провайдеров репортит reasoning-токены плоским полем
	// (llama.cpp пока не репортит — см. CompletionTokensDetails).
	ReasoningTokens int `json:"reasoning_tokens,omitempty"`
	// CompletionTokensDetails — формат OpenAI/vLLM (AUD-34).
	CompletionTokensDetails *CompletionTokensDetails `json:"completion_tokens_details,omitempty"`
}

// CompletionTokensDetails — детали completion-токенов (AUD-34).
type CompletionTokensDetails struct {
	ReasoningTokens int `json:"reasoning_tokens,omitempty"`
}

// ChatChunk is a streaming OpenAI-compatible chunk.
type ChatChunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []ChunkChoice `json:"choices"`
	Usage   *Usage        `json:"usage,omitempty"`
}

// ChunkChoice is a streaming choice with a delta.
type ChunkChoice struct {
	Index        int         `json:"index"`
	Delta        ChatMessage `json:"delta"`
	FinishReason *string     `json:"finish_reason"`
}

// ModelCapabilities — возможности провайдера модели
// (additive-поле /v1/models, AUD-38 Phase 5). Отражает
// providers.Capabilities; неизвестные возможности не
// выдумываются.
type ModelCapabilities struct {
	ChatCompletions   bool `json:"chat_completions"`
	Streaming         bool `json:"streaming"`
	ToolCalling       bool `json:"tool_calling"`
	ParallelToolCalls bool `json:"parallel_tool_calls"`
	Reasoning         bool `json:"reasoning"`
	DeveloperRole     bool `json:"developer_role"`
	Vision            bool `json:"vision"`
	Video             bool `json:"video"`
	Audio             bool `json:"audio"`
	JSONMode          bool `json:"json_mode"`
	JSONSchema        bool `json:"json_schema"`
	Embeddings        bool `json:"embeddings"`
	UsageInStreaming  bool `json:"usage_in_streaming"`
}

// ModelInfo is an entry in /v1/models.
type ModelInfo struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
	// Provider and context window size (AUD-37 UI).
	// Additive fields: older clients ignore them (BC).
	Provider      string `json:"provider,omitempty"`
	ContextLength int64  `json:"context_length,omitempty"`
	// Capabilities — additive (AUD-38); nil, если провайдер
	// не известен (нет выдуманных данных).
	Capabilities *ModelCapabilities `json:"capabilities,omitempty"`
}

// ModelsList is the /v1/models response.
type ModelsList struct {
	Object string      `json:"object"`
	Data   []ModelInfo `json:"data"`
}

// JobInfo is the async job status response.
type JobInfo struct {
	ID        string `json:"id"`
	Object    string `json:"object"`
	Status    string `json:"status"`
	Provider  string `json:"provider,omitempty"`
	Model     string `json:"model,omitempty"`
	Sequence  uint64 `json:"sequence"`
	CreatedAt string `json:"created_at,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	// CompletedAt — время терминального перехода (completed/
	// failed/cancelled); пусто для queued/running.
	CompletedAt  string `json:"completed_at,omitempty"`
	FinishReason string `json:"finish_reason,omitempty"`
	Error        string `json:"error,omitempty"`
	// Итоговый результат (async mode): заполняется после completed.
	Content     string          `json:"content,omitempty"`
	Reasoning   string          `json:"reasoning,omitempty"`
	ToolCalls   []ToolCall      `json:"tool_calls,omitempty"`
	Usage       json.RawMessage `json:"usage,omitempty"`
	ReasoningOK bool            `json:"reasoning_available"`
}

// JobAccepted is the response for async job creation.
type JobAccepted struct {
	ID     string `json:"id"`
	Object string `json:"object"`
	Status string `json:"status"`
}
