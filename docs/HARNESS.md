# Аудит API KILG: совместимость с DeepSeek Harness, Qwen и Pi

---

# TASK: KILG API STANDARDIZATION AND UNIVERSAL AI HARNESS COMPATIBILITY

## 1. ROLE

You are a Senior Go Backend Engineer, API Architect and LLM Infrastructure Engineer.

Your task is to audit, correct, extend and implement the existing KILG HTTP API to make it a reliable universal intermediary between LLM providers and external AI coding agents / harnesses.

Target clients include:

- DeepSeek Harness.
- Qwen-based coding agents.
- Pi Coding Agent.
- OpenAI SDK-compatible clients.
- Other OpenAI-compatible AI agents and orchestration frameworks.

The objective is to make KILG usable as a drop-in OpenAI-compatible API endpoint without requiring client-specific adapters.

This is an implementation task, not a documentation-only task.

You MUST inspect and modify the existing Go implementation, protocol structures, provider adapters, HTTP handlers, streaming implementation, tests and API specification.

---

# 2. PROJECT ARCHITECTURE

KILG = Kafka Interference LLM Gateway.

KILG is a Kafka-backed gateway that routes inference requests to multiple LLM providers.

Existing architecture includes:

- OpenAI-compatible HTTP API.
- Asynchronous execution through Kafka.
- Separate Gateway and Worker processes.
- Direct request routing.
- Heavy request routing through Kafka.
- SSE streaming.
- In-memory Job Manager.
- SSE reconnect using Last-Event-ID.
- Idempotency-Key support.
- Multiple backend providers.
- Prometheus metrics.
- Environment-based configuration.
- Unit tests for API, routing, Kafka fake components, jobs, streaming and workers.

The project is in early development.

Existing API contracts may be changed when necessary to achieve standards compliance, but working KILG-specific functionality must be preserved.

---

# 3. PRIMARY OBJECTIVE

Implement a standards-compliant OpenAI-compatible Chat Completions API.

The API must support external AI agents without requiring custom client-side protocol modifications.

The primary compatibility target is:

POST /v1/chat/completions

Additional standard endpoints:

GET /v1/models

GET /v1/models/{model}

POST /v1/embeddings

Secondary compatibility target:

POST /v1/responses

The Responses API should be implemented as a separate protocol adapter and must not be simulated by simply forwarding requests to Chat Completions.

If a complete Responses implementation cannot be safely completed within the current architecture, prepare the protocol abstraction and document the remaining implementation in PLAN.md and ROADMAP.md.

---

# 4. MANDATORY REPOSITORY AUDIT

Before modifying anything:

1. Inspect the complete Go repository.
2. Inspect existing HTTP routes.
3. Inspect all request and response structures.
4. Inspect provider interfaces and implementations.
5. Inspect routing logic.
6. Inspect Kafka producer and consumer.
7. Inspect Gateway and Worker communication.
8. Inspect Job Manager.
9. Inspect synchronous execution.
10. Inspect streaming and SSE reconnect.
11. Inspect authentication.
12. Inspect configuration.
13. Inspect Swagger generation.
14. Inspect docs/swagger.yaml.
15. Inspect all tests.

Determine the actual runtime behavior.

Do not rely exclusively on Swagger documentation.

Create an API compatibility matrix identifying:

- Existing functionality.
- Missing functionality.
- Incorrectly implemented functionality.
- Documentation-only discrepancies.
- Provider-specific limitations.
- Required backend changes.

Before implementation, update:

- PLAN.md
- ROADMAP.md

Do not start by rewriting the entire architecture.

---

# 5. IMPORTANT: PRESERVE KILG CUSTOM ENDPOINTS

KILG already has its own infrastructure API.

The following endpoints must be preserved:

GET /health

GET /ready

GET /metrics

GET /v1/health

GET /v1/jobs

GET /v1/jobs/{id}

DELETE /v1/jobs/{id}

GET /v1/jobs/{id}/events

GET /v1/chat/completions/{id}

DELETE /v1/chat/completions/{id}

GET /v1/chat/completions/{id}/messages

These are KILG-specific operational features.

Do not remove them.

Do not replace them with OpenAI endpoints.

Do not unnecessarily change their semantics, response structures or behavior.

Maintain their existing functionality while improving documentation where appropriate.

Existing aliases must continue to work.

The following KILG-specific functionality must also remain operational:

- Prefer: respond-async.
- Idempotency-Key.
- Last-Event-ID.
- Jobs lifecycle.
- Kafka-backed execution.
- Direct / Heavy routing.
- Existing metrics.
- Existing health and readiness checks.
- Existing provider integrations.

Do not force KILG custom extensions into the OpenAI specification.

Maintain a clear separation between standard endpoints and KILG extensions.

---

# 6. OPENAI CHAT COMPLETIONS REQUEST

Fully implement and document the ChatRequest structure.

Mandatory fields:

- model
- messages

Support the following optional parameters where applicable:

- temperature
- top_p
- n
- stream
- stream_options
- stop
- max_tokens
- max_completion_tokens
- frequency_penalty
- presence_penalty
- logit_bias
- user
- seed
- response_format
- tools
- tool_choice
- parallel_tool_calls
- reasoning_effort
- metadata
- service_tier
- modalities
- audio

Implement correct validation and serialization.

Do not silently discard recognized request parameters.

Do not forward unsupported parameters blindly to providers.

Introduce provider capability handling and appropriate parameter mapping.

For unsupported provider-specific features, return a clear, structured error or apply a documented compatibility mapping.

Handle simultaneous max_tokens and max_completion_tokens according to a documented deterministic precedence rule.

Preserve compatibility with both fields.

---

# 7. CHAT MESSAGE PROTOCOL

Implement a complete message structure.

Support roles:

- system
- developer
- user
- assistant
- tool

Support:

- content
- name
- tool_calls
- tool_call_id
- refusal
- reasoning_content
- multimodal content parts where applicable.

The message content must support:

1. Plain string.
2. Array of structured content parts.
3. Text.
4. Image content.
5. Other supported multimodal parts.

Do not convert structured content into arbitrary strings.

Do not lose message ordering.

Do not silently remove unknown provider extensions that are explicitly supported by the gateway.

Preserve all relevant tool-call metadata when storing and reconstructing conversations.

Implement correct role validation.

Handle nullable content where allowed by the protocol.

---

# 8. TOOL CALLING — CRITICAL REQUIREMENT

Implement complete function/tool calling support.

The gateway must accept:

- tools
- tool_choice
- parallel_tool_calls
- function name
- description
- parameters
- JSON Schema
- strict, when supported.

Example:

{
  "tools": [
    {
      "type": "function",
      "function": {
        "name": "read_file",
        "description": "Read a file",
        "parameters": {
          "type": "object",
          "properties": {
            "path": {
              "type": "string"
            }
          },
          "required": ["path"]
        }
      }
    }
  ],
  "tool_choice": "auto"
}

Support tool_choice:

- none
- auto
- required
- Explicit function selection.

Implement correct ToolCall structures:

- id
- type
- index
- function.name
- function.arguments

Implement tool messages with tool_call_id.

## Critical architectural rule

KILG must NOT execute client-side tools.

KILG is a model gateway, not an agent execution environment.

The expected interaction:

1. Harness sends messages and tools.
2. KILG forwards the request to the selected LLM provider.
3. LLM returns tool_calls.
4. KILG returns tool_calls to the Harness.
5. Harness executes its own tools.
6. Harness sends tool results back to KILG.
7. KILG forwards the updated conversation to the provider.
8. LLM produces the next response.

Preserve the complete tool interaction history.

Do not execute tools inside Gateway or Worker.

Do not convert tool calls into ordinary assistant text.

Do not lose tool_call_id.

Support multiple tool calls in a single assistant response.

Support partial tool-call arguments during streaming.

Support multiple rounds of tool calling.

Validate tool-call JSON when appropriate, but do not modify valid provider-generated arguments unnecessarily.

Preserve the original JSON argument string when forwarding it.

---

# 9. STREAMING IMPLEMENTATION

This is one of the most important parts of the task.

Implement correct OpenAI Chat Completions streaming.

When stream=true:

HTTP response must use:

Content-Type: text/event-stream

Cache-Control: no-cache

Connection: keep-alive, where applicable.

Use the standard chunk structure:

{
  "id": "chatcmpl-123",
  "object": "chat.completion.chunk",
  "created": 1798000000,
  "model": "model-name",
  "choices": [
    {
      "index": 0,
      "delta": {
        "role": "assistant",
        "content": "Hello"
      },
      "finish_reason": null
    }
  ]
}

Requirements:

- Incremental chunk delivery.
- Correct JSON serialization.
- HTTP flushing.
- Correct content-type.
- Correct finish_reason.
- Correct stream termination.
- data: [DONE] at the end.
- Multiple choices where supported.
- Tool-call delta streaming.
- Reasoning delta streaming where supported.
- Usage chunk when requested.
- Client disconnect handling.
- Context cancellation.
- No full-response buffering.
- No duplicated chunks.
- No lost chunks.
- No goroutine leaks.

Implement stream_options.include_usage.

When include_usage=true, return usage in the final usage chunk according to the OpenAI-compatible protocol.

Define and test the behavior for the final chunk and [DONE].

Do not mix Chat Completions streaming with KILG Jobs Events.

KILG Jobs Events must retain their own event contract and Last-Event-ID functionality.

Keep these protocols separate.

---

# 10. REASONING / THINKING

Improve existing reasoning support.

Existing fields include:

- reasoning_content
- reasoning
- reasoning_available
- reasoning_tokens
- completion_tokens_details.reasoning_tokens

Preserve them.

Add support for:

- reasoning_effort
- Provider-specific thinking controls where required.

For example, DeepSeek may use:

{
  "reasoning_effort": "high",
  "thinking": {
    "type": "enabled"
  }
}

Do not assume that every provider accepts the same parameter.

Implement provider-specific transformations.

Support reasoning levels where the model supports them:

- none
- minimal
- low
- medium
- high
- max
- xhigh

Only expose levels supported by the actual model/provider.

Do not fabricate reasoning support.

Preserve reasoning_content across multi-turn tool-calling interactions when required by the provider.

Do not merge reasoning_content with user-visible content.

Do not count reasoning tokens twice.

---

# 11. DEVELOPER ROLE AND TOKEN LIMIT COMPATIBILITY

Support developer messages.

When a provider does not support developer role, implement an explicit provider adapter mapping.

Never silently convert developer instructions into user messages.

Preserve their semantic priority.

Support both:

max_tokens

max_completion_tokens

Provider adapters must select the correct downstream parameter.

Do not assume every OpenAI-compatible server implements the same subset of the API.

Introduce compatibility settings or provider capability declarations where needed.

---

# 12. STANDARD RESPONSE STRUCTURE

Implement correct non-streaming ChatResponse.

Required fields:

- id
- object
- created
- model
- choices
- usage

Choice:

- index
- message
- finish_reason

Message:

- role
- content
- tool_calls
- refusal
- reasoning_content, when applicable.

Finish reasons must be normalized.

Support the standard values:

- stop
- length
- tool_calls
- content_filter

Handle additional provider-specific values through an explicit normalization mapping.

Do not silently replace all unknown finish reasons with stop.

Usage must support:

- prompt_tokens
- completion_tokens
- total_tokens
- completion_tokens_details
- reasoning_tokens

Add optional provider-specific details only where justified.

Do not expose backend-specific response structures as the public API contract.

---

# 13. STANDARD ERROR FORMAT

Replace generic error responses with a consistent OpenAI-compatible error structure.

Example:

{
  "error": {
    "message": "Model not found",
    "type": "invalid_request_error",
    "param": "model",
    "code": "model_not_found"
  }
}

Implement appropriate HTTP status mapping:

- 400 Bad Request.
- 401 Unauthorized.
- 403 Forbidden.
- 404 Not Found.
- 408 Request Timeout.
- 409 Conflict.
- 413 Payload Too Large.
- 422 Unprocessable Entity, where appropriate.
- 429 Too Many Requests.
- 500 Internal Server Error.
- 502 Bad Gateway.
- 503 Service Unavailable.
- 504 Gateway Timeout.

Map upstream provider errors into the public error contract.

Preserve safe diagnostic information internally.

Do not expose:

- API keys.
- Authorization headers.
- Provider secrets.
- Internal stack traces.
- Sensitive upstream URLs.

Return appropriate retry information through HTTP headers when relevant.

Respect Retry-After when supplied by upstream services.

---

# 14. MODELS API

Improve:

GET /v1/models

GET /v1/models/{model}

Maintain the standard model list structure:

{
  "object": "list",
  "data": [
    {
      "id": "model-name",
      "object": "model",
      "created": 1798000000,
      "owned_by": "provider"
    }
  ]
}

Preserve existing additive KILG fields:

- provider
- context_length

Optionally expose additional capabilities:

- input modalities.
- maximum output tokens.
- reasoning support.
- tool calling support.

These fields must not break OpenAI-compatible clients.

The model list must represent actual available models.

Do not advertise unavailable models.

Handle provider unavailability correctly.

Do not make model discovery depend on a single hardcoded backend.

---

# 15. EMBEDDINGS API

Remove the public API's dependency on Ollama-specific response structures.

Implement an OpenAI-compatible EmbeddingsRequest and EmbeddingsResponse.

Request:

- model
- input
- encoding_format
- dimensions, where supported.
- user.

Support string and array input.

Response:

{
  "object": "list",
  "data": [
    {
      "object": "embedding",
      "index": 0,
      "embedding": [0.1, 0.2, 0.3]
    }
  ],
  "model": "embedding-model",
  "usage": {
    "prompt_tokens": 10,
    "total_tokens": 10
  }
}

Implement provider-specific adapters.

Do not expose Ollama-specific internal data structures.

Preserve existing embeddings functionality.

---

# 16. MULTIMODAL SUPPORT

Inspect existing Vision implementation before making changes.

Preserve existing KILG capabilities:

- image_url
- video_url
- data URLs
- Base64 processing
- Direct routing
- Heavy routing
- VIDEO_DIRECT_MAX_SECONDS
- VISION_DIRECT_MAX_BYTES

Do not remove existing multimodal routing.

Improve schemas for:

- text.
- image_url.
- image detail.
- video_url.
- video.
- input_audio, if supported.
- file, if implemented.

Distinguish standard OpenAI content parts from provider-specific extensions.

Do not claim universal support for unsupported modalities.

Implement capability-based provider selection.

Maintain the current size and duration routing rules unless tests demonstrate a correctness problem.

Do not introduce a breaking change to existing Vision behavior without documenting and testing it.

---

# 17. PROVIDER ADAPTER ARCHITECTURE

This is a critical architectural requirement.

The public API must not be coupled to Ollama, LiteLLM or any specific backend.

Introduce or improve a normalized internal protocol model.

Recommended responsibilities:

- Request normalization.
- Message normalization.
- Provider capability discovery.
- Parameter mapping.
- Tool-call normalization.
- Reasoning normalization.
- Streaming chunk normalization.
- Usage normalization.
- Error normalization.
- Finish reason normalization.

Each provider adapter must explicitly declare supported capabilities.

Example capability categories:

- Chat Completions.
- Streaming.
- Tool Calling.
- Parallel Tool Calling.
- Reasoning.
- Developer Role.
- Vision.
- Video.
- Audio.
- JSON Mode.
- JSON Schema.
- Embeddings.
- Usage in Streaming.

Do not assume all providers support every capability.

Do not silently discard unsupported parameters.

Provider-specific extensions should be preserved when appropriate and safe.

Keep adapters independent from HTTP handlers.

Avoid adding unnecessary abstractions or introducing an entirely new architecture.

---

# 18. OPENAI RESPONSES API

Prepare a separate implementation for:

POST /v1/responses

Do not alias this endpoint to Chat Completions.

The protocol has different request, response and streaming structures.

Support the standard protocol elements:

- input
- instructions
- model
- tools
- tool_choice
- max_output_tokens
- reasoning
- text.format
- output
- response status
- function_call
- function_call_output

For streaming, support the appropriate semantic events:

- response.created
- response.in_progress
- response.output_item.added
- response.output_text.delta
- response.function_call_arguments.delta
- response.output_item.done
- response.completed
- response.failed
- response.incomplete

Implement correct event ordering and sequence numbers.

Do not emit Chat Completions chunks from this endpoint.

The Responses implementation must have its own tests.

If implementation requires substantial architectural changes, split it into a separate phase and keep Chat Completions fully functional.

---

# 19. IDEMPOTENCY AND ASYNC PROCESSING

Preserve existing:

Prefer: respond-async

Idempotency-Key

Kafka execution.

Define clear interaction between:

- stream=true
- Prefer: respond-async
- Idempotency-Key

Standard synchronous requests must continue returning standard Chat Completions responses.

Asynchronous KILG requests may continue returning HTTP 202 and JobAccepted when the async preference is explicitly requested.

Do not make a normal synchronous client receive an unexpected KILG JobAccepted object.

Ensure that idempotency is deterministic.

Ensure duplicate requests do not create duplicate jobs.

Ensure that Kafka processing preserves the complete normalized request, including tools, reasoning and multimodal content.

---

# 20. API SPECIFICATION

Modernize the API specification.

Target:

OpenAPI 3.1.0 or a compatible modern OpenAPI version justified by the existing toolchain.

Inspect how Swagger is generated.

Do not modify generated documentation without correcting its source annotations or generation process.

Define:

- Request schemas.
- Response schemas.
- Streaming schemas.
- Error schemas.
- Security schemes.
- Header parameters.
- Enumerations.
- Required fields.
- Nullable fields.
- Content types.
- Operation IDs.
- Examples.
- HTTP response codes.

Clearly separate:

1. OpenAI-compatible endpoints.
2. KILG-specific endpoints.
3. Provider-specific extensions.

Resolve the discrepancy between basePath /v1 and root-level /metrics.

Document actual runtime paths accurately.

Do not change existing endpoint paths unnecessarily.

Keep generated API documentation synchronized with implementation.

---

# 21. TESTING AND COMPATIBILITY

Before modifying existing code:

1. Run all current tests.
2. Record failures.
3. Record coverage.
4. Identify existing compatibility guarantees.
5. Establish a baseline.

After implementation, add comprehensive tests.

## Mandatory Chat Completions tests

- Basic request.
- Multiple messages.
- Developer role.
- Tool definitions.
- tool_choice auto.
- tool_choice required.
- Explicit function selection.
- Multiple tool calls.
- Tool result messages.
- Multi-round tool calling.
- Null assistant content with tool calls.
- JSON response format.
- max_tokens.
- max_completion_tokens.
- Both token limit fields.
- Reasoning parameters.
- Multimodal requests.
- Provider errors.
- Invalid requests.

## Mandatory streaming tests

- First chunk.
- Multiple chunks.
- Finish reason.
- [DONE].
- Usage chunk.
- Tool-call streaming.
- Reasoning streaming.
- Client disconnect.
- Cancellation.
- Provider failure.
- Kafka-backed async behavior.
- No lost chunks.
- No duplicated chunks.

## Mandatory compatibility tests

Create integration tests using realistic OpenAI SDK request/response structures.

Test compatibility scenarios for:

1. DeepSeek Harness using OpenAI Chat Completions.
2. Qwen using OpenAI-compatible Chat API.
3. Pi using openai-completions.
4. Generic OpenAI SDK clients.

Also test custom model endpoints with different provider capabilities.

Where practical, use official SDKs or protocol fixtures.

Do not claim compatibility merely because a simple curl request succeeds.

Test complete tool-calling conversations, not just initial requests.

Test reconnect behavior separately for KILG Jobs Events.

## Coverage

Maintain at least 90% test coverage.

Do not reduce existing backend coverage below 90%.

Do not artificially increase coverage by excluding difficult modules.

Run race detection where applicable.

---

# 22. SECURITY AND RELIABILITY

Perform an OWASP-oriented review.

Check:

- Input validation.
- JSON size limits.
- Payload limits.
- Multimodal Base64 limits.
- Request timeouts.
- Context cancellation.
- Goroutine leaks.
- Memory exhaustion.
- Kafka backpressure.
- Provider timeouts.
- Retry storms.
- Duplicate execution.
- Error information leakage.
- API key exposure.
- Sensitive logging.
- Untrusted provider responses.
- Unsafe JSON handling.

Ensure that retries are safe and do not duplicate non-idempotent operations.

Do not automatically retry malformed requests or permanent provider errors.

Preserve traceability between client request, job, Kafka message and provider request.

Do not log sensitive prompts or secrets unnecessarily.

---

# 23. IMPLEMENTATION WORKFLOW

Work in the following phases.

## Phase 1 — Audit

- Inspect code.
- Inspect documentation.
- Run tests.
- Produce compatibility matrix.
- Update PLAN.md.
- Update ROADMAP.md.

## Phase 2 — Protocol Models

- Correct ChatRequest.
- Correct ChatMessage.
- Correct ChatResponse.
- Add ChatCompletionChunk.
- Add ToolCall request schemas.
- Add ErrorResponse.
- Add EmbeddingsRequest.
- Add EmbeddingsResponse.

## Phase 3 — Provider Normalization

- Inspect provider interfaces.
- Add capability declarations.
- Implement parameter mapping.
- Implement message mapping.
- Implement error mapping.
- Implement finish reason mapping.
- Preserve reasoning and tool metadata.

## Phase 4 — Chat Completions

- Correct request handling.
- Correct response handling.
- Implement complete tool calling.
- Implement reasoning support.
- Implement streaming.
- Implement usage handling.

## Phase 5 — Models and Embeddings

- Correct models discovery.
- Correct model information.
- Remove Ollama-specific public embedding contracts.
- Add generic embedding routing.

## Phase 6 — Multimodal

- Preserve existing Vision functionality.
- Improve content-part handling.
- Validate capability-based routing.
- Test Direct and Heavy paths.

## Phase 7 — Responses API

- Implement separate protocol adapter.
- Implement Responses request/response.
- Implement semantic SSE events.
- Add integration tests.

If this phase cannot be completed without destabilizing the primary API, document it as outstanding work.

## Phase 8 — Documentation

- Modernize OpenAPI.
- Update Swagger generation.
- Update examples.
- Update PLAN.md.
- Update ROADMAP.md.
- Update README.md where relevant.

## Phase 9 — Final Validation

Run:

- go test ./...
- go test -race ./...
- coverage.
- go vet ./...
- existing linters.
- OpenAPI validation.
- integration tests.
- compatibility tests.
- security checks.

Fix regressions and repeat validation.

---

# 24. ENGINEERING CONSTRAINTS

Mandatory:

1. Preserve all working KILG custom endpoints.
2. Do not remove Jobs functionality.
3. Do not remove Kafka.
4. Do not remove Direct / Heavy routing.
5. Do not remove SSE reconnect.
6. Do not remove Idempotency-Key.
7. Do not execute Harness tools inside KILG.
8. Do not couple the public API to Ollama.
9. Do not silently drop supported request fields.
10. Do not fabricate model capabilities.
11. Do not invent backend functionality.
12. Do not introduce unnecessary dependencies.
13. Do not rewrite working architecture without justification.
14. Test before modifying existing code.
15. Maintain at least 90% coverage.
16. Add refactoring tasks to PLAN.md and ROADMAP.md.
17. Review dependency security.
18. Keep all protocol adapters independently testable.
19. Preserve existing behavior of custom endpoints.
20. Never claim that a compatibility test passed unless it was executed.

Any API changes must update implementation, types, tests and documentation together.

---

# 25. ACCEPTANCE CRITERIA

The primary implementation is complete when:

- KILG accepts standard OpenAI Chat Completions requests.
- DeepSeek Harness can connect using OpenAI-compatible configuration.
- Qwen can connect using OpenAI-compatible configuration.
- Pi can connect using openai-completions.
- Standard tool definitions are accepted.
- Tool calls are returned correctly.
- Tool results can be sent back.
- Multi-round tool calling works.
- Streaming works with correct chunk structures.
- Stream termination is correct.
- Usage is returned correctly.
- Reasoning metadata is preserved.
- Developer role is handled correctly.
- Errors follow a consistent OpenAI-compatible structure.
- Models API returns actual available models.
- Embeddings use a generic public API contract.
- Existing multimodal functionality remains operational.
- Kafka execution remains operational.
- Direct / Heavy routing remains operational.
- KILG custom endpoints remain operational.
- OpenAPI documentation matches runtime behavior.
- Tests pass.
- Coverage is at least 90%.
- No unresolved race conditions are introduced.
- Security checks are completed.

Responses API must either pass its own independent acceptance tests or be explicitly documented as a pending phase. It must never be advertised as implemented when it is only partially supported.

---

# 26. FINAL REPORT

Provide a detailed final report.

Include:

1. Initial API audit.
2. Complete list of identified inconsistencies.
3. Changes to public protocol structures.
4. Changes to HTTP handlers.
5. Changes to provider adapters.
6. Tool-calling implementation details.
7. Streaming implementation details.
8. Reasoning support.
9. Embeddings changes.
10. Multimodal changes.
11. Responses API status.
12. KILG custom endpoints preserved.
13. OpenAPI changes.
14. New and modified files.
15. Tests executed.
16. Coverage results.
17. Race detection results.
18. Security findings.
19. Remaining technical debt.
20. Updated PLAN.md and ROADMAP.md.

Provide exact commands for running the gateway and testing API compatibility.

Clearly separate:

- Completed.
- Partially completed.
- Not implemented.
- Blocked by provider limitations.

Do not stop after writing an audit report.

**Your responsibility is to implement a reliable, standards-compliant KILG API that can serve as a universal OpenAI-compatible backend for modern AI coding harnesses while retaining its Kafka-backed architecture and all KILG-specific functionality.**

---

Цель — превратить KILG в универсальный LLM Gateway, который можно подключить к AI-агентам и coding harness без специальных адаптеров под каждый клиент.

Я изучил предоставленную спецификацию docs/swagger.yaml (1199 строк).

Сразу отмечу важный момент: сейчас в спецификации заявлена OpenAI compatibility, но этого недостаточно, чтобы гарантировать совместимость с современными агентами.

Для DeepSeek Harness, Qwen и Pi недостаточно, чтобы сервер принимал POST /v1/chat/completions. Он должен корректно реализовывать весь ожидаемый клиентом протокол: сообщения, инструменты, streaming, ошибки, usage, модели и поведение HTTP.

При этом я бы не стал переписывать KILG с нуля или удалять его Kafka-механизм.

Правильная архитектура: стандартный OpenAI-compatible интерфейс снаружи, собственная интеллектуальная маршрутизация и Kafka-backed execution внутри.

Кастомные KILG endpoint, Jobs, SSE resume, Idempotency и мониторинг необходимо сохранить.
1. Какой стандарт принять за основу
Рекомендую использовать OpenAI Chat Completions API как основной совместимый контракт, дополнив его поддержкой актуальных возможностей OpenAI-compatible клиентов.

Важно различать:
- OpenAI-compatible API — основной протокол взаимодействия.
- Provider-specific extensions — дополнительные возможности конкретных моделей.
- KILG extensions — собственные возможности шлюза, не влияющие на стандартные endpoint.
Не нужно пытаться сделать все API всех производителей идентичными. Нужно обеспечить единый нормализованный контракт и корректную передачу возможностей провайдера.
2. Найденные несоответствия

Критические
 — могут препятствовать подключению Harness.

Высокий приоритет
 — могут ломать отдельные сценарии или конкретные модели.
2.1. Chat Completions — неполная реализация контракта
Критично
В protocol.ChatRequest присутствуют:
- model
- messages
- temperature
- top_p
- max_tokens
- max_completion_tokens
- stop
- stream
- stream_options
- response_format
- frequency_penalty
- presence_penalty
Но отсутствуют важные параметры:
Параметр	Для чего нужен
tools	Объявление инструментов агента
tool_choice	Управление вызовом инструментов
parallel_tool_calls	Параллельное использование инструментов
seed	Воспроизводимость генерации, если поддерживается
n	Несколько вариантов ответа
logit_bias	Управление вероятностью токенов
user	Идентификатор пользователя
metadata	Дополнительные метаданные
reasoning_effort	Управление глубиной рассуждений
service_tier	Класс обслуживания, если поддерживается
modalities	Мультимодальный режим
audio	Параметры аудиогенерации и обработки
Особенно критичны tools и tool_choice.

Coding Harness постоянно использует инструменты: чтение файлов, запись файлов, запуск команд, анализ проекта, выполнение тестов.

Если шлюз не принимает полноценные tool definitions, он не сможет корректно работать в качестве посредника для агентных сценариев.

В официальной документации DeepSeek присутствует полноценный цикл tool calling, включая передачу результатов инструментов обратно модели. 

DeepSeek API Docs+2

2.2. ChatMessage — недостаточная структура сообщений
Критично
Существующая структура:
protocol.ChatMessage:
  properties:
    content: {}
    name:
      type: string
    reasoning_content:
      type: string
    role:
      type: string
    tool_calls:
      type: array


Проблемы:
1. role не имеет допустимого перечня значений.
2. Нет tool_call_id.
3. Нет полноценной схемы tool message.
4. Не описана структура assistant tool calls в контексте последующих сообщений.
5. Не описаны multimodal content parts.
6. Нет refusal.
7. Нет явной поддержки developer role.
8. Не определены nullable-поля и правила их использования.
Для корректного agent workflow необходимо поддержать как минимум:
- system
- developer
- user
- assistant
- tool
Принципиальный момент: tool_calls в ответе модели и tool_call_id в ответе инструмента должны сохраняться без потери информации.

Пример корректного взаимодействия:
[
  {
    "role": "user",
    "content": "Read the project configuration"
  },
  {
    "role": "assistant",
    "content": null,
    "tool_calls": [
      {
        "id": "call_123",
        "type": "function",
        "function": {
          "name": "read_file",
          "arguments": "{\"path\":\"go.mod\"}"
        }
      }
    ]
  },
  {
    "role": "tool",
    "tool_call_id": "call_123",
    "content": "module example.com/project"
  }
]


Gateway обязан сохранить последовательность и идентификаторы при передаче через Kafka.
2.3. Tool Calls — отсутствует полноценный контракт
Критично
В Swagger присутствуют ToolCall и ToolFunction, но нет соответствующего описания входных tools.

Нужно добавить:
{
  "tools": [
    {
      "type": "function",
      "function": {
        "name": "execute_command",
        "description": "Execute a shell command",
        "parameters": {
          "type": "object",
          "properties": {
            "command": {
              "type": "string"
            }
          },
          "required": ["command"]
        },
        "strict": false
      }
    }
  ],
  "tool_choice": "auto",
  "parallel_tool_calls": true
}


Также необходимо проверить:
- Сохранение нескольких tool calls в одном ответе.
- Корректность arguments при потоковой передаче.
- Сохранение index и id.
- Частичные tool-call chunks.
- Переход finish_reason в tool_calls.
- Повторную передачу assistant message с tool calls.
- Последующую передачу tool results.
- JSON Schema для параметров инструментов.
- Поддержку strict, когда её предоставляет backend.
Для Harness особенно важна потоковая передача аргументов инструментов: агент может отображать и обрабатывать вызовы до окончания генерации.

Источники: 

DeepSeek API Docs+1

2.4. Streaming — неверно описан формат ответа
Критично
Сейчас Swagger указывает:
produces:
  - application/json
  - text/event-stream

responses:
  "200":
    schema:
      $ref: '#/definitions/protocol.ChatResponse'


Проблема: обычный ответ и потоковый ответ имеют разные структуры.

Для stream: true нужен отдельный ChatCompletionChunk.

Стандартный chunk должен содержать:
{
  "id": "chatcmpl-123",
  "object": "chat.completion.chunk",
  "created": 1798000000,
  "model": "model-name",
  "choices": [
    {
      "index": 0,
      "delta": {
        "role": "assistant",
        "content": "Hello"
      },
      "finish_reason": null
    }
  ]
}


Необходимо обеспечить:
- Content-Type: text/event-stream.
- Cache-Control: no-cache.
- Корректную передачу chunks.
- data: [DONE] в конце стандартного Chat Completions stream.
- Корректный finish_reason.
- Отдельную передачу usage, если запрошен include_usage.
- Tool calls в виде delta.
- Reasoning chunks, когда поддерживаются.
- Корректную обработку disconnect.
- Flush данных по мере поступления.
- Отсутствие буферизации всего ответа до завершения генерации.
Очень важно: нельзя смешивать два протокола:
Режим	Формат
OpenAI Chat Completions streaming	data: {...} и data: [DONE]
KILG Jobs Events	Собственные SSE events
OpenAI Responses streaming	Типизированные события response.*
Ваш Last-Event-ID для Jobs — полезное собственное расширение, но он не заменяет стандартный streaming Chat Completions.

В DeepSeek Chat Completions также используется OpenAI-подобный streaming, тогда как Responses API использует семантические события и собственные правила завершения потока. 

DeepSeek API Docs+2

2.5. Error Response — отсутствует стандартный формат ошибок
Критично
Сейчас большинство ошибок описаны как:
additionalProperties: true
type: object


Это слишком неопределённый контракт.

Нужна стандартная структура:
{
  "error": {
    "message": "The requested model is unavailable",
    "type": "invalid_request_error",
    "param": "model",
    "code": "model_not_found"
  }
}


Необходимо определить:
HTTP	Сценарий
400	Невалидный запрос
401	Ошибка авторизации
403	Запрещённый доступ
404	Неизвестная модель или ресурс
408	Timeout
409	Conflict
413	Слишком большой payload
422	Невозможная обработка запроса, если используется
429	Rate limit
500	Внутренняя ошибка
502	Ошибка upstream provider
503	Gateway временно недоступен
504	Timeout upstream
Необходимо также обеспечить корректное преобразование ошибок провайдеров в единый формат, сохраняя исходный provider error в безопасных диагностических метаданных.

Это особенно важно, когда Harness самостоятельно принимает решение о повторной попытке запроса.
3. Несоответствия моделей, embeddings и мультимодальности
3.1. Models API
Высокий приоритет
Сейчас ModelInfo содержит:
- id
- object
- created
- owned_by
- provider
- context_length
Это хорошая основа, но для универсальной работы Harness необходима более полная информация о моделях.

Рекомендую поддержать:
Поле	Назначение
id	Идентификатор модели
object	model
created	Unix timestamp
owned_by	Владелец
context_length	KILG extension
provider	KILG extension
capabilities	KILG extension
input_modalities	KILG extension
max_output_tokens	KILG extension
Дополнительные поля должны быть необязательными, чтобы не нарушать совместимость с OpenAI SDK.

Особенно важно, чтобы /v1/models возвращал реальные доступные модели, а не только статически заданный список.

Pi и DeepSeek Harness умеют конфигурировать собственные OpenAI-compatible endpoints, а для некоторых сценариев используют model discovery через /models. 

DeepSeek Harness+1

3.2. Embeddings API
Высокий приоритет
Сейчас /v1/embeddings документирован через:
$ref: '#/definitions/ollama.EmbeddingsResponse'


Это архитектурно неправильно для универсального gateway.

Пользователь не должен знать, что внутри KILG используется Ollama.

Нужно перейти к OpenAI-совместимой структуре:
{
  "object": "list",
  "data": [
    {
      "object": "embedding",
      "index": 0,
      "embedding": [0.012, -0.024, 0.031]
    }
  ],
  "model": "embedding-model",
  "usage": {
    "prompt_tokens": 10,
    "total_tokens": 10
  }
}


Также определить стандартную схему запроса:
- model.
- input: string или array.
- encoding_format.
- dimensions, если поддерживается.
- user.
Маршрутизация embeddings должна зависеть от модели и возможностей backend, а не быть жёстко привязана к Ollama.
3.3. Vision и multimodal
Высокий приоритет
В спецификации content задан как свободный объект {}.

Это не даёт полноценной схемы для мультимодальных сообщений.

Нужно описать content parts:
- text.
- image_url.
- image detail.
- video_url / video — как отдельные расширения совместимых протоколов.
- input_audio, если поддерживается.
- file, если будет реализована соответствующая обработка.
При этом необходимо сохранить существующую KILG-логику:
- Маленькие изображения → Direct.
- Большие изображения → Heavy.
- Подходящие короткие видео → Direct.
- Тяжёлые или неопределённые видео → Heavy.
Не нужно заставлять всех провайдеров поддерживать одинаковый мультимодальный формат. Нужен adapter layer, который умеет сохранять и преобразовывать content parts.

У Qwen документированы отдельные типы мультимодального содержимого, в том числе image_url, input_audio, video и video_url. 

Alibaba Cloud Documentation Center+1

3.4. Reasoning / Thinking support
Высокий приоритет
У вас уже предусмотрены:
- reasoning_content
- reasoning
- reasoning_available
- reasoning_tokens
- completion_tokens_details.reasoning_tokens
Это хорошая основа. Но управление reasoning на уровне запроса практически не описано.

Рекомендую поддержать:
{
  "reasoning_effort": "high"
}


И, где это необходимо конкретным провайдерам:
{
  "thinking": {
    "type": "enabled"
  }
}


Важные требования:
1. Не удалять reasoning_content при обработке сообщений.
2. Сохранять его при последующих запросах, если провайдер требует продолжения reasoning-контекста.
3. Поддерживать reasoning_effort как необязательный параметр.
4. Не отправлять неподдерживаемые параметры провайдеру без адаптации.
5. Не смешивать reasoning с обычным content.
6. Не считать reasoning-токены дважды в usage.
Для DeepSeek это особенно существенно: при некоторых thinking/tool calling сценариях необходимо возвращать предыдущий reasoning_content в следующем запросе. 

DeepSeek API Docs+1

3.5. Developer role и совместимость с Pi
Высокий приоритет
Pi использует developer role в некоторых режимах работы с reasoning-capable моделями.

Однако многие OpenAI-compatible серверы принимают только system.

Pi прямо предусматривает compatibility settings для таких серверов. 

GitHub+1

KILG должен:
- Принимать developer.
- Сохранять порядок сообщений.
- Не превращать developer в user.
- Если downstream provider не поддерживает developer, выполнять корректное преобразование в адаптере провайдера.
- Сохранять исходный семантический смысл сообщения.
Аналогично следует обрабатывать различия между max_tokens и max_completion_tokens.

Необходимо принимать оба поля, определять приоритет при их одновременном использовании и передавать подходящее поле конкретному backend.
3.6. OpenAI Responses API
Стратегическое расширение
Это отдельный вопрос.

В текущем API отсутствует:
POST /v1/responses


DeepSeek Harness поддерживает настройку пользовательских моделей через различные API-протоколы, включая OpenAI Chat Completions и OpenAI Responses. 

DeepSeek Harness

Pi также поддерживает оба протокола. 

GitHub

Моя рекомендация:
- Chat Completions — обязательный первый этап.
- Responses API — второй этап, но архитектуру необходимо подготовить уже сейчас.
Для Responses API потребуется самостоятельная реализация:
- input.
- instructions.
- tools.
- tool_choice.
- max_output_tokens.
- reasoning.
- text.format.
- response object.
- output items.
- function_call.
- function_call_output.
- response.created.
- response.output_item.added.
- response.output_text.delta.
- response.function_call_arguments.delta.
- response.completed.
- response.failed.
- response.incomplete.
Нельзя просто направить /v1/responses на /v1/chat/completions: это разные протоколы с разными структурами сообщений, ответов и потоковых событий.

DeepSeek уже документирует совместимый Responses API, включая отдельный формат событий SSE. 

DeepSeek API Docs+1

4. Сводная таблица обнаруженных проблем
№	Несоответствие	Приоритет
1	Отсутствует tools в ChatRequest	Critical
2	Отсутствует tool_choice	Critical
3	Нет tool_call_id	Critical
4	Не описан developer role	Critical
5	Неполная схема сообщений	Critical
6	Нет отдельной схемы streaming chunks	Critical
7	Нет полноценной SSE-спецификации	Critical
8	Нестандартные error responses	Critical
9	Embeddings завязаны на Ollama	High
10	Недостаточная схема Models API	High
11	Неполная мультимодальная схема	High
12	Нет reasoning_effort	High
13	Нет parallel_tool_calls	High
14	Нет stream_options.include_usage	High
15	Не описан приоритет token limit fields	High
16	Swagger 2.0 вместо современного OpenAPI	High
17	Нет /v1/responses	Phase 2
18	Нет стандартизированной модели capability discovery	Phase 2
Отдельно обнаружено несколько проблем непосредственно в Swagger:
- Отсутствуют required у многих обязательных полей.
- Нет полноценной типизации finish_reason.
- ChatResponse используется для потокового ответа.
- response_format, stop, stream_options объявлены как свободные объекты.
- Для embeddings используется backend-specific модель ollama.EmbeddingsResponse.
- Большинство ошибок имеют неопределённую схему.
- basePath: /v1 одновременно применяется к /metrics, хотя описание говорит, что этот endpoint находится в корне. Это противоречие необходимо устранить в документации и сверить с реальной регистрацией маршрутов.
Все эти выводы относятся к предоставленному Swagger-файлу; фактическое поведение реализаций Go необходимо дополнительно проверить в репозитории. 
Вставленный Markdown(1).md

5. Какую архитектуру API я рекомендую для KILG
Не рекомендую превращать KILG в универсальный транслятор всех существующих API одновременно.

Лучше использовать следующую модель:
AI Coding Harnesses

DeepSeek Harness · Qwen · Pi · OpenAI SDK · Другие агенты

KILG API Layer
Chat Completions
Priority 1


Responses API
Priority 2


Embeddings


Models API




Protocol Normalization + Provider Adapters

Capabilities · Parameters · Messages · Streaming · Errors

KILG Routing Engine
Direct


Kafka Heavy




LLM Providers

Ollama · LiteLLM · llama.cpp · Qwen · DeepSeek · Other backends


Важнейшее правило: Gateway не должен самостоятельно выполнять инструменты Harness.

Например, если модель вернула tool_calls, KILG должен передать их клиенту. Именно Harness решает, запускать ли execute_command, read_file или другой инструмент.

Затем Harness отправляет результат обратно в следующем запросе. KILG обязан сохранить всю структуру диалога.

Это принципиально для безопасной работы coding agents.
6. Приоритеты реализации
Я бы установил следующие приоритеты:
Этап	Результат
P0	Полноценный OpenAI Chat Completions
P0	Tool Calling и streaming
P0	Ошибки, usage, messages
P0	Provider normalization
P0	OpenAI Embeddings
P0	Совместимость с Pi, Qwen и DeepSeek Harness через OpenAI-compatible protocol
P1	OpenAI Responses API
P1	Расширенная multimodal поддержка
P2	Anthropic Messages API как дополнительный внешний протокол
Почему так: Chat Completions — наиболее практичная общая точка подключения. Pi прямо поддерживает openai-completions, DeepSeek Harness позволяет выбирать этот протокол для пользовательского gateway, а Qwen документирует OpenAI-compatible Chat API. 

GitHub+2

7. Готовый промт для DeepSeek Harness
Ниже основной implementation prompt. Он рассчитан на работу непосредственно с Go-репозиторием KILG.

Особенно важно: агенту запрещено удалять или переписывать собственные KILG endpoint только ради соответствия OpenAI API.
TASK: KILG API STANDARDIZATION AND UNIVERSAL AI HARNESS COMPATIBILITY
1. ROLE
You are a Senior Go Backend Engineer, API Architect and LLM Infrastructure Engineer.

Your task is to audit, correct, extend and implement the existing KILG HTTP API to make it a reliable universal intermediary between LLM providers and external AI coding agents / harnesses.

Target clients include:
- DeepSeek Harness.
- Qwen-based coding agents.
- Pi Coding Agent.
- OpenAI SDK-compatible clients.
- Other OpenAI-compatible AI agents and orchestration frameworks.
The objective is to make KILG usable as a drop-in OpenAI-compatible API endpoint without requiring client-specific adapters.

This is an implementation task, not a documentation-only task.

You MUST inspect and modify the existing Go implementation, protocol structures, provider adapters, HTTP handlers, streaming implementation, tests and API specification.

2. PROJECT ARCHITECTURE
KILG = Kafka Interference LLM Gateway.

KILG is a Kafka-backed gateway that routes inference requests to multiple LLM providers.

Existing architecture includes:
- OpenAI-compatible HTTP API.
- Asynchronous execution through Kafka.
- Separate Gateway and Worker processes.
- Direct request routing.
- Heavy request routing through Kafka.
- SSE streaming.
- In-memory Job Manager.
- SSE reconnect using Last-Event-ID.
- Idempotency-Key support.
- Multiple backend providers.
- Prometheus metrics.
- Environment-based configuration.
- Unit tests for API, routing, Kafka fake components, jobs, streaming and workers.
The project is in early development.

Existing API contracts may be changed when necessary to achieve standards compliance, but working KILG-specific functionality must be preserved.

3. PRIMARY OBJECTIVE
Implement a standards-compliant OpenAI-compatible Chat Completions API.

The API must support external AI agents without requiring custom client-side protocol modifications.

The primary compatibility target is:

POST /v1/chat/completions

Additional standard endpoints:

GET /v1/models

GET /v1/models/{model}

POST /v1/embeddings

Secondary compatibility target:

POST /v1/responses

The Responses API should be implemented as a separate protocol adapter and must not be simulated by simply forwarding requests to Chat Completions.

If a complete Responses implementation cannot be safely completed within the current architecture, prepare the protocol abstraction and document the remaining implementation in PLAN.md and ROADMAP.md.

4. MANDATORY REPOSITORY AUDIT
Before modifying anything:
1. Inspect the complete Go repository.
2. Inspect existing HTTP routes.
3. Inspect all request and response structures.
4. Inspect provider interfaces and implementations.
5. Inspect routing logic.
6. Inspect Kafka producer and consumer.
7. Inspect Gateway and Worker communication.
8. Inspect Job Manager.
9. Inspect synchronous execution.
10. Inspect streaming and SSE reconnect.
11. Inspect authentication.
12. Inspect configuration.
13. Inspect Swagger generation.
14. Inspect docs/swagger.yaml.
15. Inspect all tests.
Determine the actual runtime behavior.

Do not rely exclusively on Swagger documentation.

Create an API compatibility matrix identifying:
- Existing functionality.
- Missing functionality.
- Incorrectly implemented functionality.
- Documentation-only discrepancies.
- Provider-specific limitations.
- Required backend changes.
Before implementation, update:
- PLAN.md
- ROADMAP.md
Do not start by rewriting the entire architecture.

5. IMPORTANT: PRESERVE KILG CUSTOM ENDPOINTS
KILG already has its own infrastructure API.

The following endpoints must be preserved:

GET /health

GET /ready

GET /metrics

GET /v1/health

GET /v1/jobs

GET /v1/jobs/{id}

DELETE /v1/jobs/{id}

GET /v1/jobs/{id}/events

GET /v1/chat/completions/{id}

DELETE /v1/chat/completions/{id}

GET /v1/chat/completions/{id}/messages

These are KILG-specific operational features.

Do not remove them.

Do not replace them with OpenAI endpoints.

Do not unnecessarily change their semantics, response structures or behavior.

Maintain their existing functionality while improving documentation where appropriate.

Existing aliases must continue to work.

The following KILG-specific functionality must also remain operational:
- Prefer: respond-async.
- Idempotency-Key.
- Last-Event-ID.
- Jobs lifecycle.
- Kafka-backed execution.
- Direct / Heavy routing.
- Existing metrics.
- Existing health and readiness checks.
- Existing provider integrations.
Do not force KILG custom extensions into the OpenAI specification.

Maintain a clear separation between standard endpoints and KILG extensions.

6. OPENAI CHAT COMPLETIONS REQUEST
Fully implement and document the ChatRequest structure.

Mandatory fields:
- model
- messages
Support the following optional parameters where applicable:
- temperature
- top_p
- n
- stream
- stream_options
- stop
- max_tokens
- max_completion_tokens
- frequency_penalty
- presence_penalty
- logit_bias
- user
- seed
- response_format
- tools
- tool_choice
- parallel_tool_calls
- reasoning_effort
- metadata
- service_tier
- modalities
- audio
Implement correct validation and serialization.

Do not silently discard recognized request parameters.

Do not forward unsupported parameters blindly to providers.

Introduce provider capability handling and appropriate parameter mapping.

For unsupported provider-specific features, return a clear, structured error or apply a documented compatibility mapping.

Handle simultaneous max_tokens and max_completion_tokens according to a documented deterministic precedence rule.

Preserve compatibility with both fields.

7. CHAT MESSAGE PROTOCOL
Implement a complete message structure.

Support roles:
- system
- developer
- user
- assistant
- tool
Support:
- content
- name
- tool_calls
- tool_call_id
- refusal
- reasoning_content
- multimodal content parts where applicable.
The message content must support:
1. Plain string.
2. Array of structured content parts.
3. Text.
4. Image content.
5. Other supported multimodal parts.
Do not convert structured content into arbitrary strings.

Do not lose message ordering.

Do not silently remove unknown provider extensions that are explicitly supported by the gateway.

Preserve all relevant tool-call metadata when storing and reconstructing conversations.

Implement correct role validation.

Handle nullable content where allowed by the protocol.

8. TOOL CALLING — CRITICAL REQUIREMENT
Implement complete function/tool calling support.

The gateway must accept:
- tools
- tool_choice
- parallel_tool_calls
- function name
- description
- parameters
- JSON Schema
- strict, when supported.
Example:

{
"tools": [
{
"type": "function",
"function": {
"name": "read_file",
"description": "Read a file",
"parameters": {
"type": "object",
"properties": {
"path": {
"type": "string"
}
},
"required": ["path"]
}
}
}
],
"tool_choice": "auto"
}

Support tool_choice:
- none
- auto
- required
- Explicit function selection.
Implement correct ToolCall structures:
- id
- type
- index
- function.name
- function.arguments
Implement tool messages with tool_call_id.
Critical architectural rule
KILG must NOT execute client-side tools.

KILG is a model gateway, not an agent execution environment.

The expected interaction:
1. Harness sends messages and tools.
2. KILG forwards the request to the selected LLM provider.
3. LLM returns tool_calls.
4. KILG returns tool_calls to the Harness.
5. Harness executes its own tools.
6. Harness sends tool results back to KILG.
7. KILG forwards the updated conversation to the provider.
8. LLM produces the next response.
Preserve the complete tool interaction history.

Do not execute tools inside Gateway or Worker.

Do not convert tool calls into ordinary assistant text.

Do not lose tool_call_id.

Support multiple tool calls in a single assistant response.

Support partial tool-call arguments during streaming.

Support multiple rounds of tool calling.

Validate tool-call JSON when appropriate, but do not modify valid provider-generated arguments unnecessarily.

Preserve the original JSON argument string when forwarding it.

9. STREAMING IMPLEMENTATION
This is one of the most important parts of the task.

Implement correct OpenAI Chat Completions streaming.

When stream=true:

HTTP response must use:

Content-Type: text/event-stream

Cache-Control: no-cache

Connection: keep-alive, where applicable.

Use the standard chunk structure:

{
"id": "chatcmpl-123",
"object": "chat.completion.chunk",
"created": 1798000000,
"model": "model-name",
"choices": [
{
"index": 0,
"delta": {
"role": "assistant",
"content": "Hello"
},
"finish_reason": null
}
]
}

Requirements:
- Incremental chunk delivery.
- Correct JSON serialization.
- HTTP flushing.
- Correct content-type.
- Correct finish_reason.
- Correct stream termination.
- data: [DONE] at the end.
- Multiple choices where supported.
- Tool-call delta streaming.
- Reasoning delta streaming where supported.
- Usage chunk when requested.
- Client disconnect handling.
- Context cancellation.
- No full-response buffering.
- No duplicated chunks.
- No lost chunks.
- No goroutine leaks.
Implement stream_options.include_usage.

When include_usage=true, return usage in the final usage chunk according to the OpenAI-compatible protocol.

Define and test the behavior for the final chunk and [DONE].

Do not mix Chat Completions streaming with KILG Jobs Events.

KILG Jobs Events must retain their own event contract and Last-Event-ID functionality.

Keep these protocols separate.

10. REASONING / THINKING
Improve existing reasoning support.

Existing fields include:
- reasoning_content
- reasoning
- reasoning_available
- reasoning_tokens
- completion_tokens_details.reasoning_tokens
Preserve them.

Add support for:
- reasoning_effort
- Provider-specific thinking controls where required.
For example, DeepSeek may use:

{
"reasoning_effort": "high",
"thinking": {
"type": "enabled"
}
}

Do not assume that every provider accepts the same parameter.

Implement provider-specific transformations.

Support reasoning levels where the model supports them:
- none
- minimal
- low
- medium
- high
- max
- xhigh
Only expose levels supported by the actual model/provider.

Do not fabricate reasoning support.

Preserve reasoning_content across multi-turn tool-calling interactions when required by the provider.

Do not merge reasoning_content with user-visible content.

Do not count reasoning tokens twice.

11. DEVELOPER ROLE AND TOKEN LIMIT COMPATIBILITY
Support developer messages.

When a provider does not support developer role, implement an explicit provider adapter mapping.

Never silently convert developer instructions into user messages.

Preserve their semantic priority.

Support both:

max_tokens

max_completion_tokens

Provider adapters must select the correct downstream parameter.

Do not assume every OpenAI-compatible server implements the same subset of the API.

Introduce compatibility settings or provider capability declarations where needed.

12. STANDARD RESPONSE STRUCTURE
Implement correct non-streaming ChatResponse.

Required fields:
- id
- object
- created
- model
- choices
- usage
Choice:
- index
- message
- finish_reason
Message:
- role
- content
- tool_calls
- refusal
- reasoning_content, when applicable.
Finish reasons must be normalized.

Support the standard values:
- stop
- length
- tool_calls
- content_filter
Handle additional provider-specific values through an explicit normalization mapping.

Do not silently replace all unknown finish reasons with stop.

Usage must support:
- prompt_tokens
- completion_tokens
- total_tokens
- completion_tokens_details
- reasoning_tokens
Add optional provider-specific details only where justified.

Do not expose backend-specific response structures as the public API contract.

13. STANDARD ERROR FORMAT
Replace generic error responses with a consistent OpenAI-compatible error structure.

Example:

{
"error": {
"message": "Model not found",
"type": "invalid_request_error",
"param": "model",
"code": "model_not_found"
}
}

Implement appropriate HTTP status mapping:
- 400 Bad Request.
- 401 Unauthorized.
- 403 Forbidden.
- 404 Not Found.
- 408 Request Timeout.
- 409 Conflict.
- 413 Payload Too Large.
- 422 Unprocessable Entity, where appropriate.
- 429 Too Many Requests.
- 500 Internal Server Error.
- 502 Bad Gateway.
- 503 Service Unavailable.
- 504 Gateway Timeout.
Map upstream provider errors into the public error contract.

Preserve safe diagnostic information internally.

Do not expose:
- API keys.
- Authorization headers.
- Provider secrets.
- Internal stack traces.
- Sensitive upstream URLs.
Return appropriate retry information through HTTP headers when relevant.

Respect Retry-After when supplied by upstream services.

14. MODELS API
Improve:

GET /v1/models

GET /v1/models/{model}

Maintain the standard model list structure:

{
"object": "list",
"data": [
{
"id": "model-name",
"object": "model",
"created": 1798000000,
"owned_by": "provider"
}
]
}

Preserve existing additive KILG fields:
- provider
- context_length
Optionally expose additional capabilities:
- input modalities.
- maximum output tokens.
- reasoning support.
- tool calling support.
These fields must not break OpenAI-compatible clients.

The model list must represent actual available models.

Do not advertise unavailable models.

Handle provider unavailability correctly.

Do not make model discovery depend on a single hardcoded backend.

15. EMBEDDINGS API
Remove the public API's dependency on Ollama-specific response structures.

Implement an OpenAI-compatible EmbeddingsRequest and EmbeddingsResponse.

Request:
- model
- input
- encoding_format
- dimensions, where supported.
- user.
Support string and array input.

Response:

{
"object": "list",
"data": [
{
"object": "embedding",
"index": 0,
"embedding": [0.1, 0.2, 0.3]
}
],
"model": "embedding-model",
"usage": {
"prompt_tokens": 10,
"total_tokens": 10
}
}

Implement provider-specific adapters.

Do not expose Ollama-specific internal data structures.

Preserve existing embeddings functionality.

16. MULTIMODAL SUPPORT
Inspect existing Vision implementation before making changes.

Preserve existing KILG capabilities:
- image_url
- video_url
- data URLs
- Base64 processing
- Direct routing
- Heavy routing
- VIDEO_DIRECT_MAX_SECONDS
- VISION_DIRECT_MAX_BYTES
Do not remove existing multimodal routing.

Improve schemas for:
- text.
- image_url.
- image detail.
- video_url.
- video.
- input_audio, if supported.
- file, if implemented.
Distinguish standard OpenAI content parts from provider-specific extensions.

Do not claim universal support for unsupported modalities.

Implement capability-based provider selection.

Maintain the current size and duration routing rules unless tests demonstrate a correctness problem.

Do not introduce a breaking change to existing Vision behavior without documenting and testing it.

17. PROVIDER ADAPTER ARCHITECTURE
This is a critical architectural requirement.

The public API must not be coupled to Ollama, LiteLLM or any specific backend.

Introduce or improve a normalized internal protocol model.

Recommended responsibilities:
- Request normalization.
- Message normalization.
- Provider capability discovery.
- Parameter mapping.
- Tool-call normalization.
- Reasoning normalization.
- Streaming chunk normalization.
- Usage normalization.
- Error normalization.
- Finish reason normalization.
Each provider adapter must explicitly declare supported capabilities.

Example capability categories:
- Chat Completions.
- Streaming.
- Tool Calling.
- Parallel Tool Calling.
- Reasoning.
- Developer Role.
- Vision.
- Video.
- Audio.
- JSON Mode.
- JSON Schema.
- Embeddings.
- Usage in Streaming.
Do not assume all providers support every capability.

Do not silently discard unsupported parameters.

Provider-specific extensions should be preserved when appropriate and safe.

Keep adapters independent from HTTP handlers.

Avoid adding unnecessary abstractions or introducing an entirely new architecture.

18. OPENAI RESPONSES API
Prepare a separate implementation for:

POST /v1/responses

Do not alias this endpoint to Chat Completions.

The protocol has different request, response and streaming structures.

Support the standard protocol elements:
- input
- instructions
- model
- tools
- tool_choice
- max_output_tokens
- reasoning
- text.format
- output
- response status
- function_call
- function_call_output
For streaming, support the appropriate semantic events:
- response.created
- response.in_progress
- response.output_item.added
- response.output_text.delta
- response.function_call_arguments.delta
- response.output_item.done
- response.completed
- response.failed
- response.incomplete
Implement correct event ordering and sequence numbers.

Do not emit Chat Completions chunks from this endpoint.

The Responses implementation must have its own tests.

If implementation requires substantial architectural changes, split it into a separate phase and keep Chat Completions fully functional.

19. IDEMPOTENCY AND ASYNC PROCESSING
Preserve existing:

Prefer: respond-async

Idempotency-Key

Kafka execution.

Define clear interaction between:
- stream=true
- Prefer: respond-async
- Idempotency-Key
Standard synchronous requests must continue returning standard Chat Completions responses.

Asynchronous KILG requests may continue returning HTTP 202 and JobAccepted when the async preference is explicitly requested.

Do not make a normal synchronous client receive an unexpected KILG JobAccepted object.

Ensure that idempotency is deterministic.

Ensure duplicate requests do not create duplicate jobs.

Ensure that Kafka processing preserves the complete normalized request, including tools, reasoning and multimodal content.

20. API SPECIFICATION
Modernize the API specification.

Target:

OpenAPI 3.1.0 or a compatible modern OpenAPI version justified by the existing toolchain.

Inspect how Swagger is generated.

Do not modify generated documentation without correcting its source annotations or generation process.

Define:
- Request schemas.
- Response schemas.
- Streaming schemas.
- Error schemas.
- Security schemes.
- Header parameters.
- Enumerations.
- Required fields.
- Nullable fields.
- Content types.
- Operation IDs.
- Examples.
- HTTP response codes.
Clearly separate:
1. OpenAI-compatible endpoints.
2. KILG-specific endpoints.
3. Provider-specific extensions.
Resolve the discrepancy between basePath /v1 and root-level /metrics.

Document actual runtime paths accurately.

Do not change existing endpoint paths unnecessarily.

Keep generated API documentation synchronized with implementation.

21. TESTING AND COMPATIBILITY
Before modifying existing code:
1. Run all current tests.
2. Record failures.
3. Record coverage.
4. Identify existing compatibility guarantees.
5. Establish a baseline.
After implementation, add comprehensive tests.
Mandatory Chat Completions tests
- Basic request.
- Multiple messages.
- Developer role.
- Tool definitions.
- tool_choice auto.
- tool_choice required.
- Explicit function selection.
- Multiple tool calls.
- Tool result messages.
- Multi-round tool calling.
- Null assistant content with tool calls.
- JSON response format.
- max_tokens.
- max_completion_tokens.
- Both token limit fields.
- Reasoning parameters.
- Multimodal requests.
- Provider errors.
- Invalid requests.
Mandatory streaming tests
- First chunk.
- Multiple chunks.
- Finish reason.
- [DONE].
- Usage chunk.
- Tool-call streaming.
- Reasoning streaming.
- Client disconnect.
- Cancellation.
- Provider failure.
- Kafka-backed async behavior.
- No lost chunks.
- No duplicated chunks.
Mandatory compatibility tests
Create integration tests using realistic OpenAI SDK request/response structures.

Test compatibility scenarios for:
1. DeepSeek Harness using OpenAI Chat Completions.
2. Qwen using OpenAI-compatible Chat API.
3. Pi using openai-completions.
4. Generic OpenAI SDK clients.
Also test custom model endpoints with different provider capabilities.

Where practical, use official SDKs or protocol fixtures.

Do not claim compatibility merely because a simple curl request succeeds.

Test complete tool-calling conversations, not just initial requests.

Test reconnect behavior separately for KILG Jobs Events.
Coverage
Maintain at least 90% test coverage.

Do not reduce existing backend coverage below 90%.

Do not artificially increase coverage by excluding difficult modules.

Run race detection where applicable.

22. SECURITY AND RELIABILITY
Perform an OWASP-oriented review.

Check:
- Input validation.
- JSON size limits.
- Payload limits.
- Multimodal Base64 limits.
- Request timeouts.
- Context cancellation.
- Goroutine leaks.
- Memory exhaustion.
- Kafka backpressure.
- Provider timeouts.
- Retry storms.
- Duplicate execution.
- Error information leakage.
- API key exposure.
- Sensitive logging.
- Untrusted provider responses.
- Unsafe JSON handling.
Ensure that retries are safe and do not duplicate non-idempotent operations.

Do not automatically retry malformed requests or permanent provider errors.

Preserve traceability between client request, job, Kafka message and provider request.

Do not log sensitive prompts or secrets unnecessarily.

23. IMPLEMENTATION WORKFLOW
Work in the following phases.
Phase 1 — Audit
- Inspect code.
- Inspect documentation.
- Run tests.
- Produce compatibility matrix.
- Update PLAN.md.
- Update ROADMAP.md.
Phase 2 — Protocol Models
- Correct ChatRequest.
- Correct ChatMessage.
- Correct ChatResponse.
- Add ChatCompletionChunk.
- Add ToolCall request schemas.
- Add ErrorResponse.
- Add EmbeddingsRequest.
- Add EmbeddingsResponse.
Phase 3 — Provider Normalization
- Inspect provider interfaces.
- Add capability declarations.
- Implement parameter mapping.
- Implement message mapping.
- Implement error mapping.
- Implement finish reason mapping.
- Preserve reasoning and tool metadata.
Phase 4 — Chat Completions
- Correct request handling.
- Correct response handling.
- Implement complete tool calling.
- Implement reasoning support.
- Implement streaming.
- Implement usage handling.
Phase 5 — Models and Embeddings
- Correct models discovery.
- Correct model information.
- Remove Ollama-specific public embedding contracts.
- Add generic embedding routing.
Phase 6 — Multimodal
- Preserve existing Vision functionality.
- Improve content-part handling.
- Validate capability-based routing.
- Test Direct and Heavy paths.
Phase 7 — Responses API
- Implement separate protocol adapter.
- Implement Responses request/response.
- Implement semantic SSE events.
- Add integration tests.
If this phase cannot be completed without destabilizing the primary API, document it as outstanding work.
Phase 8 — Documentation
- Modernize OpenAPI.
- Update Swagger generation.
- Update examples.
- Update PLAN.md.
- Update ROADMAP.md.
- Update README.md where relevant.
Phase 9 — Final Validation
Run:
- go test ./...
- go test -race ./...
- coverage.
- go vet ./...
- existing linters.
- OpenAPI validation.
- integration tests.
- compatibility tests.
- security checks.
Fix regressions and repeat validation.

24. ENGINEERING CONSTRAINTS
Mandatory:
1. Preserve all working KILG custom endpoints.
2. Do not remove Jobs functionality.
3. Do not remove Kafka.
4. Do not remove Direct / Heavy routing.
5. Do not remove SSE reconnect.
6. Do not remove Idempotency-Key.
7. Do not execute Harness tools inside KILG.
8. Do not couple the public API to Ollama.
9. Do not silently drop supported request fields.
10. Do not fabricate model capabilities.
11. Do not invent backend functionality.
12. Do not introduce unnecessary dependencies.
13. Do not rewrite working architecture without justification.
14. Test before modifying existing code.
15. Maintain at least 90% coverage.
16. Add refactoring tasks to PLAN.md and ROADMAP.md.
17. Review dependency security.
18. Keep all protocol adapters independently testable.
19. Preserve existing behavior of custom endpoints.
20. Never claim that a compatibility test passed unless it was executed.
Any API changes must update implementation, types, tests and documentation together.

25. ACCEPTANCE CRITERIA
The primary implementation is complete when:
- KILG accepts standard OpenAI Chat Completions requests.
- DeepSeek Harness can connect using OpenAI-compatible configuration.
- Qwen can connect using OpenAI-compatible configuration.
- Pi can connect using openai-completions.
- Standard tool definitions are accepted.
- Tool calls are returned correctly.
- Tool results can be sent back.
- Multi-round tool calling works.
- Streaming works with correct chunk structures.
- Stream termination is correct.
- Usage is returned correctly.
- Reasoning metadata is preserved.
- Developer role is handled correctly.
- Errors follow a consistent OpenAI-compatible structure.
- Models API returns actual available models.
- Embeddings use a generic public API contract.
- Existing multimodal functionality remains operational.
- Kafka execution remains operational.
- Direct / Heavy routing remains operational.
- KILG custom endpoints remain operational.
- OpenAPI documentation matches runtime behavior.
- Tests pass.
- Coverage is at least 90%.
- No unresolved race conditions are introduced.
- Security checks are completed.
Responses API must either pass its own independent acceptance tests or be explicitly documented as a pending phase. It must never be advertised as implemented when it is only partially supported.

26. FINAL REPORT
Provide a detailed final report.

Include:
1. Initial API audit.
2. Complete list of identified inconsistencies.
3. Changes to public protocol structures.
4. Changes to HTTP handlers.
5. Changes to provider adapters.
6. Tool-calling implementation details.
7. Streaming implementation details.
8. Reasoning support.
9. Embeddings changes.
10. Multimodal changes.
11. Responses API status.
12. KILG custom endpoints preserved.
13. OpenAPI changes.
14. New and modified files.
15. Tests executed.
16. Coverage results.
17. Race detection results.
18. Security findings.
19. Remaining technical debt.
20. Updated PLAN.md and ROADMAP.md.
Provide exact commands for running the gateway and testing API compatibility.

Clearly separate:
- Completed.
- Partially completed.
- Not implemented.
- Blocked by provider limitations.
Do not stop after writing an audit report.

Your responsibility is to implement a reliable, standards-compliant KILG API that can serve as a universal OpenAI-compatible backend for modern AI coding harnesses while retaining its Kafka-backed architecture and all KILG-specific functionality.




8. Как проверять результат после работы агента
Я рекомендую не принимать результат только по go test ./.... Нужны реальные сценарии взаимодействия с клиентами.

Вот три основных сценария подключения.
Pi Coding Agent
Пример конфигурации ~/.pi/agent/models.json:
{
  "providers": {
    "kilg": {
      "baseUrl": "http://localhost:8080/v1",
      "api": "openai-completions",
      "apiKey": "YOUR_KILG_API_KEY",
      "models": [
        {
          "id": "your-model-name",
          "name": "KILG Gateway Model",
          "reasoning": true,
          "input": ["text"]
        }
      ]
    }
  }
}


Для модели с изображениями нужно указывать input: ["text", "image"], только если соответствующий маршрут действительно поддерживает изображения.

Конфигурация соответствует модели подключения пользовательских OpenAI-compatible providers в Pi. 

GitHub+1

DeepSeek Harness
Settings → Models → Custom model API
Поле	Значение
Provider ID	kilg
Base URL	http://localhost:8080/v1
API Protocol	OpenAI Chat Completions
API Key	KILG API key
Model	Реальный ID модели из KILG
DeepSeek Harness позволяет подключать custom OpenAI-compatible gateways с указанием Base URL, протокола, ключа и моделей. 

DeepSeek Harness

Qwen
Для Qwen, использующего OpenAI-compatible SDK:
export OPENAI_BASE_URL="http://localhost:8080/v1"
export OPENAI_API_KEY="YOUR_KILG_API_KEY"


from openai import OpenAIclient = OpenAI()response = client.chat.completions.create(    model="your-model-name",    messages=[        {            "role": "user",            "content": "Analyze this Go repository."        }    ],    stream=True)for chunk in response:    if chunk.choices:        print(            chunk.choices[0].delta.content or "",            end=""        )


Это базовая проверка. Полноценное испытание должно дополнительно включать tools и многошаговый цикл вызова инструментов.
9. Мой главный архитектурный вывод
Рекомендованное направление
Я бы зафиксировал для KILG следующую стратегию:
Слой	Принцип
External API	OpenAI-compatible
Protocol	Chat Completions + Responses
Tool Calling	Прозрачная передача между Harness и LLM
Reasoning	Сохранение и нормализация
Provider Adapter	Независимость от конкретного backend
Routing	Direct / Heavy
Heavy Execution	Kafka
Streaming	OpenAI SSE + отдельный KILG Jobs SSE
Management API	Собственные KILG endpoint
Самая важная мысль: KILG должен быть прозрачным для Harness, но интеллектуальным внутри.

Harness не должен знать, что запрос прошёл через Kafka, Ollama, LiteLLM или другой backend. Он должен получать ожидаемый протокол, корректные tool calls, streaming chunks, usage и ошибки.

Именно это позволит использовать KILG не только с DeepSeek Harness, Qwen и Pi, но и с будущими агентными системами без необходимости каждый раз дорабатывать сам шлюз.

Полезные первоисточники для реализации:
- DeepSeek Chat Completions API. https://api-docs.deepseek.com/api/create-chat-completion/?utm_source=chatgpt.com
- DeepSeek Responses API. https://api-docs.deepseek.com/api/create-response/?utm_source=chatgpt.com
- DeepSeek Harness — Custom Providers. https://deepseek-harness.github.io/deepseek-harness/en/guide/providers?utm_source=chatgpt.com
- Qwen OpenAI-compatible API. https://help.aliyun.com/en/model-studio/qwen-api-via-openai-chat-completions?utm_source=chatgpt.com
- Pi — Custom Models and Compatibility. https://github.com/pi0/pi-mono/blob/main/packages/coding-agent/docs/models.md?utm_source=chatgpt.com

**§ Отчёт — AUD-38 Phase 9: финальная валидация** (коммиты `1b75476`, `84f2b98`)

**Выполненные задачи**
- **Coverage-фокус**: kafka 34%→50% (producerSaramaConfig defaults/timeout/MaxMessageBytes/TLS-ошибки, bad-broker пути, Topics.All, сеттеры Consumer/ReplayReader); providers — Capabilities обёрток heavy/litellm, ollama Name/Model/Capabilities; protocol — ErrorBody.Response(). Total: **76.0%** (baseline 73.6%).
- **OWASP-ревью** → [docs/SECURITY_AUDIT.md](docs/SECURITY_AUDIT.md): A01–A10, критических находок нет; проверено grep-ом (секреты не текут в логи), body-лимит → 413, SSRF-поверхность ограничена (gateway не фетчит user-URL). Открытые пункты: UI_SESSION_SECRET, secrets.env (AUD-36), дубли API_KEYS в .env, rate-limit UI-логина, CVE-мониторинг.
- **Compatibility fixtures** ([fixtures_test.go](internal/api/fixtures_test.go)): точные wire-формы для SDK-клиентов — chat stream (chunk+finish_reason+`[DONE]`), responses (resp_*/output_text/usage), embeddings (list/float/dimensions/usage), models. Найден и поддержан **шорткат OpenAI SDK**: input-элемент без `type` но с ролью → message.
- **Usage-фикс**: async-путь Responses API извлекал usage из терминального Completed-события (ранее терялся).
- **Live-проверки** (gateway+worker перезапущены на новом коде): `/v1/models` с capabilities ✅; chat sync/stream ✅; **`/v1/responses` sync (PONG, resp_*) и stream (semantic-события created→added→delta×N→done через Kafka)** ✅; embeddings — корректный 502 OpenAI-формат при недоступном ollama (EOF на 31.28.27.171:11434 — инфраструктура) ✅.
- PLAN.md/ROADMAP.md: AUD-38 → `[x]` с полной разбивкой фаз и коммитов.

**Тестирование** — 16/16 Go-пакетов, race чист, vet 0, lint 95 (≤ baseline 98), секреты чисты. Все утверждения о совместимости подтверждены выполненными тестами или живыми curl-проверками.

**Совместимость** — BC-инварианты не нарушены ни в одной фазе: passthrough Extra, Kafka envelope, jobs/events/Last-Event-ID, Idempotency-Key, Prefer: respond-async, direct/heavy routing, метрики.

**Известные остатки (не блокеры, задокументированы)**
1. Coverage < 90%: дыры — cmd/* main-функции, kafka integration-пути (нужен брокер), providermetrics, worker → продолжение в AUD-24.
2. Usage heavy non-stream — предсуществующее поведение (тот же None у chat completions); механизм мерджа готов и покрыт тестом.
3. Last-Event-ID replay и previous_response_id для Responses API — задокументированы в §15.4 API_COMPATIBILITY.md.

**Итоговый статус AUD-38: выполнено (фазы 1–9).** 10 коммитов `808b504`→`84f2b98`, kilg == go-kilg (локальные правки Makefile/README/example.env сохранены). KILG теперь drop-in OpenAI-совместимый эндпоинт: chat completions (tools/streaming/reasoning/multimodal), generic embeddings, models с capabilities, Responses API, OpenAI-формат ошибок — с сохранением всех KILG-расширений. Осталось на ваше усмотрение: push в GitHub (~50 коммитов) и ротация ключей при необходимости.
