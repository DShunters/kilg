# KILG API Compatibility Matrix (AUD-38, Phase 1 audit)

Дата аудита: 2026-12-23. Базовый прогон: 16/16 пакетов зелёные,
coverage total **73.6%** (цель AUD-38 — ≥90%).

Документ фиксирует фактическое runtime-поведение (не swagger),
матрицу совместимости с OpenAI Chat Completions и план работ.
Статусы: ✅ есть и корректно · ⚠️ частично / требует доработки ·
❌ отсутствует · 🔒 KILG-расширение (сохранить как есть).

## 1. Инвентарь эндпоинтов (runtime, internal/api/server.go Handler())

| Маршрут | Метод | Статус | Назначение |
|---|---|---|---|
| /v1/chat/completions | POST | ⚠️ | chat completions (sync/stream/async) |
| /v1/chat/completions/{id} | GET | 🔒 | KILG: получить completion по id |
| /v1/chat/completions/{id} | DELETE | 🔒 | KILG: отменить completion |
| /v1/chat/completions/{id}/messages | GET | 🔒 | KILG: сообщения job'а |
| /v1/models | GET | ⚠️ | список моделей (структура стандартная) |
| /v1/models/{id} | GET | ✅ | модель по id |
| /v1/embeddings | POST | ❌ | жёсткая связка с Ollama (см. §10) |
| /v1/responses | POST | ❌ | Responses API отсутствует |
| /v1/jobs (+/{id}, /{id}/events) | GET | 🔒 | jobs lifecycle, SSE + Last-Event-ID |
| /v1/jobs/{id} | DELETE | 🔒 | отмена job'а |
| /v1/health, /health | GET | 🔒 | health |
| /ready | GET | 🔒 | readiness |
| /metrics | GET | 🔒 | Prometheus (root-level, вне /v1) |
| /ui/* | GET/POST | 🔒 | админ-UI + settings (AUD-37) |

Все KILG-эндпоинты §5 TASK сохранены в runtime ✅.

## 2. ChatRequest (internal/protocol/openai.go)

Есть типизированно: model, messages, stream, temperature, top_p,
max_tokens, max_completion_tokens, stop, presence_penalty,
frequency_penalty, response_format, stream_options.

Отсутствует типизированно (попадает только в Extra-catch-all и
passthrough-ом): **n, logit_bias, user, seed, tools, tool_choice,
parallel_tool_calls, reasoning_effort, metadata, service_tier,
modalities, audio**.

Фактический passthrough: `ChatRequest.Extra map[string]json.RawMessage`
(UnmarshalJSON сохраняет неизвестные поля) + провайдеру уходит
**исходный JSON целиком** (`providers.ChatRequest.Extra []byte`),
в Kafka — `Payload: rawBody` (protocol.Request). Т.е. tools и
reasoning_effort до провайдера доходят, но:

* ❌ нет валидации (tools[].type == "function", tool_choice enum,
  n ≥ 1 и т.п.);
* ❌ нет precedence-правила max_tokens vs max_completion_tokens
  (OpenAI: max_completion_tokens приоритетнее);
* ❌ нет capability-маппинга (параметр уходит всем подряд);
* ❌ нет документированного списка поддерживаемых полей.

## 3. ChatMessage

Есть: role (string), content (json.RawMessage — строка ИЛИ массив
частей ✅), name, reasoning_content, tool_calls, Extra (unknown
поля сохраняются ✅).

Отсутствует: **tool_call_id** (tool-сообщения!), **refusal**.
developer-role: проходит как есть (passthrough), явного
провайдерного маппинга нет (ollama native — под вопросом).
Null-content: RawMessage допускает null ✅.

## 4. Tool calling

* ToolCall: index/id/type/function{name, arguments string} ✅;
  arguments — raw JSON string ✅ (passthrough без переписывания).
* MergeToolCallDeltas — склейка streaming-дельт по index ✅.
* ❌ request-сторона: tools/tool_choice/parallel_tool_calls не
  типизированы, не валидируются; tool_choice: none/auto/required/
  explicit function — не проверяется.
* ✅ KILG не исполняет тулзы (шлюз, не агент) — архитектура
  соответствует требованию §8 TASK.
* ⚠️ tool-сообщения с tool_call_id неreprезентуемы в ChatMessage
  (см. §3) — multi-round tool calling формально ломается на
  хранении/реконструкции сообщений (GET /{id}/messages, Kafka
  payload — rawBody цел, но типизированный слой теряет поле).

## 5. Streaming

* ChatChunk: id/object="chat.completion.chunk"/created/model/
  choices[index,delta,finish_reason]/usage ✅ структура корректна.
* SSE: `data: <json>` + `data: [DONE]`, flushing ✅
  (internal/streaming/sse.go).
* Пути: streamDirect (raw passthrough провайдера), streamJob
  (Kafka-события → SSE), dispatcher (буфер + Last-Event-ID).
* ⚠️ finish_reason: passthrough, нет нормализации/маппинга
  провайдерных значений (content_filter и пр.).
* ⚠️ stream_options.include_usage: worker учитывает (worker.go:513),
  но нет явного тест-покрытия финального usage-чанка + [DONE]
  порядка; поведение не задокументировано.
* ⚠️ client disconnect / cancellation: требует явных тестов.
* 🔒 Контракт jobs-events (Last-Event-ID) отделён от chat SSE ✅.

## 6. Reasoning

Есть: reasoning_content (сообщение + дельта), reasoning_tokens,
completion_tokens_details.reasoning_tokens ✅ (AUD-34).
Отсутствует: reasoning_effort (типизированно), provider-specific
thinking controls (deepseek thinking:{type:enabled}), уровни
effort, capability-объявление «поддерживает reasoning».

## 7. Ответы (non-streaming)

ChatResponse/Choice/Usage ✅ стандартная структура; Usage
поддерживает prompt/completion/total + reasoning_tokens +
completion_tokens_details ✅. ⚠️ finish_reason не нормализуется;
⚠️ refusal отсутствует.

## 8. Ошибки

writeJSONError: `{error:{message, type:"invalid_request_error"
(хардкод!), code:<числовой HTTP>}}`.

❌ Нет: param-поля; строковых кодов (model_not_found,
context_length_exceeded…); правильных type для 5xx (server_error);
маппинга upstream-ошибок; Retry-After из upstream; разделения
клиентские/серверные ошибки. Частично совместимо (message ✅).

## 9. Models API

ModelsList{object:"list"} + ModelInfo{id,object,created,owned_by}
✅ + аддитивные provider/context_length (AUD-37) ✅.
⚠️ created/owned_by заполнение требует проверки; capabilities
(input_modalities, max_output_tokens, tool_calling, reasoning) —
отсутствуют (опционально по TASK §14).

## 10. Embeddings

❌ Публичный контракт — ollama-специфичный: handleEmbeddings
кастит `*ollama.Client`, требует provider "ollama", отдаёт
`ollama.EmbeddingsResponse` (виден в swagger как ollama.*).
Поля request: только model+input; ❌ encoding_format, dimensions,
user. Строка ИЛИ массив input — поддерживаются ✅.

## 11. Провайдер-адаптеры

* Provider.Complete(ctx, req, events chan<- ProviderEvent) —
  сырые SSE-события; heavy/litellm — OpenAI-совместимый
  passthrough; ollama — native NDJSON → OpenAI-чанки.
* ❌ Capability-модель отсутствует: нигде не объявлено, кто
  поддерживает tools/reasoning/developer/vision/embeddings/
  streaming-usage. Маршрутизация — только по алиасам модели
  (router.Route: heavy→Kafka, litellm/ollama→direct, unknown→heavy).
* ✅ Kafka envelope сохраняет rawBody целиком (tools/reasoning/
  multimodal выживают round-trip) — требование §19 TASK выполнено
  архитектурно.

## 12. Swagger / OpenAPI

* Генерация: swag (`make docs`, -g main.go, parseDepth 3).
* basePath: /v1; /metrics добавлен в AUD-34; root-level /health,
  /ready — проверить аннотации (расхождение basePath/paths — TASK §20).
* ❌ Публичные ollama.* definitions (EmbeddingsResponse и др.).
* Версия OpenAPI — проверить (цель 3.1.0).
* Операции не разделены на «стандартные» и «KILG-расширения».

## 13. Coverage baseline (цель ≥90%)

| Пакет | Coverage | Пакет | Coverage |
|---|---|---|---|
| kafka | 32.8% ❌ | providers | 75.3% ❌ |
| protocol | 79.6% ⚠️ | ollama | 76.7% ⚠️ |
| api | 80.7% ⚠️ | worker | 81.7% ⚠️ |
| ui | 84.5% ⚠️ | videoask | 84.5% ⚠️ |
| router | 89.2% ⚠️ | streaming | 91.9% ✅ |
| jobs | 95.2% ✅ | config | 92.9% ✅ |
| observability | 100% ✅ | heavy/litellm | 100% ✅ |

## 14. План работ AUD-38 (фазы → TASK §23)

* **Phase 2 — Protocol models**: ChatRequest (12 полей),
  ChatMessage.tool_call_id/refusal, tools/tool_choice schemas,
  ErrorResponse (type/param/code), EmbeddingsRequest/Response.
* **Phase 3 — Provider normalization**: capability-структура
  (providers.Capabilities), параметр-маппинг (max_tokens→
  max_completion_tokens per provider), developer-role mapping,
  finish_reason normalization, error normalization.
* **Phase 4 — Chat completions**: validation, precedence,
  tool calling end-to-end (multi-round тесты), streaming тесты
  (include_usage, disconnect, tool deltas, reasoning deltas).
* **Phase 5 — Models/Embeddings**: generic embeddings contract
  (убрать ollama.* из публичного API), model capabilities.
* **Phase 6 — Multimodal**: сохранить Vision/Video маршрутизацию
  (AUD-29/30/31), capability-based routing тесты.
* **Phase 7 — Responses API**: отдельный адаптер + semantic SSE
  events (response.created/delta/completed/…), свои тесты.
* **Phase 8 — Docs**: OpenAPI 3.1, теги standard/killg, basePath
  фикс, примеры.
* **Phase 9 — Validation**: test+race+coverage ≥90% (фокус: kafka,
  providers, protocol, api), OWASP-ревью, compatibility-тесты
  (DeepSeek Harness / Qwen / Pi / generic SDK fixtures).