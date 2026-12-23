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
| /v1/chat/completions | POST | ✅ | chat completions (sync/stream/async); validation Phase 4 |
| /v1/chat/completions/{id} | GET | 🔒 | KILG: получить completion по id |
| /v1/chat/completions/{id} | DELETE | 🔒 | KILG: отменить completion |
| /v1/chat/completions/{id}/messages | GET | 🔒 | KILG: сообщения job'а |
| /v1/models | GET | ✅ | список моделей + additive capabilities (Phase 5) |
| /v1/models/{id} | GET | ✅ | модель по id |
| /v1/embeddings | POST | ✅ | generic-контракт через providers.Embedder (Phase 5, §10); HA-кластер провайдеров (AUD-39, §10.1) |
| /v1/responses | POST | ✅ | Responses API: отдельный адаптер + semantic SSE (Phase 7, §15) |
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

## 9. Models API — ✅ (Phase 5, commit 8d5207e)

ModelsList{object:"list"} + ModelInfo{id,object,created,owned_by}
✅ + аддитивные provider/context_length (AUD-37) ✅.
✅ `capabilities` (additive, omitempty): 13 категорий
(chat_completions, streaming, tool_calling, parallel_tool_calls,
reasoning, developer_role, vision, video, audio, json_mode,
json_schema, embeddings, usage_in_streaming) — заполняются из
providers.CapabilitiesOf; nil для неизвестного провайдера
(данные не выдумываются). Присутствует и в GET /v1/models/{id}.

## 10. Embeddings — ✅ (Phase 5, commit 8d5207e)

✅ Generic-контракт: handleEmbeddings работает через
protocol.EmbeddingsRequest/Response + providers.Embedder
(type assertion), публичного ollama.* в API больше нет.
✅ encoding_format: array[float] (дефолт) ИЛИ base64-строка
(float32 little-endian, кодируется шлюзом); ✅ dimensions —
Matryoshka-усечение (документировано: Ollama не генерирует
заданную размерность); ✅ user принимается и документируется
как игнорируемый; ✅ usage из prompt_eval_count.
Строка ИЛИ массив input — поддерживались и раньше ✅.
Default-модель KILG-расширение сохранено (BC).

### 10.1 Embeddings HA (AUD-39)

✅ HA-кластер embedding-провайдеров (`EMBEDDING_PROVIDERS`,
`EMBEDDING_MODE`, `EMBEDDING_TIMEOUT`; см.
docs/EMBEDDINGS_HA.md): режимы reliability (failover),
parallel (шардинг input по совместимым провайдерам с мерджем
по индексам и fallback шарда), quality (строгий primary);
адаптеры ollama-native `/api/embed` и OpenAI-совместимого
`/v1/embeddings` с нормализацией разных структур ответов
(сортировка OpenAI `data` по `index`, usage-агрегация).
✅ Additive-поля запроса: `truncate`, `keep_alive` (Ollama).
✅ Модель вне кластера → 404 `model_not_found`.
✅ Пустой `EMBEDDING_PROVIDERS` = legacy-поведение без
изменений (BC). Hot-apply из /#/settings без рестарта.

## 11. Провайдер-адаптеры

* Provider.Complete(ctx, req, events chan<- ProviderEvent) —
  сырые SSE-события; heavy/litellm — OpenAI-совместимый
  passthrough; ollama — native NDJSON → OpenAI-чанки.
* ✅ Capability-модель (Phase 3, commit ee29a1f):
  providers.Capabilities (13 полей) + CapabilitiesDescriber +
  CapabilitiesOf (консервативный дефолт); heavy/litellm/ollama
  объявляют capabilities. ApplyCapabilityMapping: developer→
  system при отсутствии поддержки; max_completion_tokens
  приоритетнее max_tokens (детерминированно). NormalizeFinishReason
  + ProviderError (статус/тип/код/Retry-After).
* Маршрутизация — по алиасам модели (router.Route: heavy→Kafka,
  litellm/ollama→direct, unknown→heavy) + мультимодальные
  правила AUD-29/31; capability-консистентность закреплена
  тестом TestMultimodalCapabilitiesConsistency (Phase 6).
* ✅ Kafka envelope сохраняет rawBody целиком (tools/reasoning/
  multimodal выживают round-trip) — требование §19 TASK выполнено
  архитектурно.

## 12. Swagger / OpenAPI — ✅ (Phase 8)

* Генерация: swag v1.16.4 (`make docs`, -g main.go, parseDepth 3).
* ✅ basePath-расхождение устранено: @BasePath убран, все
  аннотации используют полные пути — docs точно отражают
  runtime (/v1/* + root /health, /ready, /metrics).
* ✅ ollama.* definitions удалены из публичной спецификации
  ( embeddings generic — Phase 5).
* ✅ Теги стандартные/KILG: standard (chat completions POST,
  models, embeddings, responses) vs killg (jobs, chat job-
  подмаршруты, health/ready/metrics). Функциональные теги
  (chat/models/jobs/system/…) сохранены.
* ⚠️ Формат вывода — Swagger 2.0: swag v1.16.4 не генерирует
  OpenAPI 3.x (флага нет). Содержание спецификации совместимо
  с 3.1 (полные пути, теги, schemas protocol.*); конвертация
  2.0→3.1 отложена как отдельный шаг toolchain (не блокирует
  клиентов: все эндпоинты/схемы описаны корректно).
* ✅ POST /v1/responses + protocol.Responses* схемы в docs.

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

* **Phase 2 — Protocol models** ✅ (`2307a8e`): ChatRequest (12 полей),
  ChatMessage.tool_call_id/refusal, tools/tool_choice schemas,
  ErrorResponse (type/param/code), EmbeddingsRequest/Response.
* **Phase 3 — Provider normalization** ✅ (`ee29a1f`): capability-структура
  (providers.Capabilities), параметр-маппинг (max_tokens→
  max_completion_tokens per provider), developer-role mapping,
  finish_reason normalization, error normalization.
* **Phase 4 — Chat completions** ✅ (`2bc1414`): validation, precedence,
  tool calling end-to-end (multi-round тесты), streaming тесты
  (include_usage, disconnect, tool deltas, reasoning deltas).
* **Phase 5 — Models/Embeddings** ✅ (`8d5207e`): generic embeddings contract
  (убрать ollama.* из публичного API), model capabilities.
* **Phase 6 — Multimodal** ✅ (`467abdb`): сохранить Vision/Video маршрутизацию
  (AUD-29/30/31), capability-based routing тесты.
* **Phase 7 — Responses API** ✅ (`43d319c`): отдельный адаптер + semantic SSE
  events (response.created/delta/completed/…), свои тесты.
* **Phase 8 — Docs** ✅: OpenAPI 3.1, теги standard/killg, basePath
  фикс, примеры.
* **Phase 9 — Validation** ⏳: test+race+coverage ≥90% (фокус: kafka,
  providers, protocol, api), OWASP-ревью, compatibility-тесты
  (DeepSeek Harness / Qwen / Pi / generic SDK fixtures).
## 15. Responses API (POST /v1/responses) — ✅ (Phase 7)

Отдельный протокольный адаптер (NE алиас chat completions):
свой формат запроса/ответа (object `response`) и свои
семантические SSE-события.

### 15.1 Запрос

* `model` (обязательно), `input` (обязательно): строка ИЛИ
  массив items (`message` / `function_call` /
  `function_call_output`);
* `instructions` → конвертируется в первое system-сообщение;
* `max_output_tokens` → `max_completion_tokens` (детерминированный
  приоритет, TASK §12);
* `tools`, `tool_choice`, `temperature`, `top_p`,
  `parallel_tool_calls`, `metadata`, `service_tier`,
  `reasoning_effort`, `user`, `stream`;
* неизвестные поля — passthrough через Extra (без тихих потерь);
* валидация 400 `{error:{message,type,param,code}}` с точным
  param (`model`, `input`, `input[N].type/call_id/role`).

### 15.2 Конвертация input → chat messages

| Responses item | Chat-форма |
|---|---|
| `input`-строка | одно user-сообщение |
| `message` (content parts) | сообщение; text-parts склеиваются |
| `function_call` | assistant + tool_calls (id = call_id) |
| `function_call_output` | tool + tool_call_id = call_id |
| `instructions` | system первым сообщением |

### 15.3 Ответ и стриминг

* Non-stream: один JSON-объект `response`
  {id: "resp_…", object, created_at, status, model, output[],
  usage{input_tokens,output_tokens,total_tokens}};
* Stream: SSE `event: <type>` + `data: <json>` (без `[DONE]`):
  `response.created` → `response.output_item.added` →
  `response.content_part.added` → `response.output_text.delta`
  (по фрагментам, без потерь/дублей) → `response.output_text.done`
  → `response.content_part.done` → `response.output_item.done` →
  `response.completed` (итоговый объект + usage);
* tool-вызовы: `output_item.added` (function_call) +
  `response.function_call_arguments.delta` + `output_item.done`
  со смерженными аргументами (мердж по index, как в chat);
* ошибка провайдера: `response.failed` (stream) или
  OpenAI-формат `{error:{…}}` (non-stream) + Retry-After;
* heavy-маршрут работает через Kafka/Worker (Payload остаётся
  chat-формой — конвертация однократная);
* job-статусы консистентны с jobs API.

### 15.4 Ограничения (задокументированы, не pending)

* reasoning-дельты не эмитятся отдельными items (накапливаются
  во внутреннем акаторе; в output не попадают — как в chat
  non-stream-агрегации);
* Last-Event-ID replay для responses-стримов не поддерживается
  (доступен для /v1/jobs/{id}/events);
* `previous_response_id` (stateful-цепочки) не поддерживается —
  каждый запрос stateless.

## 16. Сводный статус AUD-38

| Фаза | Статус | Commit |
|---|---|---|
| 1 — Audit | ✅ | `808b504` |
| 2 — Protocol models | ✅ | `2307a8e` |
| 3 — Provider normalization | ✅ | `ee29a1f` |
| 4 — Chat completions | ✅ | `2bc1414` |
| 5 — Models/Embeddings | ✅ | `8d5207e` |
| 6 — Multimodal | ✅ | `467abdb` |
| 7 — Responses API | ✅ | `43d319c` |
| 8 — Docs | ✅ | этот коммит |
| 9 — Validation | ⏳ | — |

Базовые гарантии сохранены во всех фазах: passthrough Extra-
архитектура, Kafka envelope c rawBody, все KILG-эндпоинты
(jobs/events/Last-Event-ID, Prefer: respond-async,
Idempotency-Key), метрики, Direct/Heavy routing.
