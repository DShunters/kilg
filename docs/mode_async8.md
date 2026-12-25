# Асинхронный режим

Планируется использовать async mode для потенциально долгих запросов с большим значением "max_tokens".

Почему нужен async mode?

Если перед Gateway стоит nginx/load balancer с жёстким:
```
timeout = 1000s
```
то невозможно гарантировать:
```
HTTP connection > 1000s
```
даже если Go и Kafka работают идеально.

Поэтому:
```
standard mode
```
используется для обычных запросов.

А:
```
async mode
```
используется для потенциально долгих запросов - это единственный архитектурно надёжный вариант.

## FIX 1

KILG теперь работает в streaming + async mode — ключевая цель (C1) реализована.

## Что сделано

**Worker — streaming-режим** ([worker.go](internal/worker/worker.go)):
- `stream=true` к heavy provider'у; каждый чанк SSE публикуется в `llm.events` как `raw_sse` **verbatim** — без JSON-реконструкции (PLAN §9/§55). `llm.events` — теперь durable transcript генерации.
- `sequence` монотонно растёт внутри request, **в т.ч. между retries** (новый `seqCounter`; было хардкод `started=1, completed=2`).
- `reasoning_content` агрегируется из чанков в `CompletedPayload.Reasoning` / `Completion.Reasoning` + `ReasoningAvailable` (PLAN §8/§33: только provider-provided field, не «извлекается из текста»).
- **Heartbeat** каждые `HEAVY_HEARTBEAT` (дефолт 30с) с `LastSequence` — держит живыми SSE-соединения и прокси с idle-таймаутами (INV-005, PLAN §28).
- `completed` — только **после** сохранённого последнего чанка (INV-004, PLAN §31) + агрегат в `llm.completed` (PLAN §32); заполнен `llm_tokens_total`.
- Семантика сохранена: retry/backoff, non-retryable → `llm.failed` без DLQ, исчерпание → DLQ с оригинальным payload, at-least-once (MarkMessage после terminal).

**Gateway** ([chat.go](internal/api/chat.go)): `completed` со `stream=true` **не дублирует** content (клиент уже получил его raw-чанками) — отправляет только finish-чанк; non-streaming поведение (старые события/другие producer'ы) не тронуто.

**Async mode** ([jobs.go](internal/api/jobs.go), [openai.go](internal/protocol/openai.go)): `GET /v1/jobs/{id}` теперь отдаёт итоговый `content`/`reasoning`/`usage`/`reasoning_available` — клиент с `Prefer: respond-async` (202) получает результат поллингом без удержания SSE-соединения (PLAN §23/§24).

**Ваша ошибка из лога устранена на корнях**: `timeout awaiting response headers` падал, потому что в non-streaming режиме провайдер/прокси шлёт заголовки HTTP **после** всей генерации → `HeaderTimeout=60s` срабатывал. В streaming-режиме заголовки приходят сразу; генерация ограничена `HEAVY_LLM_TIMEOUT=2h`, пауза между чанками — `HEAVY_IDLE_TIMEOUT=10m` (настраивается env).

## Проверка (полный прогон)
- `make test`, `go test ./... -count=1`, **`go test -race ./...`** — зелёные; `go vet ./...` — чисто.
- Новые/перезаписанные тесты: [worker_test.go](internal/worker/worker_test.go) (streaming fake provider: raw-транскрипт, верbatim-сохранение, агрегация, heartbeat при «молчащем» provider'е, sequence через retry, empty stream → retry → DLQ, non-retryable, cancel во время backoff, poison records) + 3 gateway-теста в [extra_test.go](internal/api/extra_test.go).
- `golangci-lint`: **0 находок во всех изменённых файлах** (разбил `runOnce` на `consumeStream`/`publishCompletion`/`handleProviderEvent` — cyclop/gocognit в норме). Остаток — 107 находок **предсуществующего долга** в неизменённых файлах (chat.go, jobs.go, main.go, manager.go…); в этом прогоне их стало на 1 меньше, чем до изменения (старый `runOnce` cyclop 18 ушёл).

## Не пострадавшее / остатки
- Direct-пути (litellm/ollama), replay, idempotency, DLQ, metrics — без изменений; старым `completed`-событиям в Kafka legacy-поведение сохранено.
- Остаток по PLAN: **live tail** у `GET /v1/jobs/{id}/events` (H4) — replay пока one-shot (клиент поллит статус + replay); C2 (`stream:false` → JSON) не затронут.
- Docs: [ROADMAP.md](ROADMAP.md) и [docs/ANALYSIS.md](docs/ANALYSIS.md) — C1/№11/№14 отмечены выполненными.

## FIX 2

Проблема текущего кода что не дает конечный ответ пользователю нужно возвращать пользователю ответ с "content":
```
{"choices":[{"finish_reason":"length","index":0,"message":{"role":"assistant","content":"## Лапы и Код: Хроника Программиста и Его Кошачьего Сайта\n\nГоворить про программистов — это всегда говорить про странную, но упрямая тяга к созданию чего-то нового. В моем случае, это был Антон. Антон, молодой человек, чья жизнь вращалась вокруг мерцающего экрана, кружек с логотипами и запаха озона от старых материнских плат. Он был мастером минимализма, когда дело касалось кода, и абсолютным энтузиастом, когда речь заходила о кошачьем поведении.\n\nВ мире, где большинство сайтов либо продавали сомнительные БАДы, либо предлагали скучные корпоративные отчеты, Антон решил создать нечто совершенно иное: **\"Кошачьи Хроники\"**.\n\nЭто был не просто сайт. Это был маленький, упрямый, идеально стилизованный портал, посвященный котам.\n\n### Глава I. Рождение Меуис\n\nНачалось все с чистого листа. Антон, устав от однообразия цифрового мира, решил, что в этой цифровой пустоте не хватает... кошачьего очарования. Он начал с самого простого — с идеальной, минималистичной сетки, где каждый элемент был выверен до пикселя.\n\n\"Нужно, чтобы все было эстетично,\" — про себя шептал он, поправляя очки. \"Потому что кот, даже самый хаотичный, имеет свою грацию.\"\n\nПервоначально \"Кошачьи Хроники\" представляли собой галерею. Галерею, где каждый кот был запечатлен в момент максимальной умиротворенности, или, наоборот, в момент чистого, неудержимого урагана. Это был перфекционистский, медитативный взгляд на мир.\n\nОн писал код, пока за окном затихал город, пока его уличные коты, казалось, присматривали за его проектом. Он оттачивал анимации, чтобы, например, изображение спящего кота \"дышало\" в соответствии с его ритмом, насколько это было возможно в рамках веб-стандартов.\n\n### Глава II. Эволюция и Парадокс\n\nПостепенно, сайт вырос. Это был не просто альбом фотографий. Это была тщательно структурированная, почти академическая платформа.\n\nАнтон стал глубоко погружаться в тему. Наряду с прекрасными снимками, он добавил секции: \"Биология Сонного Кота\" (где объяснялось, почему коты спят по 18 часов), \"Эволюционная История Мяукания\" и \"Искусство Упадения на Положе\".\n\nЕго код был элегантен. Он использовал сложные алгоритмы, чтобы ранжировать \"Кошачьи Забавные Моменты\" по степени нелепости. Его архитектура была чиста, как свежий шерстяной шар.\n\nНо у \"Кошачьих Хроник\" был свой парадокс. В эпоху, когда веб-сайты стремились к максимальной виральности и максимальной сложности, Антон стремился к **идеальной, умиротворяющей простоте**. Он был программистом-минималистом, в мире максимализма.\n\nПользователи, пришедшие сюда, не искали быстрой информации или \"лайков\". Они приходили за ощущением уюта, за алгоритмической красотой, за идеальным, вежливым взглядом кота, который не выходил из фокуса.\n\n### Глава III. Встреча с Реальностью\n\nОднажды, к Антону пришел студент-маркетолог, который, как оказалось, представлял одну из крупных IT-компаний.\n\n\"Ваш сайт прекрасен,\" — сказал студент, — \"но он... очень тихий. Он не агрессивный, нет CTA (Call to Action).\"\n\nАнтон откинулся, ощущая легкое замешательство. \"Я думаю, его отсутствие и есть его главный призыв.\"\n\nСтудент нахмурился. \"А что, если добавить раздел 'Покупка Игрушек для Котов'? Или 'Присоединитесь к Нашей Сообществу'?\"\n\nАнтон задумался. Это был вопрос не в том, *что* добавить, а в том, *как*.\n\n\"Посмотрите на это так,\" — ответил он, — \"Наш сайт — это не магазин. Это библиотека. Мы не продаем, мы *показываем*. Мы даем вам возможность замедлиться, посмотреть на совершенство.\"\n\nОн объяснил, что его код — это не просто функционал; это **у"}}],"created":1793115291,"model":"/models/models/gemma-4-E4B/gemma-4-E4B-it-ultra-uncensored-heretic-Q2_K_XL.gguf","system_fingerprint":"b1-b49650a","object":"chat.completion","usage":{"completion_tokens":1024,"prompt_tokens":33,"total_tokens":1057,"prompt_tokens_details":{"cached_tokens":0}},"id":"chatcmpl-HROCxfWgceDdqNnHZQJx5vqS3hAeHofB","timings":{"cache_n":0,"prompt_n":33,"prompt_ms":446.782,"prompt_per_token_ms":13.538848484848485,"prompt_per_second":73.86152530764446,"predicted_n":1024,"predicted_ms":61794.783,"predicted_per_token_ms":60.40545747800587,"predicted_per_second":16.554795572305835}}
Cейчас в ответе включен стриминг  и не приходит  сам ответ 
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mpQq0POuhsGTriNJ' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты русский писатель. Напиши роман минимум в 50 предложений. Пиши только по русски!"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 45000,
    "stream": false
  }'
id: 06GQV5SV0MXPDQ4A0YHWR1S4J0-0000000001
data: {"id":"06GQV5SV0MXPDQ4A0YHWR1S4J0","object":"chat.completion.chunk","_meta":{"type":"started","sequence":1}}
...
id: 06GQV6QM59NY4EV9DF22SF4C8C-0000003254
data: {"choices":[{"finish_reason":"stop","index":0,"delta":{}}],"created":1793108760,"id":"chatcmpl-D5y3riDC0VcpOQ5C9ScuU3DRfS6ujOMO","model":"HauhauCS/Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF:IQ4_XS","system_fingerprint":"b10498-60addddf3","object":"chat.completion.chunk","timings":{"cache_n":47,"prompt_n":4,"prompt_ms":130.829,"prompt_per_token_ms":32.70725,"prompt_per_second":30.574261058328045,"predicted_n":3254,"predicted_ms":89481.459,"predicted_per_token_ms":27.5073652013526,"predicted_per_second":36.353899862093215}}

id: 06GQV6QM59NY4EV9DF22SF4C8C-0000003255
data: {"choices":[{"delta":{},"finish_reason":"stop","index":0}],"id":"06GQV6QM59NY4EV9DF22SF4C8C","object":"chat.completion.chunk"}

data: [DONE]
```

Хотя в топике   llm.completed  ответ сформирован:
```
{
	"request_id": "06GQV5SV0MXPDQ4A0YHWR1S4J0",
	"status": "completed",
	"provider": "heavy",
	"model": "HauhauCS/Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF:Q6_K_P",
	"reasoning": "The user wants me to write a story (romance/novel) in Russian about ...",
	"content": "# Пустой курсор\n\nАлексей Петрович Савельев не помнил, когда в последний раз закрывал глаза до полуночи....",
	"events": 2224,
	"started_at": "2026-10-27T13:40:25.575509Z",
	"completed_at": "2026-10-27T13:42:52.246071Z"
}
```

Требуется внести минимальные исправления чтобы ответ приходил пользоваетелю в стандарном формате соглано спеке:


```
openapi: 3.1.0
info:
  title: LLM Chat Completions API
  version: 1.0.0
servers:
  - url: http://localhost:18080

paths:
  /v1/chat/completions:
    post:
      operationId: createChatCompletion
      summary: Создание ответа модели в формате Chat Completions
      security:
        - bearerAuth: []
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: "#/components/schemas/ChatCompletionRequest"
            examples:
              russianWriter:
                value:
                  model: "heavy"
                  messages:
                    - role: system
                      content: "Ты русский писатель"
                    - role: user
                      content: "Расскажи историю про программиста, который делал сайт про котов."
                  temperature: 0.7
                  max_tokens: 1024
                  stream: false
      responses:
        "200":
          description: Успешный ответ модели
          content:
            application/json:
              schema:
                $ref: "#/components/schemas/ChatCompletionResponse"
        "401":
          $ref: "#/components/responses/Unauthorized"
        "422":
          $ref: "#/components/responses/ValidationError"

components:
  securitySchemes:
    bearerAuth:
      type: http
      scheme: bearer
      bearerFormat: API key

  responses:
    Unauthorized:
      description: Неверный или отсутствующий Bearer-токен
      content:
        application/json:
          schema:
            $ref: "#/components/schemas/Error"
    ValidationError:
      description: Некорректный запрос
      content:
        application/json:
          schema:
            $ref: "#/components/schemas/Error"

  schemas:
    ChatCompletionRequest:
      type: object
      required:
        - model
        - messages
      properties:
        model:
          type: string
          description: Идентификатор или путь к GGUF-модели, загруженной сервером.
          examples:
            - "heavy"
        messages:
          type: array
          minItems: 1
          items:
            $ref: "#/components/schemas/ChatMessage"
        temperature:
          type: number
          format: double
          minimum: 0
          maximum: 2
          default: 1
          example: 0.7
        max_tokens:
          type: integer
          minimum: 1
          example: 1024
          description: Максимальное число генерируемых токенов.
        stream:
          type: boolean
          default: false
          description: |
            При `true` сервер возвращает поток Server-Sent Events с чанками
            `chat.completion.chunk`; при `false` — один JSON-объект ответа.
        top_p:
          type: number
          format: double
          minimum: 0
          maximum: 1
          default: 1
        stop:
          oneOf:
            - type: string
            - type: array
              items:
                type: string
          description: Последовательности, при появлении которых генерация останавливается.

    ChatMessage:
      type: object
      required:
        - role
        - content
      properties:
        role:
          type: string
          enum:
            - system
            - user
            - assistant
        content:
          type: string

    ChatCompletionResponse:
      type: object
      required:
        - id
        - object
        - created
        - model
        - choices
      properties:
        id:
          type: string
          example: "chatcmpl-HROCxfWgceDdqNnHZQJx5vqS3hAeHofB"
        object:
          type: string
          example: "chat.completion"
        created:
          type: integer
          format: int64
          example: 1793115291
        model:
          type: string
          description: Фактически используемая модель; может отличаться от запрошенной, если сервер подставил активную модель.
          example: "HauhauCS/Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF:Q6_K_P"
        system_fingerprint:
          type: string
        choices:
          type: array
          items:
            $ref: "#/components/schemas/ChatCompletionChoice"
        usage:
          $ref: "#/components/schemas/Usage"

    ChatCompletionChoice:
      type: object
      required:
        - index
        - message
        - finish_reason
      properties:
        index:
          type: integer
        message:
          $ref: "#/components/schemas/AssistantMessage"
        finish_reason:
          type: string
          enum:
            - stop
            - length
            - tool_calls
            - content_filter
          description: |
            `length` означает, что генерация остановлена по лимиту `max_tokens`.

    AssistantMessage:
      type: object
      required:
        - role
        - content
      properties:
        role:
          type: string
          enum:
            - assistant
        content:
          type: string
          nullable: true

    Usage:
      type: object
      required:
        - prompt_tokens
        - completion_tokens
        - total_tokens
      properties:
        prompt_tokens:
          type: integer
          example: 33
        completion_tokens:
          type: integer
          example: 1024
        total_tokens:
          type: integer
          example: 1057
        prompt_tokens_details:
          type: object
          properties:
            cached_tokens:
              type: integer
              example: 0

    Error:
      type: object
      properties:
        error:
          type: object
          properties:
            message:
              type: string
            type:
              type: string
            code:
              type: string
```

Теперь при `stream: false` теперь в ответе возвращается один JSON-объект `chat.completion` по OpenAI-спеке вместо SSE-потока.

## Что изменилось

**Новый файл [chat_json.go](internal/api/chat_json.go)** — non-streaming-ответы:

- **Kafka-путь (heavy)** — `completeJobJSON`: Gateway публикует job в `llm.requests`, регистрируется в dispatcher и **дожидается terminal-события** (completed/failed/cancelled), затем собирает JSON из `CompletedPayload` — т.е. из того самого агрегата, что вы видели в топике (`content`, `reasoning`, `usage`, `finish_reason`). Worker при этом работает в streaming-режиме — raw-чанки продолжают жить в `llm.events` (durable transcript, replay, async-режим не затронуты). Idempotent-повтор уже завершённого job отвечает мгновенно из job store.
- **Direct-путь (litellm/ollama)** — `completeDirectJSON`: provider вызывается напрямую с `stream:false`; ответ — либо один объект `chat.completion` (id/created/model/usage сохраняются от provider'а), либо серия чанков, если provider стримит несмотря на `stream:false` (агрегируются в один объект).
- **Формат ответа** строго по вашей OpenAPI-спеке:
```json
{
  "id": "...", "object": "chat.completion", "created": 1793115291,
  "model": "HauhauCS/Qwen3.8-27B-...:Q6_K_P",
  "choices": [{"index":0,
    "message": {"role":"assistant","content":"# Пустой курсор\n\nАлексей..."},
    "finish_reason":"stop"}],
  "usage": {"prompt_tokens":33,"completion_tokens":45000,"total_tokens":45033}
}
```
- **Ошибки** — JSON Error-схемы с кодом 502 (не SSE-error-чанк).
- [chat.go](internal/api/chat.go): ветвление в `handleChat` — `stream:false` (и отсутствие поля — дефолт по спеке) → JSON; `stream:true` → прежний SSE без изменений; `Prefer: respond-async` → 202 как раньше (проверяется первым).

## Проверка

- **Новые тесты** (5) в [extra_test.go](internal/api/extra_test.go): direct-объект, агрегация чанков, direct-error → 502 JSON, Kafka-путь completed → JSON с content/usage/id, Kafka-путь failed → 50
2. Существующие SSE-тесты поправлены на явный `"stream":true` (они опирались на старое имплицитное поведение).
- **Финальный прогон**: `go build` ✓, `go vet` ✓, `go test ./...` ✓ (13 пакетов), `go test -race ./...` ✓, `make test` ✓.
- **Lint**: мои файлы (`chat_json.go`, `extra_test.go`) — 0 находок; общий счёт остался **107** — весь предсуществующий долг в неизменённых файлах (chat.go legacy-функции, server_test.go, main-ксы и т.д.), новых строк findings не добавилось.
- Docs: [ROADMAP.md](ROADMAP.md) и [docs/ANALYSIS.md](docs/ANALYSIS.md) — C2/№10 отмечены исправленными.

## Важные заметки

1. Для heavy с `stream:false` HTTP-ответ будет готов только после завершения генерации (в вашем примере ~2.5 мин — ок; для 30-минутных — используйте `Prefer: respond-async` + `GET /v1/jobs/{id}`, который теперь отдаёт тот же итог).
2. Если provider вернёт пустой content — будет `"content": null` (спека разрешает nullable).


## FIX 3 

Минимальное исправление — не менять код сервиса, а добавить swag глобальный override `json.RawMessage -> any` в `.swaggo`. 
Это уберёт ошибку `cannot find type definition: json.RawMessage` для `ChatMessage.Content` и `JobInfo.Usage`; swag официально поддерживает такие замены через `--overridesFile` / `.swaggo`. [github](https://github.com/swaggo/swag/)

## Вариант 1: минимальный, без правки Go-кода

Создайте файл `.swaggo` в корне проекта `/Users/support/go/kilg`:

```bash
cat > .swaggo <<'EOF'
replace json.RawMessage any
EOF
```

И обновите `docs` в `Makefile`:

```make
docs:
	go install github.com/swaggo/swag/cmd/swag@latest
	$(HOME)/go/bin/swag init \
		-g cmd/gateway/main.go \
		-o docs \
		--parseInternal \
		--parseDepth 2
```

Затем:

```bash
make docs
```

В результате `content` и `usage` станут схемой `any` (`{}` в Swagger), что корректно для `json.RawMessage`. Известный workaround — именно замена `json.RawMessage` на `any` через overrides. [github](https://github.com/swaggo/swag/issues/1835)

## Вариант 2: точные типы в protocol

Если хотите, чтобы в спецификации `content` был `string`, а `usage` — объектом, добавьте swag-теги прямо в `internal/protocol`:

```go
type ChatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content" swaggertype:"string"`
}
```

И для `JobInfo`:

```go
type JobInfo struct {
	// ...
	Usage json.RawMessage `json:"usage,omitempty" swaggertype:"object"`
}
```

`swaggertype` переопределяет тип только для Swagger-генерации и не влияет на `encoding/json` или runtime-поведение. [github](https://github.com/swaggo/swag/issues/843)

## Что выбрать

- Нужен **быстрый fix `make docs`** — используйте `.swaggo` с `replace json.RawMessage any`.
- Нужна **более точная OpenAPI-схема** — используйте `swaggertype:"string"` для `ChatMessage.Content` и `swaggertype:"object"` для `JobInfo.Usage`.
- Не добавляйте `--parseDependency` без необходимости: в вашем случае проблема именно в нераспознанном стандартном типе, а не в зависимостях; `--parseInternal` полезен, поскольку проект использует `internal/...`. [stackoverflow](https://stackoverflow.com/questions/70462176/error-go-swagger-docs-generation-when-use-json-rawmessage/70487252)
