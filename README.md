# KILG 

Kafka Interference LLM Gateway - это Kafka-backed gateway for routing chat completion requests to different LLM providers.

Проект находится на начальной стадии разработки. Основная архитектура уже собрана и покрыта базовыми тестами, однако API, конфигурация, обработка ошибок и внутренние контракты ещё могут изменяться без обратной совместимости.

## Статус проекта

**Early development / начальная стадия разработки**

Сейчас проект представляет собой рабочий прототип инфраструктурного LLM gateway со следующими компонентами:

- HTTP API в OpenAI-compatible стиле.
- Асинхронная обработка запросов через Kafka.
- Потоковая выдача результатов через Server-Sent Events.
- Хранение состояния jobs в памяти.
- Повторное подключение к SSE-потоку через `Last-Event-ID`.
- Базовая идемпотентность через `Idempotency-Key`.
- Поддержка нескольких backend-провайдеров.
- Отдельный gateway и worker процессы.
- Конфигурация через environment variables.
- Набор unit-тестов для API, Kafka fake-компонентов, job manager, routing, streaming и worker.

Проект пока не следует считать production-ready.

## Возможности

### HTTP API

Поддерживаемые endpoint’ы:

```text
GET    /health
GET    /ready
GET    /metrics

GET    /v1/health

GET    /v1/models
GET    /v1/models/{model}

POST   /v1/chat/completions

POST   /v1/embeddings

GET    /v1/jobs
GET    /v1/jobs/{id}
DELETE /v1/jobs/{id}
GET    /v1/jobs/{id}/events

GET    /v1/chat/completions/{id}
DELETE /v1/chat/completions/{id}
GET    /v1/chat/completions/{id}/messages
```


## VISION


### Мультимодальные запросы: изображения и видео (Пока до ~60-80 mb порог)

```
./bin/videoask-kilg-darwin-amd64 -key mp123 -model heavy  -max-tokens 4000  -video ~/Downloads/sity.mp4 -prompt "Опиши видео"
```

```
./bin/videoask-kilg-darwin-amd64 -key mp123 -model litellm  -max-tokens 4000  -video ~/Downloads/sity.mp4 -prompt "Опиши видео"
```

`POST /v1/chat/completions` принимает OpenAI-совместимые
content-части `image_url` (картинки) и `video_url` (видео) с
`data:`-URL (base64). Маршрутизация автоматически выбирает
провайдера по ёмкости:

| запрос | маршрут |
|--------|---------|
| видео ≤ 30с (`VIDEO_DIRECT_MAX_SECONDS`), `model:litellm` | direct — проксируется видео-совместимой модели LiteLLM |
| видео > 30с или длительность неизвестна (remote URL/битый контейнер) | Heavy через Kafka (автоматически) |
| картинка ≤ 768 KiB base64 (`VISION_DIRECT_MAX_BYTES`) | direct — проксируется модели image-to-text |
| картинка > 768 KiB base64 | Heavy через Kafka (автоматически) |
| `max_tokens` выше ёмкости провайдера (ollama 2000 / litellm 20000 / heavy 32000) | Heavy через Kafka |
| `model:heavy` или без `model` | Heavy через Kafka или модели по умолчанию  |
| только текст | как прежде (обратная совместимость) |

Heavy — потолок: дальше маршрутизация не перерутингивается.
Ответ клиента всегда в прежнем формате: `stream:false` — один
объект `chat.completion`, `stream:true` — SSE-чанки; ответ
heavy-провайдера может содержать `reasoning_content`.

Поддерживаемые контейнеры видео: MP4/MOV (атом `moov/mvhd`) и
WebM (EBML `Info/Duration`). Формат части — канонический:

```json
{"type":"video_url","video_url":{"url":"data:video/mp4;base64,...."}}
```

### CLI для видео-запросов: cmd/videoask

Если провайдер вернул пустой `content` и заполнил только
`reasoning_content`, videoask печатает reasoning в stdout с
предупреждением на stderr (иначе CLI молчал бы).

Основной инструмент video-запросов — Go-клиент `cmd/videoask`
(AUD-33): тело запроса собирается в памяти и отправляется одним
http.Request, поэтому размер видео не ограничен лимитом
аргументов shell («argument list too long»); поддерживается стриминг
SSE-чанков на лету.

Важно! Видео не получилось просто предедать с помощью curl - по этому нужен специальтный конвертор(можно можно использовать аналогичные скрипты Python/BASH или утилиту на GO)

Еe сборка:
```bash
go build -o bin/videoask ./cmd/videoask

# разовый запуск (без сборки)
go run ./cmd/videoask -video ~/Downloads/DShunters.mp4 \
  -model litellm -max-tokens 8000

# стриминг: content-дельты печатаются на лету в stdout,
# reasoning — на stderr
go run ./cmd/videoask -video clip.mp4 -model litellm \
  -stream -show-reasoning
```

Флаги: `-video` (обязательно), `-prompt` (дефолт «Опиши
видео»), `-model` (дефолт litellm), `-max-tokens` (дефолт
8000), `-stream`, `-show-reasoning`, `-url` (дефолт
`http://127.0.0.1:18080/v1/chat/completions`), `-key`
(дефолт `mp123`; пустая строка — без Authorization-заголовка),
`-timeout` (дефолт 15m).

Пакет `internal/videoask` переиспользуем:
`Run(ctx, Options, stdout, stderr)` с `context.Context` —
удобно для встраивания и тестов.

Легаси: `scripts/video-request.sh` (bash+python3, `curl -d
@file`) сохранён для обратной совместимости и не будет
развиваться.

Маршрутизация во всех случаях одинаковая: видео ≤30с +
`model:litellm` → direct-путь LiteLLM; >30с или неизвестная
длительность → автоматически Heavy через Kafka (gateway
залогирует `routing to heavy by video duration`).

Ограничения размера (видео больше 10 MiB):

- тело запроса > `MAX_REQUEST_BYTES` (дефолт 10 MiB) — 413;
- heavy-маршрут: сообщение Kafka > `KAFKA_MAX_MESSAGE_BYTES`
  (дефолт 10 MiB; топичный `max.message.bytes` поднимается
  автоматически при старте);
- запись/чтение крупных сообщений по TLS ограничены
  `KAFKA_REQUEST_TIMEOUT` (дефолт 30с; AUD-32: 45 MiB при
  uplink < 1.5 MiB/s не укладываются в 30с на попытку, и после
  10 ретаев ≈ 5 минут gateway отвечает
  `write tcp ... i/o timeout`).

Для больших видео поднимите переменные в `.env` (например,
`MAX_REQUEST_BYTES=52428800`, `KAFKA_MAX_MESSAGE_BYTES=52428800`,
`KAFKA_REQUEST_TIMEOUT=300s`) и перезапустите `make start`.


### IMAGEASK

C помошью сервиса можно также попросить сделать описание изображения и получить такой же ответ,  как от обычной image-to-text LLM. 
Пример: картинка (аналогично, часть `image_url`):

```bash
IMG=$(base64 -b 0 -i photo.jpg)
```

```bash
curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{"model":"heavy","messages":[{"role":"user","content":[
    {"type":"text","text":"Что на фото?"},
    {"type":"image_url","image_url":{"url":"data:image/jpeg;base64,'"$IMG"'"}}]}],
    "max_tokens":3000,"stream":false}'
```

Ограничения:

- размер тела запроса ограничен `MAX_REQUEST_BYTES` (дефолт
  10 MiB; 413 при превышении) — это же ограничение и для
  Kafka-сообщений (`KAFKA_MAX_MESSAGE_BYTES`, дефолт 10 MiB);
- direct-модель LiteLLM должна поддерживать видео (модель
  gemma-4-E4B только картинки; для коротких видео нужна видео-совместимая модель, 
  например Inkling); heavy (Qwen3.8-27B) поддерживает и фото, и видео;
- ollama-путь multimodal-контент пока сериализует в строку prompt (AUD-33).


## EMBEDDING

Пример отправки запроса эмбединга nomic-embed-text:latest

```
curl -H "Content-Type: application/json" -H "Authorization: Bearer mp123"  --fail-with-body \
  --max-time 900 \
  http://127.0.0.1:18080/v1/embeddings \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "nomic-embed-text:latest",
    "input": [
      "Первый тестовый документ.",
      "Второй тестовый документ."
    ],
    "truncate": false,
    "keep_alive": "30m"
  }'
```

Пример отправки запроса эмбединга к bge-m3:latest
   
```
curl -H "Content-Type: application/json" -H "Authorization: Bearer mp123"  --fail-with-body \
  --max-time 900 \
  http://127.0.0.1:18080/v1/embeddings \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "bge-m3:latest",
    "input": [
      "Первый тестовый документ.",
      "Второй тестовый документ."
    ],
    "truncate": false, 
    "keep_alive": "30m"
  }'
```
Провайдеры одной модели объединяются в HA-кластер: reliability — failover, parallel — шардинг input, quality — строгий primary. Пусто = legacy (только ollama). Режимы эмбадинга: 
```
reliability с failover-цепочкой дает отказоустойчивость (нужно несколько однотипных провайдеров); 
parallel — шардинг input по совместимым провайдерам позволяет ускорить обработку; 
quality — строгий одиночный primary провайдер, подойдет в случае когда  качество важнее скорости и ошибки не критичны.
```
Настроить провайдеров эмбединга и изменить режим работы можно, через переменные окружения, так и веб-интерфейс.


## METRICS


Можно подключать, как классических Openai провайдеров LLM вроде lama.ccp, так и любой кастомный экспортер GPU. 


### Observability: метрики (AUD-34)


Gateway (`:18080/metrics`) и worker (`:18081/metrics`) отдают
Prometheus exposition. Каждый запрос коррелируется через
`request_id` (ULID): он присутствует во всех структурированных
логах жизненного цикла (маршрутизация, постановка в очередь,
старт/завершение на worker'е), в jobs store и в SSE id событий.
Метрики агрегированы (request_id намеренно НЕ метка —
кардинальность).

Метрики gateway/worker:

| метрика | тип | где пишется |
|---------|-----|-------------|
| `llm_requests_total{provider,status}` | counter | gateway |
| `llm_requests_active` | gauge | worker |
| `llm_requests_failed_total{provider}` | counter | gateway |
| `llm_queue_duration_seconds{provider}` | histogram | worker (от CreatedAt до старта генерации) |
| `llm_generation_duration_seconds{provider}` | histogram | worker |
| `llm_tokens_total{type}` | counter | worker |
| `llm_reasoning_tokens_total` | counter | worker (когда провайдер репортит reasoning-токены; llama.cpp/Inkling пока нет) |
| `llm_output_tokens_total` | counter | worker |
| `kafka_publish_total{topic,result}` / `kafka_publish_errors_total{topic}` | counter | gateway и worker |
| `kafka_consumer_lag{topic,partition}` | gauge | worker (KAFKA_LAG_INTERVAL, дефолт 15с) |
| `llm_client_disconnects_total` | counter | gateway |
| `llm_reconnects_total` | counter | gateway |
| `llm_replayed_events_total` | counter | gateway |

Метрики провайдеров (AUD-34): gateway фоново скрейпит endpoints
метрик провайдеров и ре-экспонирует их на своём `/metrics` с
добавленной меткой `provider` (имена метрик провайдеров не
меняются — `llamacpp:*`, `nvidia_gpu_*`). Настройка:

```bash
PROVIDER_METRICS_ENABLED=true            # дефолт true; без targets — no-op
PROVIDER_METRICS_INTERVAL=30s            # интервал скрейпа
PROVIDER_METRICS_TIMEOUT=10s             # таймаут одного скрейпа
PROVIDER_METRICS_TARGETS="heavy|https://deep.llm.net:9400/metrics|MEGASECRET1;heavy|https://deep.llm.net/metrics|MEGASECRET1;litellm|http://fast.llm.net:9400/metrics;litellm|http://fast.llm.net:8090/metrics|MEGASECRET2"
```

Тут все ручки /metrics отдают ванильные метрики  Lama.cpp, сокет с портом :9400/metrics - отдает кастомные метрики с хоста с GPU.

Формат `PROVIDER_METRICS_TARGETS`: записи `provider|url|apiKey`
через `;` (apiKey необязателен; несколько URL одного провайдера —
несколько записей). **Значение обязательно в кавычках** — при
`source .env` символ `;` интерпретируется shell как разделитель
команд. Собственные метрики скрапера:
`provider_metrics_up{provider,url}`,
`provider_metrics_scrape_errors_total{provider,url}`,
`provider_metrics_last_scrape_timestamp_seconds{provider,url}`.
Ошибки скрейпа не прерывают gateway: последний снимок провайдера
сохраняется, `up=0` сигнализирует устаревает.

### Примеры запросов метрик (curl)

Если задан `API_KEYS` (AUD-35), запросы к `/metrics` требуют
Bearer-токен клиента: `-H "Authorization: Bearer <token>"`
(в примерах ниже — `mp123`). `/health`, `/ready` и worker
`:18081` остаются открытыми. Для Prometheus в `scrape_config`
используйте `bearer_token`.

Через gateway (агрегированные метрики с меткой `provider`):

```bash
# все метрики gateway + провайдеров
curl -sS -H 'Authorization: Bearer mp123' http://127.0.0.1:18080/metrics

# только метрики провайдеров
curl -sS -H 'Authorization: Bearer mp123' http://127.0.0.1:18080/metrics | grep -E '^llamacpp:|^nvidia_gpu'

# только heavy
curl -sS -H 'Authorization: Bearer mp123' http://127.0.0.1:18080/metrics | grep 'provider="heavy"'

# только litellm (нагрузка GPU, энергия, стоимость)
curl -sS -H 'Authorization: Bearer mp123' http://127.0.0.1:18080/metrics | grep 'provider="litellm"'

# здоровье скрапера (up / ошибки / последний снимок)
curl -sS -H 'Authorization: Bearer mp123' http://127.0.0.1:18080/metrics | grep '^provider_metrics'
```

Метрики worker'а (очередь, генерация, лаг, токены) — отдельный endpoint:

```bash
curl -sS -H 'Authorization: Bearer mp123' http://127.0.0.1:18081/metrics | grep -E '^llm_|^kafka_'
```

Напрямую у провайдеров (проверено 2026-12-21):

```bash
# heavy (llama.cpp) — требует Bearer-ключ (OPENAI_KEY)
> Хосты `*.llm.net` и ключи `MEGASECRET*` — плейсхолдеры схемы
> документирования; реальные адреса и ключи лежат в `.env`
> (см. `PROVIDER_METRICS_TARGETS`, `OPENAI_BASE_URL`).

curl -sS -H 'Authorization: Bearer MEGASECRET1' https://deep.llm.net/metrics

# heavy GPU-экспортер (энергия/стоимость) (без ключа 401)
curl -sS -H 'Authorization: Bearer MEGASECRET2' https://deep.llm.net:9400/metrics


# litellm llama.cpp — требует LITELLM_API_KEY (без ключа 401)
curl -sS  -H 'Authorization: Bearer MEGASECRET2' http://fast.llm.net:8090/metrics 
```
# litellm GPU-экспортер (энергия/стоимость) — без авторизации
curl -sS -H 'Authorization: Bearer MEGASECRET2' http://fast.llm.net:9400/metrics


Чтобы llama.cpp самого litellm тоже попадал на `/metrics`
gateway (метки `llamacpp:*{provider="litellm"}`), дополните
`PROVIDER_METRICS_TARGETS` записями и перезапустите
`make start`. Запись `heavy|https://deep.llm.net:9400/metrics`
— заготовка: когда на хосте heavy появится GPU-экспортер:

```bash
PROVIDER_METRICS_TARGETS="heavy|https://deep.llm.net:9400/metrics;heavy|https://deep.llm.net/metrics|MEGASECRET1;litellm|http://fast.llm.net:9400/metrics;litellm|http://fast.llm.net:8090/metrics|MEGASECRET2"
```

Полезные метрики для дашбордов:

| вопрос | метрика |
|--------|---------|
| загрузка heavy/litellm (в обработке) | `llamacpp:requests_processing{provider=...}` |
| скорость генерации, ток/с | `llamacpp:predicted_tokens_seconds{provider=...}` |
| кэш prompt | `llamacpp:prompt_tokens_cached_total` |
| температура / утилизация GPU | `nvidia_gpu_temperature_celsius`, `nvidia_gpu_utilization_percent` |
| потребление и стоимость | `nvidia_gpu_power_draw_watts`, `nvidia_gpu_energy_consumption_kwh_total`, `nvidia_gpu_energy_cost_total{currency="RUB"}` |
| очередь KILG | `llm_queue_duration_seconds`, `kafka_consumer_lag` |
| отказы | `rate(llm_requests_failed_total[5m])`, `rate(kafka_publish_errors_total[5m])` |
| жив ли скрапер | `provider_metrics_up{provider=...}` |



## WEB


## Административный UI (AUD-37)

Встроенный SPA («River Vision») на `/` gateway-порта — один
бинарник, без CORS и без отдельного веб-сервера. Страницы:
Dashboard, Traffic Flow, Providers, Jobs, Metrics (Grafana-style
поиск метрик и графики), Kafka (настройки, статус брокеров, HA),
Events (SSE-поток задач), Settings.

### Сборка фронтенда — нужен pnpm

Фронтенд — vanilla-TypeScript без сборщика; `tsc` + `vitest`
ставятся через **pnpm**:

```bash
apt install pnpm -y        # установка pnpm (Linux)
brew install pnpm -y        # установка pnpm (macOS)

make frontend               # pnpm install + tsc -> internal/ui/static
make test-frontend          # vitest (41 тест)
```

Важно:

- собранный SPA **уже закоммичен** в `internal/ui/static/` —
  `make build-mac`/`make build-linux` работают даже без Node;
  `make frontend` нужен только после изменений в `frontend/src`;
- если pnpm нет, `make frontend` автоматически использует
  `npx tsc` (нужен только Node.js 20+);
- pnpm 10+ по умолчанию игнорирует build-скрипты зависимостей —
  для esbuild (зависимость vitest) это разрешено в
  `frontend/package.json` (`pnpm.onlyBuiltDependencies`).

### Авторизация UI

Логин/пароль по умолчанию `admin:admin` ( HttpOnly
session-cookie, HMAC-SHA256). Переменные окружения:

```bash
UI_ENABLED=true             # выключить UI целиком
UI_ADMIN_USER=admin
UI_ADMIN_PASSWORD=admin     # обязательно смените для продакшена
UI_SESSION_SECRET=          # пустой — случайный ключ (сессии
                             # инвалидируются рестартом)
UI_SESSION_TTL=12h
```

UI-сессия также авторизует `GET /metrics` и worker-метрики
(`UI_WORKER_METRICS_URL`); Prometheus продолжает работать по
`API_KEYS` как прежде.


## Gateway


Это основной компонент системы - входная точка.
Текущий Gateway уже делает:
                            
```text
Kafka
  │
  │ lm.events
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
```text    
| Topic           | Назначение                               |
| --------------- | ---------------------------------------- |
| `llm.requests`  | очередь заданий Worker                   |
| `llm.events`    | event log для Gateway/SSE/replay         |
| `llm.completed` | готовый результат генерации              |
| `llm.failed`    | terminal failure                         |
| `llm.dlq`       | сообщения, которые не удалось обработать |
```
Текущий Gateway именно так и построен: `jobs.Manager` считает Kafka event log источником истины и может восстанавливать состояние через replay.


### Chat Completions

Основной endpoint:

```text
POST /v1/chat/completions
```

Примеры запросов с явным указанием модели:

```bash
curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{
    "model": "ollama",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }'
```

```bash
curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{
    "model": "litellm",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }'
```

```bash
curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ]
  }'
```

Параметр `model` используется как логическое имя маршрута gateway, а не обязательно как физическое имя модели провайдера.

Примеры логических маршрутов:

```text
heavy
litellm
ollama
```

Физическое имя модели для каждого провайдера задаётся в конфигурации отдельно.

### Модель по умолчанию

Если поле `model` не передано, gateway может использовать:

```text
DEFAULT_MODEL
```

Например:

```bash
export DEFAULT_MODEL=heavy
```

В этом случае запрос без `model` будет обработан так, как будто клиент передал:

```json
{
  "model": "heavy"
}
```

Если `model` отсутствует и `DEFAULT_MODEL` не задан, gateway возвращает ошибку `400`.
Поддержка запросов без `model` является расширением gateway. В стандартном OpenAI-compatible API клиент обычно передаёт модель явно.

### AIROUTING

Повлиять на изменение маршрута к провайдеру можно не только путем явного его указания, но и с помощью пердачи в запросе max_tokens
  

"max_tokens": 80000  -->  heavy  

```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{                         
           
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ], 
    "temperature": 0.7,  
    "max_tokens": 80000,
    "stream": false
  }'    
```

Запрос ниже уйдет провайдеру litellm "max_tokens": 8000  --> litellm

```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{
  
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      { 
        "role": "user",
        "content": "Расскажи историю про программиста и кота."
      }
    ], 
    "temperature": 0.7,
    "max_tokens": 8000,
    "stream": false
  }'
``` 

Запросы с небольшим max_tokens остаются провайдеру оллама 1024 --> ollama

```
curl -N -sS http://localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d '{

    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 1024,
    "stream": false
  }'
```


## SVG 


### Итоговая схема работы KILG после рефакторинга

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
                       │  LLM response   │
                       └───────┬────────┘
                               │
                 ┌─────────────┼──────────────┐
                 ▼             ▼              ▼
          llm.completed   llm.events      on failure
                 │              │               │
                 │              ▼               ├──    llm.failed
                 │          Gateway             │
                 │          consumer            └──    llm.dlq
                 │              │
                 │              ▼
                 │           Dispatcher
                 │              │
                 └─────-────────┤
                                ▼
                            Client
```

В итоге ожидается, что даже запросы, которые были зарегистрированы, но ушли в статус  failed - не пропадут, если клиент передаст в запросе Idempotency-Key и данные в Kafka к этому периоду еще не успеют аннигилироваться(по умолчанию этот период равен неделе). 
```
curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Authorization: Bearer mp123' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: request-123456' \
  -d '{
    "model": "heavy",
    "messages": [
      {
        "role": "system",
        "content": "Ты популяный русский писатель"
      },
      {
        "role": "user",
        "content": "Расскажи историю про программиста и кота"
      }
    ],
    "temperature": 0.7,
    "max_tokens": 32000,
    "stream": false
  }'
```
После обрыва соединения отправляется точно такой же запрос с тем же ключом.
Если результат уже сформирован, KILG возвращает его из хранилища*, не запуская inference повторно.


### Асинхронный режим


Планируется использовать async mode для потенциально долгих запросов с большим значением "max_tokens".

Почему нужен async mode?

Если перед Gateway стоит nginx/load balancer с жёстким:

```text
timeout = 1000s
```

то невозможно гарантировать:

```text
HTTP connection > 1000s
```

даже если Go и Kafka работают идеально.


Поэтому:

```text
standard mode
```

используется для обычных запросов.

А:

```text
async mode
```

используется для потенциально долгих запросов - это единственный архитектурно надёжный вариант.


# MIT Licence

Authored by DShunters, 2026
