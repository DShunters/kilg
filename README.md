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

### Мультимодальные запросы: изображения и видео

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
| `model:heavy` или без `model` | Heavy через Kafka |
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

Быстрый способ — готовый скрипт `scripts/video-request.sh`
(собирает тело запроса в файл и отправляет `curl -d @file`,
поэтому размер видео не ограничен лимитом аргументов shell):

```bash
# <видео> [промпт] [модель] [max_tokens]
scripts/video-request.sh video.mp4 "Опиши видео" litellm 800
```

Переменные окружения скрипта: `KILG_URL` (дефолт
`http://127.0.0.1:18080/v1/chat/completions`), `KILG_KEY`
(дефолт `mp123`; пустая строка — без Authorization).

Ручной способ (эквивалент, для больших файлов обязательно
через `-d @file` — inline-подстановка base64 в `-d '...'`
ломается об «argument list too long» на видео больше ~0.5 МБ):

```bash
python3 -c '
import base64, json
b64 = base64.b64encode(open("video.mp4", "rb").read()).decode()
print(json.dumps({"model": "litellm", "max_tokens": 800, "stream": False,
  "messages": [{"role": "user", "content": [
    {"type": "text", "text": "Опиши видео"},
    {"type": "video_url", "video_url": {"url": "data:video/mp4;base64," + b64}}]}]}))
' > /tmp/req.json
curl -N -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mp123' \
  -d @/tmp/req.json
```

Маршрутизация в обоих случаях одинаковая: видео ≤30с +
`model:litellm` → direct-путь LiteLLM; >30с или неизвестная
длительность → автоматически Heavy через Kafka (gateway
залогирует `routing to heavy by video duration`).

Ограничение размера: тело запроса > 10 MiB (дефолт
`MAX_REQUEST_BYTES`) — 413, а для heavy-маршрута сообщение
Kafka ещё обязано проходить `KAFKA_MAX_MESSAGE_BYTES`
(дефолт 10 MiB; топичный `max.message.bytes` поднимается
автоматически при старте). Для больших видео поднимите обе
переменные в `.env`, например до 50 MiB, и перезапустите
`make start`.

Пример: картинка (аналогично, часть `image_url`):

```bash
IMG=$(base64 -b 0 -i photo.jpg)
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
  gemma-4-E4B на `31.28.27.171:8081` — только картинки; для
  коротких видео нужна видео-совместимая модель, например
  Inkling); heavy (Qwen3.8-27B) поддерживает и фото, и видео;
- ollama-путь multimodal-контент пока сериализует в строку
  prompt (задача AUD-30).


## Gateway

                                  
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
        "content": "Ты популяный детский писатель."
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
        "content": "Ты популяный детский писатель."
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
        "content": "Ты популяный детский писатель."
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
                 ▼              ▼               ▼
          llm.completed   llm.events      on failure
                 │              │               │
                 │              ▼               ├──    llm.failed
                 │          Gateway             │
                 │          consumer            └──    llm.dlq
                 │              │
                 │              ▼
                 │           Dispatcher
                 │              │
                 └─────────────┤
                               ▼
                            Client
```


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

Authored by KILG, 2026
