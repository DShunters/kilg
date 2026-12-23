# KILG — Справочник конфигурации

Все настройки читаются из переменных окружения (`internal/config/config.go`).
Значения по умолчанию — из `Default()`; пример — [example.env](../example.env).
`.env` (локальный файл с секретами) игнорируется git.

## HTTP / Gateway

| Переменная | По умолчанию | Описание |
|---|---|---|
| `HTTP_ADDR` | `:18080` | Адрес HTTP-сервера Gateway |
| `WORKER_HTTP_ADDR` | `:18081` | Адрес HTTP-сервера Worker (`/health`, `/metrics`) |
| `API_KEYS` | *(пусто)* | Комма-список Bearer-ключей. **Пусто = аутентификация отключена** |
| `DEFAULT_MODEL` | `heavy` | Логическая модель по умолчанию, если `model` не передан в запросе |
| `LOG_LEVEL` | `info` | Уровень slog (`debug`, `info`, ...) |
| `MAX_REQUEST_BYTES` | `10485760` | Лимит JSON-тела gateway (AUD-06/AUD-42). **Hot** — меняется из UI без рестарта |

### Два лимита размера: HTTP и Kafka (AUD-42)

Размер больших запросов (vision/videoask) ограничивают **два
независимых** лимита; для base64-вложений считайте оба:

| Лимит | Переменная | Где проверяется |
|---|---|---|
| Тело HTTP-запроса | `MAX_REQUEST_BYTES` | gateway, `decodeRequestBody` (413 `payload_too_large`) |
| Сообщение Kafka | `KAFKA_MAX_MESSAGE_BYTES` | producer/consumer + `max.message.bytes` топиков (broker) |

Base64 увеличивает данные на ~33%: видео 60 MiB в JSON-теле
занимает ~80 MiB, поэтому для файла 60 MiB нужны оба лимита
≥ ~80 MiB (например, `104857600`). Ошибка вида
`request body too large (max 52428800 bytes)` означает, что
упёрлись в `MAX_REQUEST_BYTES`, а не в Kafka-лимит.
`MAX_REQUEST_BYTES` горячий (UI → «Сохранить» применяется
сразу); `KAFKA_MAX_MESSAGE_BYTES` требует перезапуска
(кнопка «Перезапуск gateway» в UI).

## Kafka

| Переменная | По умолчанию | Описание |
|---|---|---|
| `KAFKA_BROKERS` | `kafka.llm.net:9092` | Комма-список брокеров |
| `KAFKA_REQUEST_TOPIC` | `llm.requests` | Топик заданий |
| `KAFKA_EVENTS_TOPIC` | `llm.events` | Event log |
| `KAFKA_COMPLETED_TOPIC` | `llm.completed` | Дюрэбл-агрегаты результата |
| `KAFKA_FAILED_TOPIC` | `llm.failed` | Терминальные ошибки |
| `KAFKA_DLQ_TOPIC` | `llm.dlq` | Dead-letter queue |
| `KAFKA_CONSUMER_GROUP` | `gateway` | Consumer group Gateway (llm.events) |
| `KAFKA_WORKER_GROUP` | `heavy-llm-worker` | Consumer group Worker (llm.requests) |
| `KAFKA_AUTO_CREATE` | `true` | Создавать недостающие топики при старте (admin API) |
| `KAFKA_PARTITIONS` | `3` | Партиции создаваемых топиков |
| `KAFKA_REPLICATION` | `1` | Replication factor создаваемых топиков |
| `KAFKA_CONSUMER_START` | `latest` | Начальный offset для новых consumer group: `latest`/`earliest` |
| `KAFKA_ADDRESS_REWRITE` | *(пусто)* | Комма-список `advertised=actual` (исправление advertised-адресов, Docker/remote) |

Производитель-настройки в коде: `acks=all`, idempotent producer, `Retry.Max=10`,
`MaxOpenRequests=1` (sarama idempotence), `Producer.Timeout=30s`.
Consumer: авто-коммит 1s, heartbeat 10s, session timeout 30s, rebalance timeout 60s.

## Heavy LLM (OpenAI-compatible)

| Переменная | По умолчанию | Описание |
|---|---|---|
| `OPENAI_BASE_URL` | `https://deep.llm.net/v1` | Base URL heavy LLM |
| `OPENAI_MODEL` | `HauhauCS/Qwen3.8-27B-...` | Физическое имя модели |
| `OPENAI_KEY` | *(заполнен в коде/окружении)* | API-ключ heavy LLM |
| `HEAVY_LLM_TIMEOUT` | `2h` | Общий таймаут одной генерации |
| `HEAVY_LLM_IDLE_TIMEOUT` | `10m` | Максимальный интервал без чанка от upstream |
| `HEAVY_WORKERS` | `2` | Максимум одновременных генераций (worker) |
| `HEAVY_MAX_RETRY` | `3` | Максимум попыток обработки одного задания |
| `HEAVY_HEARTBEAT` | `30s` | **Принимается, но не используется** (heartbeat не реализован) |

## LiteLLM

| Переменная | По умолчанию | Описание |
|---|---|---|
| `LITELLM_URL` | `http://fast.llm.net:8081/v1` | Base URL LiteLLM |
| `LITELLM_MODEL` | `gemma-4-E4B-...` | Имя модели |
| `LITELLM_API_KEY` | *(пусто)* | API-ключ |
| `LITELLM_TIMEOUT` | `5m` | Таймаут генерации |

## Ollama

| Переменная | По умолчанию | Описание |
|---|---|---|
| `OLLAMA_URL` | `http://ollama.llm.net:11434` | Base URL Ollama |
| `OLLAMA_MODEL` | `llama3.2:3b-instruct-q4_K_M` | Chat-модель |
| `OLLAMA_EMBED_MODEL` | `nomic-embed-text:latest` | Embeddings-модель |
| `OLLAMA_API_KEY` | *(пусто)* | API-ключ |
| `OLLAMA_TIMEOUT` | `5m` | Таймаут генерации/embeddings |

## Прочее

| Переменная | По умолчанию | Описание |
|---|---|---|
| `CONTEXT_WINDOW` | `8192` | **Принимается, но нигде не используется** (закладка под авто-async-режим) |
| `SSE_BUFFER_SIZE` | `1024` | Буфер событий на живой SSE-поток (Dispatcher); при переполнении live-доставка отбрасывается, replay остаётся доступен |

---

## Известные несоответствия конфигурации

1. `HEAVY_HEARTBEAT`, `CONTEXT_WINDOW` — мёртвые настройки (принимаются, не применяются).
2. `make run` в Makefile переопределяет `OPENAI_BASE_URL`/`OPENAI_MODEL` на mock-значения,
   а в `make start` большой блок `export ...` фактически не действует
   (каждая строка рецепта — отдельный shell; реальные значения берутся из `.env`).
3. `example.env` содержит `API_KEYS=` (пусто) → по умолчанию Gateway открыт для всех.
