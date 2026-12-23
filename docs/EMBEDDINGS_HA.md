# Embeddings HA (AUD-39)

HA-кластер embedding-провайдеров для `POST /v1/embeddings`:
несколько независимых провайдеров (нативный Ollama и
OpenAI-совместимые endpoint'ы), режимы надёжности/параллелизма/
качества и горячая перенастройка из `/#/settings` без рестарта.

## 1. Конфигурация

Все ключи — в `.env` (редактируются и через UI):

| Ключ | Значение | Hot |
|---|---|---|
| `EMBEDDING_MODE` | `reliability` \| `parallel` \| `quality` | да |
| `EMBEDDING_PROVIDERS` | JSON-массив провайдеров (пусто = legacy) | да |
| `EMBEDDING_TIMEOUT` | таймаут одной попытки (по умолчанию `120s`) | да |

Схема элемента массива:

```json
[
  {
    "name": "ollama",
    "url": "http://ollama.llm.net:11434",
    "type": "ollama",
    "models": ["bge-m3:latest", "nomic-embed-text:latest"]
  },
  {
    "name": "fast-embed",
    "url": "https://fast.llm.net:8082/v1",
    "type": "openai",
    "models": ["bge-m3:latest"],
    "api_key": "MEGASECRET3",
    "timeout_sec": 60
  }
]
```

Поля: `name` (уникальный), `url` (http/https; для `type=ollama`
— хост, клиент добавляет `/api/embed`; для `type=openai` — база
API, клиент добавляет `/embeddings`, обычно `.../v1`), `type`,
`models` (список обслуживаемых моделей, точное совпадение с
запросом), `api_key` (Bearer, опционально), `timeout_sec`
(опционально, переопределяет `EMBEDDING_TIMEOUT`).

Валидация выполняется при сохранении в UI (422 до записи в
`.env`) и при старте gateway (ошибка парсинга = кластер
выключен, legacy-путь, WARN в логе).

## 2. Режимы

- **reliability** (по умолчанию) — цепочка failover: провайдеры
  перебираются в порядке списка, первый успех отвечает. Все
  упавшие ошибки агрегируются в тело 502.
- **parallel** — при ≥2 совместимых провайдерах input режется
  на контигуальные шарды (по числу провайдеров), шарды
  выполняются параллельно, результаты мерджатся по исходным
  индексам; usage суммируется. Упавший шард повторяется на
  следующем провайдере цепочки (ротация: домашний провайдер
  i-го шарда — i-й в списке). Ошибка запроса — только если
  шард упал на всех провайдерах. При <2 провайдерах — путь
  reliability.
- **quality** — строгий одиночный primary (первый в списке):
  качество/однородность векторов важнее доступности; ошибка
  primary = ошибка запроса.

Выбор «надёжность или качество» — это переключатель `EMBEDDING_MODE`;
параллелизм включается режимом `parallel` для ускорения
распаралеливанием по однотипным маленьким провайдерам.

## 3. Адаптеры и структуры ответов

Провайдеры имеют РАЗНЫЕ структуры ответов — кластер нормализует
их в `Result` (векторы в порядке input + usage):

- Ollama `/api/embed`: `{embeddings: [[...]], model,
  prompt_eval_count}`; запрос несёт `truncate`/`keep_alive`
  (additive-поля `protocol.EmbeddingsRequest`);
- OpenAI `/v1/embeddings`: `{data: [{embedding, index}], model,
  usage{prompt_tokens, total_tokens}}`; порядок `data` не
  гарантирован — адаптер сортирует по `index` и проверяет
  разрывы; `dimensions`/`user` пробрасываются в запрос.

Кодирование ответа gateway (`encoding_format`, `dimensions`)
выполняется кластером едиными helper'ами `protocol`
(`TruncateVectors`, `EncodeVector`) — семантика совпадает с
legacy ollama-клиентом.

## 4. Ошибки

- модель не найдена ни у одного провайдера → 404
  `model_not_found` (param `model`);
- ошибки провайдеров → маппинг `writeProviderError` (502 и т.д.)
  с агрегированными сообщениями по провайдерам/шардам.

## 5. UI (/#/settings)

Группа «Embeddings (HA) (AUD-39)»: режим (select), таймаут,
структурный редактор провайдеров (строки name/type/url/models/
api_key/timeout_sec, кнопка «+ провайдер», удаление строк),
сериализация в `EMBEDDING_PROVIDERS`. Сохранение — hot:
кластер пересобирается без рестарта (applyHot →
`Server.SetEmbeddingCluster`).

## 6. Совместимость (BC)

- Пустой `EMBEDDING_PROVIDERS` = поведение до AUD-39:
  `/v1/embeddings` обслуживает ollama-провайдер
  (`providers.EmbedderOf`), legacy-путь не изменён.
- Существующие провайдеры (heavy/litellm/ollama chat/generate)
  не затронуты: пакет `internal/providers/embedding` изолирован.
- `truncate`/`keep_alive` в `EmbeddingsRequest` — additive-поля:
  старые клиенты их не шлют, legacy-клиент ollama их игнорирует.