
## Отчёт: AUD-34 — Observability (метрики KILG + метрики провайдеров)

### 1. Выполненные задачи

**Дыры существующих метрик закрыты** (определения были, записи не было):
- `llm_queue_duration_seconds` — worker observe `time.Since(req.CreatedAt)` при старте генерации;
- `llm_reasoning_tokens_total` — `protocol.Usage` дополнен опциональными `reasoning_tokens` + `completion_tokens_details.reasoningTokens` (BC, omitempty); llama.cpp/Inkling пока не репортят — задокументировано, счётчик наполнится при поддержке провайдером;
- `kafka_consumer_lag` — новый [kafka.LagExporter](internal/kafka/lag.go) в worker (`KAFKA_LAG_INTERVAL`, дефолт 15с): high-watermark − committed offset через `sarama.Client` + `ClusterAdmin`;
- `kafka_publish_total/errors` — gateway-публикации в `llm.requests` и queued/cancelled-события instrument'ны (`observePublish`).

**Метрики провайдеров** — новый пакет [internal/providermetrics](internal/providermetrics/providermetrics.go): фоновый скрапер gateway (`PROVIDER_METRICS_TARGETS` формата `provider|url|apiKey;...`) + кастомный `prometheus.Collector` — ре-экспозиция на `/metrics` с меткой `provider` (имена `llamacpp:*`/`nvidia_gpu_*` не меняются; поддержаны counter/gauge/untyped/histogram/summary). Безопасность: `provider_metrics_up`, `provider_metrics_scrape_errors_total`, `last_scrape_timestamp`; при недоступности провайдера сохраняется последний снимок (stale), паник нет.

**request_id-корреляция**: генерация ULID перенесена до `routeRequest` — все routing-логи несут `request_id`; аудит логов api/worker — запрос-специфичные записи покрыты. Политика задокументирована: метрики агрегированы (request_id намеренно не метка — кардинальность), корреляция через логи + jobs store + SSE id.

**Swagger**: `newMetricsHandler` + `@Router /metrics`; `make docs` переписан — warning «no Go files in ./» устранён, `/metrics` в спецификации.

**Живой баг найден и починен**: некавычённое `PROVIDER_METRICS_TARGETS` в `.env` — при `source` символ `;` резался shell'ом, скрапер не стартовал. Кавычки обязательны (README/example.env обновлены).

### 2. Тестирование
- Новые тесты: providermetrics — 10, lag — 4, config — 2; **15/15 пакетов**, race 6/6, vet 0, **lint 102 (baseline)**
- Живая проверка: `provider_metrics_up=1` для обоих; **21 метрика `llamacpp:*{provider="heavy"}`** и **11 `nvidia_gpu_*{provider="litellm"}`** (включая `energy_consumption_kwh_total` и `energy_cost_total{currency="RUB"}`); `kafka_consumer_lag{topic="llm.requests",partition=0..2}`; `llm_queue_duration_seconds_count` после запроса; **request_id ответа `06H9HV69...` = request_id в логе маршрутизации**; `make docs` без warning

### 3. Безопасность
Скрейпер: таймауты на target, ошибки не прерывают gateway, stale-snapshot, изолированный registry в тестах. LagExporter: ошибки скрейпа логируются, gauge держит последнее значение.

### 4. Совместимость
Только дополнение: `Usage` omitempty; `KAFKA_LAG_INTERVAL=0` выключает lag; скрапер — no-op без targets; публичные контракты не менялись.

### 5. Рефакторинг
`gatherIndex`/`newMetricsHandler`/`applyConsumerTimeouts` — цикломатика в норме; инцидент версий задокументирован (common v0.70.1 + client_golang v1.12.1: явный `NewTextParser(LegacyValidation)`, `NewConstHistogram(map)`).

### 6. Текущее состояние
- Commits: `39e4518` (AUD-34) + `ca04de1` (кавычки); **не запушено 12 коммитов**
- go-kilg синхронизирован; ваши правки сохранены (VISION в README, комментарии videoask, `OLLAMA_TIMEOUT=10m`, Makefile); собран `bin/videoask-kilg-darwin-amd64` (под ваше именование из комментария)
- Сервисы работают с novo кодом; хотите метрики llama.cpp самого litellm — добавьте второй target: `litellm|http://fast.llm.net:8090/metrics|<ключ>` (мульти-target на провайдера поддерживается)

### 7. Итоговый статус: **SUCCESS**
---
примеры проверены живьём (21.12.2026), добавлены в README (коммит `a998098`, go-kilg синхронизирован).

## 1. Через gateway — агрегированные метрики с меткой `provider` (основной путь AUD-34)

```bash
# все метрики: KILG + провайдеры
curl -sS http://127.0.0.1:18080/metrics

# только метрики провайдеров
curl -sS http://127.0.0.1:18080/metrics | grep -E '^llamacpp:|^nvidia_gpu'

# только heavy (llama.cpp)
curl -sS http://127.0.0.1:18080/metrics | grep 'provider="heavy"'

# только litellm (нагрузка GPU, энергия, стоимость)
curl -sS http://127.0.0.1:18080/metrics | grep 'provider="litellm"'

# здоровье скрапера: up / ошибки / время последнего снимка
curl -sS http://127.0.0.1:18080/metrics | grep '^provider_metrics'
```

## 2. Метрики worker'а (очередь, генерация, лаг, токены) — отдельный endpoint

```bash
curl -sS http://127.0.0.1:18081/metrics | grep -E '^llm_|^kafka_'
```

## 4. Опционально: llama.cpp самого litellm тоже на gateway `/metrics`

Сейчас в `PROVIDER_METRICS_TARGETS` litellm отдаёт только GPU-экспортер. Чтобы попасть на нагрузку его llama.cpp, добавьте третьей записью в `.env` и перезапустите `make start`:

```bash
PROVIDER_METRICS_TARGETS="|||"

Появятся метрики `llamacpp:*{provider="litellm"}` — они не конфликтуют с heavy-овскими (теги `provider` разные).

## 5. Что снимать для дашбордов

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

Живой снимок сейчас: `provider_metrics_up=1` для обоих провайдеров, 21 метрика `llamacpp:*{provider="heavy"}`, 11 `nvidia_gpu_*{provider="litellm"}` (включая энергию и стоимость в RUB). Примеры закреплены в разделе «Observability: метрики» README. Если хотите — добавлю litellm llama.cpp в `.env` прямо сейчас.
---

## Отчёт: AUD-35 — авторизация `/metrics`, targets llama.cpp, аудит провайдерских токенов

### 1. Ответ на вопрос «почему не отображались метрики llama.cpp litellm»

В `PROVIDER_METRICS_TARGETS` для litellm была **одна** запись — GPU-экспортер `:9400`. Запись llama.cpp `:8090/metrics` отсутствовала (я упоминал её как опцию). Добавил третьей записью — теперь на gateway `/metrics` **15 метрик `llamacpp:*{provider="litellm"}`** (живая проверка).

**Про heavy**: на `https://deep.llm.net/metrics` только `llamacpp:*` — **0 метрик `nvidia_gpu_*`**, т.е. GPU-экспортера на хосте heavy нет. По вашему решению пока ограничиваемся llama.cpp-метриками heavy; когда поднимете экспортер — добавится второй записью target.

### 2. Выполненные задачи

- **`/metrics` под токеном**: middleware `withAuth` (AUD-16) уже существовал, но `/metrics` числился публичным — исключён из `isPublicEndpoint`. При `API_KEYS` метрики требуют `Authorization: Bearer <token>`; пустой `API_KEYS` = auth выключен (обратная совместимость). `/health`, `/ready`, `/v1/health` и worker `:18081` — открытые (наши решения из вопросов).
- **Утечка ключей — найдена и закрыта**: `ParseTargets` в warning'ах печатал запись целиком, **вместе с apiKey** → добавлен `maskEntry` (`provider|url|***`). Аудит логов providers/api — других утечек нет; метки `/metrics` содержат только `provider`+`url`.
- **Токен включён**: `API_KEYS=mp123` в go-kilg `.env` (конвенция videoask/скриптов/README — всё уже шлёт `mp123`, ничего не сломается).
- Swagger: заметка о токене + `@Security BearerAuth`; README: токен-заметка + `bearer_token` для Prometheus; example.env: `API_KEYS` + комментарий про несколько endpoints одного провайдера.
- **AUD-36 зарегистрирован** (PLAN + ROADMAP): провайдерские секреты вне env — эскиз `secrets.env` (gitignored) + `SECRETS_FILE`, переезд `OPENAI_KEY`/`LITELLM_API_KEY`/`PROVIDER_METRICS_TARGETS`.

### 3. Тестирование
- Новые/обновлённые: `TestAuthProtectsMetrics` (401 без токена / 200 с / 200 без keys), `TestAuthPublicEndpoints` (без /metrics), `TestParseTargetsWarningsMaskKey`
- Полный прогон **15/15**, race 2/2, vet 0, **lint 102 (baseline)**
- Живая проверка: `/metrics` без токена → **401** (JSON-ошибка), с `Bearer mp123` → **200**; `/health` без токена → **200**; `llamacpp:*{provider="litellm"}` — 15 метрик; **клю`mp123` в gateway.log и worker.log — 0 вхождений**

### 4. Безопасность
Провайдерские ключи: только server-side (исходящие запросы + скрейп), не в логах, не в ответах, не в метках. Клиентский токен — единственный секрет на входе. Warning'и парсинга targetsmasked.

### 5. Совместимость
`API_KEYS` пустой → прежнее поведение полностью. Worker-контракты не тронуты. Формат `API_KEYS` (через запятую, несколько токенов) сохраняется.

### 6. Рефакторинг
`maskEntry` — чистая функция + тест; `isPublicEndpoint` с комментарием-обоснованием.

### 7. Текущее состояние
- Commits: `d8474ae` (AUD-35); **не запушено 13 коммитов** (`git -C /Users/support/go/kilg push origin master`)
- go-kilg синхронизирован, ваши правки сохранены; сервисы перезапущены с `API_KEYS=mp123`
- Prometheus scrape_config теперь требует: `bearer_token: mp123` (или `authorization`)

### 8. Итоговый статус: **SUCCESS**
