## Отчёт: страница Metrics (Grafana-style) + продолжение аудита утечек (коммит `bed030b`)

### 1. Страница `/#/metrics` — реализовано

**Поиск (Grafana-style):**
- typeahead по именам семейств: вводите часть имени (`llamacpp`, `gpu`, `kafka`…) — дропдаун с совпадениями, типом (counter/gauge/histogram) и числом серий; Enter = первое совпадение; кап 50 результатов.

**Построение графика:**
- выбор семейства → чек-лист серий (комбинации меток, напр. `provider="heavy"`) с мультивыбором и кнопками «все/снять» — ваш кейс «только heavy» = снять галки с остальных;
- график: мульти-серии на canvas с легендой и цветными линиями; режимы **Raw / Rate/s** (Rate — по двум снимкам, точки появляются со второго снимка; при переключении накопление перезапускается — Raw и Rate не смешиваются);
- опрос `/metrics` каждые 5с; точки накапливаются **с момента открытия** — исторической series-БД у бэкенда нет, это честно написано под графиком;
- Unavailable не подменяется нулём: серии без данных помечаются в примечании.

**Проверено:** tsc strict без ошибок, 16/16 Go-пакетов, lint 98 (baseline), go-kilg синхронизирован и перезапущен (`metrics.js` → 200, 54 строки метрик).

### 2. Параллельный аудит утечек — допроверены оставшиеся зоны

| Зона | Вердикт |
|---|---|
| `cmd/worker/main.go` | один служебный goroutine + consumer loop; накопительных map/ticker нет ✓ |
| `internal/api/replay.go` (Last-Event-ID) | stateless-функции, чтение из Kafka на demand ✓ |
| `internal/kafka/producer.go` | `Publish` синхронный через sarama-канал (свой input channel, flush в `Close`); per-message состояния нет ✓ |
| `internal/streaming/sse.go` | `append` — локальная переменная на событие ✓ |
| **Новая страница Metrics** — спроектирована без утечек: | |
| — буфер точек | capped **2000 на серию** (FIFO shift) |
| — `seriesStore` | ≤ **200 ключей** (FIFO-вытеснение старых) |
| — таймер опроса 5s | **самоочистка**: если DOM страницы исчез (навигция) — clearInterval; повторный вход — перезапуск |
| — наложения опросов | флаг `sampling` (медленный ответ не копит горутин/промосов) |
| — RateTracker | ключи = только выбранные пользователем серии (bounded) |
| — слушатели | только на элементах страницы (GC при перерисовке), window-listener'ов нет |

Итог аудита за два прохода: **1 утечка найдена и исправлена** (MemoryStore, коммит `36b8e13`), все остальные зоны подтверждены чистыми — Go-бэкенд, фронтенд и новая страница Metrics.

### 3. По вашим данным (к сведению)
- `provider_metrics_up{provider="heavy",url="…:9400"} 0` при 47 ошибках — GPU-экспортер heavy **снова intermittently отваливается** (в прошлую проверку был up=1). UI это покажет: красный бейдж на Providers + оповещения. Если не пройдёт — увеличьте `PROVIDER_METRICS_TIMEOUT` в `.env`.
- litellm переехал на `10.0.2.254:8081/9400` — оба up=1, GPU «NVIDIA Graphics Device» 64GB, память 53750/65536 MiB (82%  warn-порога 85%).

**Итоговый статус: SUCCESS.** Осталось по AUD-37: Traffic Flow, Kafka, Events-страницы и vitest-тесты фронтенда. 


## Итоговый отчёт: AUD-37 завершён (коммиты `57a99fa`, `2eb8fb7`, `c97ef81`)

### 1. Traffic Flow ✅ (`#/traffic`)
SVG-схема **Clients → KILG → Direct / Kafka→Worker → Providers** с реальными значениями на узлах и рёбрах: terminal outcomes, heavy-ветка (`kafka_publish_total{llm.requests}`), direct-ветка (аппроксимация total−heavy — **помечено в UI**, т.к. split не метрируется напрямую), active gauge, очередь P50/P95, SSE-счётчики (disconnects/reconnects/replayed), consumer lag из worker-proxy, бар-пропорции провайдеров с переходом на Providers.

### 2. Kafka ✅ (`#/kafka`)
Публикации gateway по всем 5 топикам (успех/ошибки/статус), consumer lag **по партициям** из worker-metrics с порогами подсветки (100/1000), честный блок «Ограничения источника»: broker-admin API нет — конфигурация топиков, группы consumer'ов, log size = Unavailable. При недоступности worker'а — баннер и gateway-only вид.

### 3. Events ✅ (`#/events`)
Per-job SSE-поток (глобального event-bus у бэкенда нет — честно указано): выбор задачи из списка, живой журнал (capped 500, FIFO, автоскролл только если у низа), статусы **live / переподключение / поток завершён**. Терминальная последовательность (completed/failed/cancelled + `[DONE]`) закрывает EventSource — иначе браузер бы переподключался к завершённой задаче бесконечно.

### 4. vitest ✅ — **41/41 тест, 4 файла**
Парсер Prometheus (counter/gauge/histogram/битые строки), parseLabels, labelsKey/matches/sumMetric/samplesOf, histogramQuantile, RateTracker (первый снимок null, delta/dt, reset-счётчика), пороги, esc/fmtNum/fmtDur/fmtAgo, settings с localStorage-моком. Цель `make test-frontend`.

### 5. Аудит утечек — нашёл **два реальных бага**
- **Баг парсера гистограмм (молча ломал дашборд!)**: `indexHistograms` деструктурировал `[suffix]` вместо `[suffix, field]` → ветки buckets/count были мёртвым кодом → `count` у базового семейства всегда `undefined` → `histogramQuantile` всегда null → **P50/P95/P99 на Dashboard молча показывали «—» с самой фазы 2**. Пойман именно vitest-тестами. Исправлено — квантили живые.
- **Тестовые JS просочились в `go:embed`-статику** → tsconfig exclude, битые файлы удалены.
- Новые страницы: Events — один активный EventSource, закрытие при смене задачи / `kilg:route-change` / `pagehide`; Traffic/Kafka — чистый рендер без таймеров и window-листенеров. Go-leak тест (200 конкурентных запросов, race) повторён — ok.

### Бонус
Портнул ваши правки Makefile из go-kilg в kilg (`c97ef81`): фикс пути видеоask в `build-linux` (был `bin/videoask`, стал `videoask-kilg-linux-amd64` — согласовано с build-mac) и help-text. Ваши правки README в go-kilg сохранены нетронутыми.

### Проверки
16/16 Go-пакетов · lint 98 (baseline) · vitest 41/41 · race · live: все 8 страниц 200, SSE `[DONE]`, worker-metrics 200 · go-kilg = kilg = `c97ef81`, сервис перезапущен.

**Осталось в AUD-37** (фаза 7, не запрашивалась): `frontend/README.md`, синхронизация статусов PLAN/ROADMAP. И напоминание: `git -C /Users/support/go/kilg push origin master` — накопилось ~25 неподнятых коммитов.
