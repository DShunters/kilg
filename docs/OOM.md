## Отчёт: аудит кода на утечки памяти (коммит `36b8e13`)

### Найдено и исправлено

**1. `jobs.MemoryStore` — подтверждённая утечка (главная находка)**
- `Forget(id)` не вызывался **нигде** ни в production-коде → каждый запрос добавлял `Job` с полями `Content`/`Reasoning` (могут быть сотнями КБ) в map и slice `order` — **рост неограниченно** до OOM на долгоживущем шлюзе. UI при этом каждые 10с делал полную копию всех задач через `List()`.
- **Фикс**: `NewMemoryStore(maxJobs)`; при превышении лимита вытесняются **старейшие терминальные** задачи (completed/failed/cancelled), `queued/running` не вытесняются никогда (корректность важнее памяти). Конфиг `JOBS_MAX_STORED` (дефолт **1000**, 0 = без лимита). Архитектурно корректно: Kafka — источник истины, store — быстрый вид, восстановимый реплеем `llm.events`.

**2. `http.Server` без `IdleTimeout` (gateway + worker)**
- Idle keep-alive соединения не реклились сервером никогда. Добавлен `IdleTimeout: 90s`; `WriteTimeout` сознательно не ставим (SSE-стримы живут долго).

### Проверено — утечек нет (доказательно)

| Компонент | Вердикт |
|---|---|
| `streaming.Dispatcher` | `defer Unregister` во всех трёх путях (chat.go:234/655, chat_json.go:175) ✓ |
| Метрики (observability + providermetrics) | все label-наборы фиксированы: `provider/status/type/topic/partition` — кардинальность ограничена конфигом, ни request-id, ни model-лейблов ✓ |
| `idem`-кэш (AUD-09) | lazy-sweep всех просроченных на каждом `set`, дефолт TTL 24ч ✓ |
| worker / kafka producer | накопительного состояния нет (grep по map/append) ✓ |
| `internal/ui` | stateless (HMAC-токены), workerClient с пулом ✓ |
| Frontend | все `window`-listener'ы одноразовые (renderShell/initTheme/initRouter вызываются_once на загрузку); `refreshTimer` чистится в `startRefreshLoop` + `pagehide`; буферы capped (throughput 720 точек, RateTracker — фикс. набор метрик); `api.ts` таймауты с `clearTimeout`, abort-листенеры `{once:true}` ✓ |

### Тесты (новые)
- **`TestNoGoroutineLeakUnderLoad`**: 200 конкурентных streaming-запросов через полный handler-стек → goroutines возвращаются к baseline (±10), под `-race` ✓
- **`TestMemoryStoreEviction`** / **`TestMemoryStoreUnlimited`**: лимит соблюдается, активные живут, старейшие терминальные вытесняются; 0 = без лимита (BC) ✓
- Прогон: **16/16 пакетов**, race 2/2, lint **98** (baseline), go-kilg синхронизирован и перезапущен (jobs/worker-metrics/ready — 200).

### Замечания (не утечки, но к сведению)
1. `IDEMPOTENCY_TTL=0` отключает истечение idem-записей → карта может расти при активном использовании ключей. Дефолт 24ч — безопасно.
2. В рабочем дереве остались **неотслеживаемые бэкапы** `internal/worker/worker.go_bk` и `internal/kafka/producer.go_bk` — мёртвый код вне git; можно удалить (скажи — уберу).
3. Когда будем добавлять SSE-drawer на Jobs — для `EventSource` понадобится явный `close()` (сейчас EventSource во фронтенде нет).

**Итоговый статус: SUCCESS** — одна реальная утечка найдена и устранена с тестами, остальной код аудит подтвердил чистым.
