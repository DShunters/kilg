# Перезапуск gateway и worker из UI (AUD-41)

Документ описывает механизм бесшовного перезапуска обоих
компонентов из UI-настроек: кнопки, подтверждение, drain,
порядок закрытия соединений и гарантии отсутствия утечек пулов
и ошибок при перезапуске любого из компонентов.

## 1. Точки входа

| Элемент UI | Endpoint | Действие |
|---|---|---|
| Кнопка «Перезапуск gateway» (рядом с «Сохранить в .env») и кнопка в баннере «Требуется перезапуск gateway» | `POST /ui/api/restart` | gateway: drain + `syscall.Exec` себя же |
| Кнопка «Перезапуск worker» | `POST /ui/api/restart/worker` | gateway проксирует в `POST /admin/restart` worker'а |
| (поллинг восстановления) | `GET /ui/api/worker/health` | proxy worker `/health` |
| (поллинг gateway) | `GET /ui/api/session` | 503 `restarting` — ждём; 200 — reload страницы |

Все endpoint'ы — session-only (UI-сессия), повторный вызов
во время перезапуска получает **409** (атомарные флаги
`restarting` / `workerRestarting`), недоступный worker — **502**
с сбросом флага (повтор возможен).

Перед любым перезапуском UI показывает модальное подтверждение
(«Отмена» / «Перезапустить») с описанием последствий.

## 2. Схема перезапуска gateway

```mermaid
sequenceDiagram
    participant U as UI (браузер)
    participant G as gateway HTTP
    participant K as Kafka
    participant X as syscall.Exec

    U->>G: POST /ui/api/restart (сессия)
    G->>G: CAS restarting=true
    G->>G: SetDraining(true) — новые запросы 503 restarting
    G-->>U: 200 {restarting:true}
    G->>G: restartCh <- struct{}{} (будит main)
    Note over G: main: case <-restartCh
    G->>G: stop() — ctx cancel (consumer, скрапер, lag)
    G->>G: httpServer.Shutdown(30s): listener закрыт,<br/>idle-соединения закрыты,<br/>активные запросы дорабатываются (drain)
    G->>K: <-consumerDone (consumer.Close коммитит offsets)
    G->>K: producer.Close() (flush + close connections)
    G->>X: syscall.Exec(exe, os.Args, os.Environ())
    Note over X: образ процесса заменён; PID и fd лога<br/>наследуются; env процесса актуален
    U->>G: поллинг GET /ui/api/session
    G-->>U: 200 (новый процесс) → reload страницы
```

Порядок гарантий:

1. **Ответ 200 уходит до drain'а** — handler отвечает, затем
   main выполняет остановку;
2. **Новые запросы не принимаются**: listener закрыт внутри
   `Shutdown`; запросы на уже открытых keep-alive-соединениях
   в окно drain'а получают 503 `{"code":"restarting"}`;
3. **Активные запросы дорабатываются** до 30s (тот же лимит,
   что и у SIGTERM); SSE-стримы обрываются на этом лимите —
   клиент переподключается уже к новому процессу;
4. **Kafka закрывается корректно**: consumer коммитит offsets
   (`consumerDone`), producer flush'ит и закрывает соединения;
5. **Exec наследует** fd лога (append в тот же файл) и env
   процесса — поэтому `handleSettingsPut` синхронизирует
   `os.Setenv` для всех сохранённых ключей: restart-required
   ключи (например `OPENAI_KEY`) попадают в новый процесс.

## 3. Схема перезапуска worker

```mermaid
sequenceDiagram
    participant U as UI
    participant G as gateway
    participant W as worker HTTP
    participant K as Kafka
    participant X as syscall.Exec

    U->>G: POST /ui/api/restart/worker
    G->>W: POST /admin/restart (proxy, сессия gateway)
    W->>W: CAS restarting=true
    W-->>G: 200 {restarting:true, component:worker}
    G-->>U: 200 {component:worker}
    W->>W: restartCh <- struct{}{} (будит main)
    W->>K: stop() → w.Run возвращает:<br/>consumer докоммитил offsets,<br/>активные задачи доработаны
    W->>W: httpServer.Shutdown(30s) (drain)
    W->>W: lagExp.Close()
    W->>K: producer.Close() (flush + close)
    W->>X: syscall.Exec(exe, os.Args, os.Environ())
    U->>G: поллинг GET /ui/api/worker/health
    G->>W: GET /health (proxy)
    W-->>U: 200 ok → статус «worker перезапущен»
```

Во время перезапуска worker'а gateway **продолжает работать**:
новые запросы копятся в Kafka и разбираются новым процессом
worker'а (consumer group `heavy-llm-worker` распределяет
partitions; offset'ы закоммичены — задач не теряем).

## 4. Состояния компонента

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> Draining: restart-сигнал / SIGTERM
    note right of Draining: listener закрыт;<br/>новые запросы 503 restarting;<br/>активные дорабатываются ≤30s
    Draining --> Stopping: drain завершён
    note right of Stopping: consumer → producer →<br/>lagExp закрыты;<br/>пулы соединений свободны
    Stopping --> Running: syscall.Exec (UID тот же, PID тот же)
    Stopping --> [*]: без перезапуска (SIGTERM)
```

## 5. Пулы соединений и утечки

- `http.Server.Shutdown` закрывает все idle keep-alive
  соединения; активные — по завершении handler'ов;
- sarama `producer.Close()` / `consumer.Close()` закрывают
  соединения с брокерами и goroutine'ы sarama (flush перед
  закрытием);
- глобальный `http.Client` (embeddings/openai) живёт в пуле
  transport'а: при Exec процессы заменяются, дескрипторы
  закрывает ядро ОС — утечек между образами нет;
- goroutine фоновых циклов (event consumer, provider-metrics
  скрапер, lag exporter, heartbeat worker'а) завершаются по
  ctx cancel до Exec; `sync.Once` в `gracefulStop` исключает
  двойное закрытие при гонке SIGTERM/restart;
- idempotency-кэш и snapshot провайдер-метрик очищаются по
  TTL/списку целей (AUD-40), поэтому повторные перезапуски не
  накапливают состояние.

## 6. Ошибочные ветки

| Ситуация | Поведение |
|---|---|
| Повторный клик во время перезапуска | 409 «already restarting» |
| Worker недоступен при proxy | 502 «worker unreachable», флаг сброшен |
| `os.Executable()`/`syscall.Exec` ошибка | лог `restart: exec`, процесс завершается обычным образом (fallback) |
| Gateway не поднялся за ~120s поллинга | статус «gateway не отвечает — проверьте лог» |
| SIGTERM во время drain'а | `gracefulStop` через `sync.Once` — один раз |

## 7. Проверено

- Юнит-тесты: `internal/ui/restart_test.go` (endpoint'ы, 409,
  502, proxy health, `os.Setenv`-синхронизация),
  `internal/api/restart_drain_test.go` (503 restarting);
- live: gateway перезапускается с тем же PID (Exec), worker —
  новый PID; настройки restart-required ключей применяются
  после перезапуска; UI-страница перезагружается после
  восстановления gateway.