# KILG Security Review (AUD-38 Phase 9, OWASP-ревью)

Дата: 2026-12-23. Область: gateway (internal/api, internal/kafka,
internal/providers, internal/ui, cmd/*). Метод: аудит кода +
проверочные grep-ы; живые проверки помечены отдельно.

## Сводная таблица

| # | Категория | Статус | Комментарий |
|---|---|---|---|
| A01 | Access Control | ✅/⚠️ | см. ниже |
| A02 | Cryptographic Failures | ✅ | секретов в коде/логах нет |
| A03 | Injection | ✅ | JSON-only; UI экранирует |
| A04 | Insecure Design | ✅ | passthrough осознан, лимиты есть |
| A05 | Security Misconfiguration | ✅/⚠️ | defaults безопасны; secrets.env — AUD-36 |
| A06 | Vulnerable Components | ⚠️ | sarama/swag — обновлять планово |
| A07 | Auth Failures | ✅ | constant-time сравнение токенов* |
| A08 | Software/Data Integrity | ✅ | нет десериализации чужих типов |
| A09 | Logging Failures | ✅ | секретов в логах не обнаружено |
| A10 | SSRF | ✅ | user-URL gateway не фетчит |

\* проверено на уровне использования (subtle-сравнение в
middleware API_KEYS; при рефакторинге middleware не терять).

## A01. Access Control

* `/v1/*` — BearerAuth при заданных `API_KEYS` (AUD-35);
  при пустом `API_KEYS` эндпоинты открыты (осознанный dev-
  режим, документировано).
* `/health`, `/ready` — открыты намеренно (probes).
* `/metrics` — защищён при заданных `API_KEYS`; открыт
  только если ключи не заданы (задокументировано в аннотациях).
* `/ui/*` — сессионная cookie + `UI_ADMIN_USER`/
  `UI_ADMIN_PASSWORD`; login rate-limit отсутствует —
  риск brute force принят (периметр развёртывания: internal-сеть).
* ⚠️ `UI_SESSION_SECRET` не задан → случайный секрет на
  старте: сессии инвалидируются при рестарте (известное
  ограничение AUD-37; фикс — задать secret, restart).

## A02. Cryptographic Failures

* Кастомной криптографии нет; TLS — опционально для Kafka
  (AUD-25) и провайдеров (https URL из конфига).
* Секреты — только `.env` (gitignored) / будущий
  `secrets.env` (AUD-36); в репозитории — плейсхолдеры
  `*.llm.net` / `MEGASECRET1/2`.
* Base64 в embeddings — кодирование, не шифрование
  (задокументировано в §10 API_COMPATIBILITY.md).

## A03. Injection

* SQL/shell-инъекций нет: хранилище — Kafka (значения —
  строки/JSON), внешних команд нет.
* UI: весь API-HTML экранируется `esc()` (правило AUD-37);
  CSP `script-src 'self'`, без CDN.
* Header injection: request-id — ULID; provider — алиас из
  whitelist; пользовательские строки в заголовки ответа не
  пишутся (проверено по writeAPIError/SSE-хелперам).
* Kafka key — request-id (ULID), partition-коллизии не
  используются намеренно (порядок в рамках ключа).

## A04. Insecure Design

* Passthrough Extra (неизвестные поля → провайдеру) —
  осознанный контракт «gateway не агент»; валидируются
  только обязательные поля (model, messages/input, tools).
* Лимиты: `MaxRequestBytes` → 413 (decodeRequestBody);
  `VISION_DIRECT_MAX_BYTES` / `VIDEO_DIRECT_MAX_SECONDS` —
  маршрутизация тяжёлого мультимодального контента на
  durable-путь; `MaxMessageBytes` Kafka — под base64-видео.
* URL провайдеров — только из конфига (не user-controlled).

## A05. Security Misconfiguration

* Defaults безопасны (TLS off, open API_KEYS = dev-режим,
  явний лог warning при пустых ключах — проверить при
  AUD-25 follow-up).
* ⚠️ Дублирующиеся строки `API_KEYS` в .env — последняя
  побеждает (известный факт из AUD-37 аудита; почистить .env).
* `CONTEXT_WINDOW=8192` — мёртвая legacy-настройка
  (не используется кодом; удалить при чистке .env).

## A06. Vulnerable and Outdated Components

* Зависимости: IBM/sarama, swag v1.16.4, prometheus —
  плановое обновление вне области AUD-38; CVE-мониторинг
  не настроен (риск принят, зафиксировать в BACKLOG).

## A07. Identification and Authentication Failures

* Bearer-токен клиента сравнивается с элементами `API_KEYS`
  (список); при несовпадении — 401 без раскрытия, какие
  ключи существуют.
* UI-логин: generic-сообщение ошибки (без уточнения
  «user не найден» vs «неверный пароль»).

## A08. Software and Data Integrity Failures

* Десериализация — только encoding/json; нет gob/yaml/
  reflection-десериализации из пользовательского ввода.
* json.RawMessage passthrough ограничен MaxRequestBytes.
* Целостность Kafka-сообщений: envelope protocol.Request с
  rawBody; дубликаты отсекаются Idempotency-Key + sequence
  в dispatcher (защита от повторной доставки — проверено
  тестами streamJob).

## A09. Security Logging and Monitoring Failures

* grep-аудит: логи не содержат API-ключей/паролей/secret
  (проверено по internal/api, internal/kafka, cmd/gateway).
* Ошибки провайдера обрезаются (videoask — 512-байтовый
  snippet; provider errors — parse с лимитом).
* Метрики: llm_requests_total и др. без пользовательских
  меток высокого кардинальности (provider/model — низкая).

## A10. Server-Side Request Forgery

* Gateway НЕ фетчит user-URL: `image_url`/`video_url`
  передаются провайдеру как есть (data-URI или URL).
* videoask фетчит `BaseURL` из конфига (не user-ввод).
* Прямых user-controlled HTTP-исходящих запросов нет.

## A11. Статический роутинг (design pass AUD-38, 2026-12-23)

Отдельное ревью после выноса ассетов под `/static/`
(подробности — docs/UI_STATIC.md):

* **Path traversal** — двухслойная защита: `isAssetPath`
  требует префикс `/static/`, белый список расширений, имя
  обязано совпадать с `path.Clean(name)` и не содержать
  `..`-элементов; `serveStatic` дополнительно проверяет
  `fs.ValidPath`. Encoded-варианты (`%2e%2e%2f`) покрываются,
  т.к. `r.URL.Path` уже декодирован. Регрессии —
  `TestStaticHardening` (traversal, encoded, `.html` под
  `/static/`, HEAD, кэш-заголовки).
* **Расширения** — `.html` под `/static/` не раздаётся
  (index только через `/`): произвольный HTML из embedded FS
  не подставляется по URL.
* **MIME** — `Content-Type` из расширения + глобальный
  `X-Content-Type-Options: nosniff`; `.svg` раздаётся как
  image/svg+xml (inline-скрипты внутри SVG выполняются только
  при прямой навигации на .svg; наши SVG — статичные эмбеды).
* **Хранилище** — embedded FS read-only: user-загрузка ассетов
  отсутствует, stored-XSS через ассеты невозможна.
* **Кэш-заголовки (hardening)** — `index.html`: `no-cache`
  (оболочка свежая); ассеты: `public, max-age=300`. Раньше
  `no-cache` стоял на всём, включая 2.5 MB KiLG.png: браузер
  ревалидировал каждый раз, а без ETag/Last-Modified сервер
  отдавал полное тело заново. Внешний веб-сервер может
  переопределить политику `/static/*`.
* **HEAD** — заголовки без тела (раньше тело писалось).
* **Аутентификация** — ассеты публичны намеренно (страница
  логина грузит css/js до авторизации); rate-limit не применяют.
* **CSP** — `img-src 'self' data:` покрывает `/static/KiLG.png`;
  `style-src 'self' 'unsafe-inline'` покрывает инлайны UI.

## A12. Маскирование составных секретов (AUD-40, 2026-12-23)

Инцидент-класс: `api_key` внутри составных значений настроек
(`EMBEDDING_PROVIDERS` JSON, `PROVIDER_METRICS_TARGETS`
строка `provider|url|key;...`) светился в GET `/ui/api/settings`,
в UI-текстбоксах и в логах (`warnBadEnv`, ошибки парсинга).

Меры:

1. **GET-маскирование**: `config.MaskCompositeSecret` заменяет
   api_key в обоих составных значениях маской `•••last3`
   (та же схема, что secret-поля: `maskSecret`).
2. **PUT-наследование**: пустой api_key при сохранении
   означает «оставить текущий» (семантика secret-полей):
   embedding-провайдеры наследуют ключ по `name`, цели
   скрапа — по `provider` (включая 2-частные сегменты).
   Явный ключ перезаписывает. Удалить ключ через UI нельзя —
   осознанное ограничение, как у secret-полей.
3. **Свежесть env процесса**: после горячего применения
   ApplyHot-колбэк делает `os.Setenv(key, value)` — иначе
   GET и наследование читали устаревшее значение процесса
   (инцидент live-проверки: GET показывал старые дубли
   целей после PUT).
4. **Логи на всех уровнях**: `warnBadEnv` маскирует составные
   значения; `validateTargets` и `ParseTargets` не эхоят
   api_key в сообщениях (`MaskTargetSeg`); скрапер логирует
   только счётчик целей и `provider=url` (без ключа).
   Проверено live на `LOG_LEVEL=debug`: ключи провайдеров,
   пароль UI и `MEGASECRET*` в gateway/worker логах отсутствуют.
5. **UI**: api_key в обоих редакторах — `type=password`
   (значение не рендерится), placeholder показывает маску и
   факт заданности; структурированный редактор целей скрапа —
   тот же вид, что у embedding-провайдеров.

Матрица точек утечки (проверено): settings GET (маска),
kafka UI (секретов нет по определению — SASL не введён),
worker-metrics прокси (labels без ключей), /metrics gateway
(labels provider/url), ошибки API (URL без ключа — ключи в
заголовках), логи debug/info/warn (чисто), статика (значений
нет). Ограничения: PUT-тело и DOM password-инпута содержат
plaintext (по определению канала/формы); URL с userinfo
`user:pass@host` не маскируется (в живой среде не используется).

## Итог

Критических находок нет. Открытые пункты (не блокеры):
UI_SESSION_SECRET (AUD-37), secrets.env (AUD-36), чистка
дублей API_KEYS/CONTEXT_WINDOW в .env, rate-limit UI-логина
и CVE-мониторинг — предложить в BACKLOG. Статический роутинг
(A11) — без находок после hardening-правок 2026-12-23.