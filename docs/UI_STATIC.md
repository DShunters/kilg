# KILG UI: статика, баннер и логотип (AUD-38 design pass)

Дата: 2026-12-23. Область: admin UI (`/#/dashboard` и другие
SPA-роуты), статические ассеты и их раздача.

## 1. Схема размещения и раздачи статики

```
frontend/src/                  ← ИСТОЧНИК (правим здесь)
  index.html                   SPA-оболочка
  styles.css                   стили
  KiLG.png                     основной баннер сайта
  *.ts                         модули (tsc эмитит .js)
        │
        │  make frontend  (tsc + copy-assets.mjs)
        ▼
internal/ui/static/            ← СБОРОЧНЫЙ КАТАЛОГ (в git)
        │
        │  go:embed all:static (internal/ui/embed.go)
        ▼
binary gateway                 ← раздаётся из embedded FS
```

* Правило: **исходник — `frontend/src/`**, каталог
  `internal/ui/static/` — результат сборки (`make frontend`).
  Правки напрямую в `static/` теряются при следующем
  `make frontend` (копируются только `index.html`,
  `styles.css`, `KiLG.png` — см. `frontend/copy-assets.mjs`).
* Новый статический ассет: положить в `frontend/src/`, добавить
  имя в список `copy-assets.mjs`, убедиться, что расширение в
  белом списке `isAssetPath` (internal/ui/ui.go).

## 2. Раздача: префикс /static/

* Все ассеты раздаются **под префиксом `/static/`**:
  `GET /static/styles.css`, `GET /static/KiLG.png`,
  `GET /static/main.js`, `GET /static/pages/*.js`.
* Корень для ассетов **не используется намеренно**: `/styles.css`
  и `/KiLG.png` делегируются API gateway (не 404 из UI).
  Исключение — SPA-оболочка: `GET /` отдаёт `index.html`.
* Мотив (решение владельца 2026-12-23): гибкая настройка внешнего
  веб-сервера — весь `/static/*` можно вынести за nginx-кэш/CDN
  или раздавать с диска, не трогая `/ui/api/*` и SPA-роуты.
* Белый список расширений (`isAssetPath`): `.js .css .svg .png
  .ico .map .woff2`. `.html` под `/static/` не раздаётся —
  `index.html` только через `/`.
* Защита: строгий контракт имени (должно совпадать с
  `path.Clean`, без `..`-элементов) + `fs.ValidPath` в
  `serveStatic` — двухслойная защита от path traversal
  (включая encoded `%2e%2e%2f`); регрессии — `TestStaticHardening`.
* Кэш-политика (`serveStatic`): `index.html` — `no-cache`
  (оболочка всегда свежая); ассеты — `public, max-age=300`
  (внешний веб-сервер может переопределить своей политикой).
  HEAD отдаёт заголовки без тела.
* CSP: `img-src 'self' data:` покрывает `/static/KiLG.png`;
  `X-Content-Type-Options: nosniff` против MIME-sniffing.

## 3. Где размещать основной баннер сайта (KiLG.png)

* **Источник истины: `frontend/src/KiLG.png`** (копия в
  `internal/ui/static/KiLG.png` создаётся сборкой и держится в
  git для `go build` без Node).
* Раздаётся как `GET /static/KiLG.png`; используется фоном
  hero-блока дашборда: `.hero` в `styles.css` — трёхслойный
  фон (scrim-градиент → `url("/static/KiLG.png") center/cover` →
  градиент темы fallback).
* Светлая тема: поверх картинки кладётся светлая «дымка»
  (`:root[data-theme="light"] .hero`) — контраст с светлым UI
  сглажен, само изображение не изменяется.
* Reduced motion (галочка в настройках UI): анимация
  «интерференции русла» (`.hero::after`, `@keyframes
  riverInterference`) отключается (`display: none`), фон
  остаётся статичным.
* **Как заменить баннер**: положить новый файл на путь
  `frontend/src/KiLG.png` (сохранить имя или поправить ссылку в
  `styles.css`), выполнить `make frontend`, пересобрать
  бинарник и перезапустить. Требования к файлу: широкий
  баннер (соотношение ~3:1, текущий 3152×1004), тёмная
  палитра (текст hero светлый в dark-теме); текущий файл 2.5 MB
  — рекомендуется оптимизировать (resize ≤1600px по ширине /
  webp) — hero рендерится ~1200px.
* Размер и позиция задаются в `styles.css` (`.hero`:
  `background-size: cover`, `background-position: center`).

## 4. Где размещается логотип и как его заменить

Логотип — inline-SVG «волна реки», дублируется в трёх местах
(единого источника пока нет):

1. **Favicon**: `frontend/src/index.html` (копия
   `internal/ui/static/index.html`), строка `<link rel="icon"
   href="data:image/svg+xml,...">` — data-URI SVG, stroke
   `#168DE0`. Замена: заменить data-URI на новый SVG или на
   файл (`href="/static/logo.png"` — `.png`/`.ico` уже в белом
   списке `isAssetPath`).
2. **Бренд в сайдбаре**: `frontend/src/main.ts` (копия
   `internal/ui/static/main.js`), разметка `.brand .logo` —
   inline-SVG 22px (белая волна) + `.brand-text` (h1 «KILG»,
   small «LLM Gateway»). Замена: заменить SVG-путь или
   inline-SVG на `<img src="/static/logo.svg" alt="KILG">`.
3. **Логин-карточка**: там же `main.ts`, разметка
   `.login-card .logo` — inline-SVG 46px (белая волна).

Размеры в CSS: `.logo` и `.logo svg` (styles.css),
`.login-card .logo` (styles.css). Hero дашборда — текстовый
(h2 «KILG»), изображения-логотипа не содержит (фон — KiLG.png).

**Рекомендация** (не выполнена, требует решения владельца):
вынести логотип в единый ассет `frontend/src/logo.svg` и
ссылаться из трёх мест через `<img>`/`href="/static/logo.svg"`,
устранив тройное дублирование SVG.

## 5. Проверено (живой сервис, 2026-12-23)

* `GET /static/KiLG.png` → 200 image/png, `Cache-Control:
  public, max-age=300`; `GET /` → `Cache-Control: no-cache`;
* `GET /styles.css`, `GET /KiLG.png` → делегация API (не UI);
* `GET /static/index.html`, traversal- и encoded-варианты →
  делегация API;
* `HEAD /static/KiLG.png` → 200 без тела;
* юнит-тесты: `TestStaticPrefixContract`, `TestStaticHardening`
  (internal/ui/ui_test.go); 16/16 Go-пакетов, lint baseline.