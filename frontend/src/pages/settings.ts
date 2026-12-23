// settings.ts — пользовательские настройки UI (AUD-37, фаза 3).
// Только фронтенд-предпочтения (localStorage); бэкенд-конфигурацию
// не трогаем — authenticated API для её изменения не существует.

import { getSettings, saveSettings, type TimeRange } from "../store.js";
import { get, put, ApiError } from "../api.js";
import { esc } from "../dom.js";
import type {
  SettingsField,
  SettingsResponse,
  SettingsSaveResponse,
} from "../types.js";
import { getThemeMode, setThemeMode, type ThemeMode } from "../theme.js";
import { getReducedMotion, setReducedMotion } from "../theme.js";
import { renderCurrent } from "../router.js";

const REFRESH_OPTIONS: Array<{ v: number; label: string }> = [
  { v: 0, label: "выключено" },
  { v: 5, label: "5 секунд" },
  { v: 10, label: "10 секунд" },
  { v: 30, label: "30 секунд" },
  { v: 60, label: "60 секунд" },
];

const RANGE_OPTIONS: TimeRange[] = ["5m", "15m", "1h", "6h", "24h", "7d"];

/** Рендер страницы настроек. */
export function renderSettings(container: HTMLElement): void {
  const s = getSettings();
  const theme = getThemeMode();
  const motion = getReducedMotion();

  container.innerHTML =
    '<div class="hero"><h2>Settings</h2>' +
    '<div class="sub">Пользовательские настройки интерфейса (localStorage)</div></div>' +
    '<div class="grid" style="grid-template-columns:1fr 1fr;align-items:start">' +

    '<div class="card"><div class="card-head"><h3>Внешний вид</h3></div>' +
    field("Тема", themeSelect(theme)) +
    field("Плотность", densitySelect(s.density)) +
    field("Reduced motion", motionCheckbox(motion)) +
    "</div>" +

    '<div class="card"><div class="card-head"><h3>Обновление и графики</h3></div>' +
    field("Интервал автообновления", refreshSelect(s.refreshSec)) +
    field("Диапазон по умолчанию", rangeSelect(s.defaultRange)) +
    '<p class="muted small">Настройки хранятся в localStorage этого ' +
    "браузера и не влияют на конфигурацию gateway.</p></div>" +

    "</div>" +

    // Серверные настройки (.env) — AUD-37.
    '<div id="serverSettings" style="margin-top:14px">' +
    '<div class="state">Загрузка серверных настроек…</div></div>';

  // Тема.
  container.querySelector<HTMLSelectElement>("#setTheme")
    ?.addEventListener("change", (e) => {
      setThemeMode((e.target as HTMLSelectElement).value as ThemeMode);
      renderCurrent(); // чарты под новую тему
    });

  // Плотность.
  container.querySelector<HTMLSelectElement>("#setDensity")
    ?.addEventListener("change", (e) => {
      const v = (e.target as HTMLSelectElement).value;
      saveSettings({ density: v === "compact" ? "compact" : "comfortable" });
      applyDensity();
    });

  // Reduced motion.
  container.querySelector<HTMLInputElement>("#setMotion")
    ?.addEventListener("change", (e) => {
      setReducedMotion((e.target as HTMLInputElement).checked);
    });

  // Интервал обновления.
  container.querySelector<HTMLSelectElement>("#setRefresh")
    ?.addEventListener("change", (e) => {
      saveSettings({ refreshSec: Number((e.target as HTMLSelectElement).value) });
      // main.ts перезапускает цикл по событию.
      window.dispatchEvent(new Event("kilg:settings-changed"));
    });

  // Диапазон по умолчанию.
  container.querySelector<HTMLSelectElement>("#setRange")
    ?.addEventListener("change", (e) => {
      saveSettings({ defaultRange: (e.target as HTMLSelectElement).value as TimeRange });
    });

  applyDensity();

  // Серверные настройки: асинхронная догрузка после рендера.
  void loadServerSettings(container);
}

function field(label: string, control: string): string {
  return '<div class="field"><label>' + label + "</label>" + control + "</div>";
}

function themeSelect(cur: ThemeMode): string {
  const opts: Array<[ThemeMode, string]> = [
    ["dark", "тёмная"],
    ["light", "светлая"],
    ["system", "системная"],
  ];
  return '<select id="setTheme" class="btn" style="width:100%">' +
    opts.map(([v, l]) =>
      '<option value="' + v + '"' + (v === cur ? " selected" : "") + ">" + l + "</option>",
    ).join("") + "</select>";
}

function densitySelect(cur: string): string {
  return '<select id="setDensity" class="btn" style="width:100%">' +
    '<option value="comfortable"' + (cur === "comfortable" ? " selected" : "") + ">comfortable</option>" +
    '<option value="compact"' + (cur === "compact" ? " selected" : "") + ">compact</option>" +
    "</select>";
}

function motionCheckbox(cur: boolean): string {
  return '<label style="display:flex;align-items:center;gap:8px;font-size:13px">' +
    '<input type="checkbox" id="setMotion"' + (cur ? " checked" : "") + ">" +
    "отключить анимации</label>";
}

function refreshSelect(cur: number): string {
  return '<select id="setRefresh" class="btn" style="width:100%">' +
    REFRESH_OPTIONS.map((o) =>
      '<option value="' + o.v + '"' + (o.v === cur ? " selected" : "") + ">" + o.label + "</option>",
    ).join("") + "</select>";
}

function rangeSelect(cur: TimeRange): string {
  return '<select id="setRange" class="btn" style="width:100%">' +
    RANGE_OPTIONS.map((r) =>
      '<option value="' + r + '"' + (r === cur ? " selected" : "") + ">" + r + "</option>",
    ).join("") + "</select>";
}

/** Применяет плотность к body (CSS-класс). */
export function applyDensity(): void {
  const s = getSettings();
  document.body.dataset.density = s.density;
}
// ---------- Серверные настройки (.env, AUD-37) ----------

/** Состояние серверных настроек между рендерами. */
let serverFields: SettingsField[] = [];
let serverInitial = new Map<string, string>();

/** Загружает и рендерит серверные настройки в секцию #serverSettings. */
async function loadServerSettings(container: HTMLElement): Promise<void> {
  const host = container.querySelector<HTMLElement>("#serverSettings");
  if (!host) return;

  let data: SettingsResponse;

  try {
    data = await get<SettingsResponse>("/ui/api/settings");
  } catch (e) {
    host.innerHTML =
      '<div class="card" style="border-color:var(--error)"><div class="alert-row crit">' +
      '<span class="dot err"></span>Серверные настройки недоступны: ' +
      esc(e instanceof Error ? e.message : "ошибка загрузки") +
      "</div></div>";
    return;
  }

  // Пользователь мог уйти со страницы, пока шёл запрос.
  if (!host.isConnected) return;

  serverFields = data.fields;
  serverInitial = new Map(
    data.fields.filter((f) => !f.secret).map((f) => [f.key, f.value]),
  );

  renderServerSettings(host, data, null, {});
  wireServerSave(host, data);
}

/** Рендер секции серверных настроек. */
function renderServerSettings(
  host: HTMLElement,
  data: SettingsResponse,
  saveResp: SettingsSaveResponse | null,
  fieldErrors: Record<string, string>,
): void {
  const groups: string[] = [];
  const byGroup = new Map<string, SettingsField[]>();

  for (const f of data.fields) {
    if (!byGroup.has(f.group)) {
      byGroup.set(f.group, []);
      groups.push(f.group);
    }
    byGroup.get(f.group)!.push(f);
  }

  let html =
    '<div class="card" style="margin-bottom:14px">' +
    '<div class="card-head"><h3>Серверные настройки (gateway)</h3>' +
    '<button class="btn" id="serverSave" type="button">Сохранить в .env</button>' +
    '<button class="btn" id="restartGateway" type="button" style="margin-left:6px">Перезапуск gateway</button>' +
    '<button class="btn" id="restartWorker" type="button" style="margin-left:6px">Перезапуск worker</button>' +
    '<span class="muted small" id="restartStatus" style="margin-left:8px"></span></div>' +
    '<p class="muted small">Изменения сохраняются в файл ' +
    "<code>" + esc(data.env_file) + "</code> " +
    (data.env_file_exists ? "" : "(файл будет создан) ") +
    "и вступают в силу после перезапуска gateway, кроме полей с меткой «hot».</p>" +
    '<div id="serverSaveResult">' + (saveResp ? saveBanner(saveResp) : "") + "</div>" +
    "</div>";

  for (const g of groups) {
    html +=
      '<div class="card" style="margin-bottom:14px"><div class="card-head"><h3>' +
      esc(g) + "</h3></div>";

    for (const f of byGroup.get(g)!) {
      // AUD-39: провайдеры embeddings — структурный редактор
      // вместо сырого JSON-текстбокса.
      if (f.key === "EMBEDDING_PROVIDERS") {
        html += embedProvidersEditor(f, fieldErrors[f.key] ?? "");
        continue;
      }

      // AUD-40: цели скрапа — тот же структурный вид, что и
      // embedding-провайдеры (api_key маскирован).
      if (f.key === "PROVIDER_METRICS_TARGETS") {
        html += targetsEditor(f, fieldErrors[f.key] ?? "");
        continue;
      }

      html += serverFieldRow(f, fieldErrors[f.key] ?? "");
    }

    html += "</div>";
  }

  host.innerHTML = html;
  wireEmbedEditor(host);
  wireTargetsEditor(host);
  wireRestartButtons(host);
}

// ---------- Перезапуск компонентов (AUD-41) ----------

/** Подтверждение перезапуска: модальное окно, Promise<bool>. */
function confirmRestart(title: string, text: string): Promise<boolean> {
  return new Promise((resolve) => {
    const ov = document.createElement("div");
    ov.style.cssText =
      "position:fixed;inset:0;background:rgba(0,0,0,.55);" +
      "display:flex;align-items:center;justify-content:center;z-index:50";
    ov.innerHTML =
      '<div class="card" style="max-width:520px;margin:16px">' +
      '<div class="card-head"><h3>' + esc(title) + "</h3></div>" +
      '<p class="small">' + esc(text) + "</p>" +
      '<div style="display:flex;gap:8px;justify-content:flex-end">' +
      '<button class="btn" data-act="cancel" type="button">Отмена</button>' +
      '<button class="btn" data-act="ok" type="button">Перезапустить</button>' +
      "</div></div>";

    ov.addEventListener("click", (e) => {
      const btn = (e.target as HTMLElement).closest<HTMLButtonElement>("[data-act]");
      if (!btn) return;
      ov.remove();
      resolve(btn.dataset["act"] === "ok");
    });

    document.body.appendChild(ov);
  });
}

/** POST перезапуска + статус + поллинг восстановления. */
async function doRestart(
  path: string,
  status: HTMLElement | null,
  reloadPage: boolean,
): Promise<void> {
  if (status) status.textContent = "отправляю…";

  try {
    const resp = await fetch(path, {
      method: "POST",
      credentials: "same-origin",
    });

    if (resp.status === 409) {
      if (status) status.textContent = "перезапуск уже идёт";
      return;
    }

    if (!resp.ok) {
      const text = await resp.text();
      if (status) status.textContent = "ошибка: " + text.slice(0, 140);
      return;
    }

    if (status) {
      status.textContent = reloadPage
        ? "gateway перезапускается…"
        : "worker перезапускается…";
    }

    if (reloadPage) {
      pollGatewayRestart(status);
    } else {
      pollWorkerRestart(status);
    }
  } catch (e) {
    if (status) status.textContent = "ошибка сети: " + String(e);
  }
}

/** Поллинг gateway: 503 restarting / сеть — ждём; 200 — reload. */
function pollGatewayRestart(status: HTMLElement | null): void {
  let tries = 0;

  const timer = window.setInterval(async () => {
    tries += 1;

    if (tries > 80) {
      window.clearInterval(timer);
      if (status) status.textContent = "gateway не отвечает — проверьте лог";
      return;
    }

    try {
      const resp = await fetch("/ui/api/session", {
        cache: "no-store",
        credentials: "same-origin",
      });

      if (resp.ok) {
        window.clearInterval(timer);
        if (status) status.textContent = "gateway перезапущен";
        window.setTimeout(() => window.location.reload(), 400);
      }
      // 503 restarting и сетевые ошибки — продолжаем ждать.
    } catch {
      // listener ещё закрыт — продолжаем ждать.
    }
  }, 1500);
}

/** Поллинг worker через proxy gateway'а. */
function pollWorkerRestart(status: HTMLElement | null): void {
  let tries = 0;

  const timer = window.setInterval(async () => {
    tries += 1;

    if (tries > 80) {
      window.clearInterval(timer);
      if (status) status.textContent = "worker не отвечает — проверьте лог";
      return;
    }

    try {
      const resp = await fetch("/ui/api/worker/health", {
        cache: "no-store",
        credentials: "same-origin",
      });

      if (resp.ok) {
        window.clearInterval(timer);
        if (status) status.textContent = "worker перезапущен";
      }
    } catch {
      // worker ещё поднимается — продолжаем ждать.
    }
  }, 1500);
}

/** Кнопки перезапуска и их обработчики. */
function wireRestartButtons(host: HTMLElement): void {
  const status = host.querySelector<HTMLElement>("#restartStatus");

  const gwText =
    "Gateway закроет listener, доработает активные запросы (до 30s), " +
    "остановит consumer и flush'нет producer, затем заменит образ " +
    "процесса собой же (syscall.Exec). UI будет кратковременно недоступен.";
  const wkText =
    "Worker перестанет брать новые задачи из Kafka (offset'ы уже " +
    "закоммичены), доработает активные (до 30s), закроет lag-экспортер " +
    "и producer, затем заменит образ процесса собой же. Gateway " +
    "продолжит работать, задачи подождут в Kafka.";

  const doGateway = async (): Promise<void> => {
    if (!(await confirmRestart("Перезапуск gateway", gwText))) return;
    await doRestart("/ui/api/restart", status, true);
  };

  const doWorker = async (): Promise<void> => {
    if (!(await confirmRestart("Перезапуск worker", wkText))) return;
    await doRestart("/ui/api/restart/worker", status, false);
  };

  host.querySelector("#restartGateway")
    ?.addEventListener("click", () => void doGateway());
  host.querySelector("#bannerRestart")
    ?.addEventListener("click", () => void doGateway());
  host.querySelector("#restartWorker")
    ?.addEventListener("click", () => void doWorker());
}

/** Баннер результата сохранения. */
function saveBanner(r: SettingsSaveResponse): string {
  let html =
    '<div class="alert-row ok"><span class="dot ok"></span>Сохранено полей: ' +
    r.saved.length +
    (r.hot_applied.length > 0
      ? " · применено без рестарта: " + r.hot_applied.join(", ")
      : "") +
    "</div>";

  if (r.restart_required.length > 0) {
    html +=
      '<div class="alert-row warn" style="margin-top:6px"><span class="dot warn"></span>' +
      "Требуется перезапуск gateway: " +
      esc(r.restart_required.join(", ")) +
      ' <button class="btn" id="bannerRestart" type="button" style="margin-left:8px">Перезапустить gateway</button>' +
      "</div>";
  }

  if (r.skipped.length > 0) {
    html +=
      '<div class="muted small" style="margin-top:6px">Без изменений (пустые секреты): ' +
      esc(r.skipped.join(", ")) +
      "</div>";
  }

  return html;
}

/** Строка одного поля настройки. */
function serverFieldRow(f: SettingsField, error: string): string {
  const badges: string[] = [];
  if (f.secret) badges.push("секрет");
  if (f.hot) badges.push("hot");
  if (!f.editable) badges.push("read-only");

  const badgeHtml = badges
    .map((b) => '<span class="badge" style="margin-left:6px">' + esc(b) + "</span>")
    .join("");

  let help = "";
  if (f.secret) {
    help = "Пустое поле при сохранении — значение не меняется.";
  }
  if (f.help) {
    help = (help ? help + " " : "") + f.help;
  }

  return (
    '<div class="field" style="margin-bottom:12px">' +
    '<label for="sf_' + esc(f.key) + '">' + esc(f.label) +
    ' <span class="muted" style="font-family:monospace;font-size:11px">' + esc(f.key) + "</span>" +
    badgeHtml + "</label>" +
    serverFieldControl(f) +
    (help ? '<div class="muted small" style="margin-top:4px">' + esc(help) + "</div>" : "") +
    (error
      ? '<div class="small" style="color:var(--error);margin-top:4px">' + esc(error) + "</div>"
      : "") +
    "</div>"
  );
}

/** Контрол ввода по типу поля. */
function serverFieldControl(f: SettingsField): string {
  const id = "sf_" + f.key;

  if (!f.editable) {
    return (
      '<input type="text" id="' + esc(id) + '" class="btn" style="width:100%" disabled value="' +
      esc(f.value) + '">'
    );
  }

  if (f.secret) {
    return (
      '<input type="password" id="' + esc(id) + '" class="btn" style="width:100%" ' +
      'placeholder="' + esc(f.set ? (f.masked ?? "•••") + " (задан)" : "не задан") +
      '" autocomplete="off">'
    );
  }

  if (f.type === "bool") {
    return (
      '<select id="' + esc(id) + '" class="btn" style="width:100%">' +
      boolOption(f.value, "true") + boolOption(f.value, "false") + "</select>"
    );
  }

  if (f.type === "enum") {
    return (
      '<select id="' + esc(id) + '" class="btn" style="width:100%">' +
      (f.enum ?? [])
        .map((o) => '<option value="' + esc(o) + '"' + (o === f.value ? " selected" : "") + ">" + esc(o) + "</option>")
        .join("") +
      "</select>"
    );
  }

  const mono = f.type === "targets" || f.type === "list" ? "font-family:monospace;" : "";

  return (
    '<input type="text" id="' + esc(id) + '" class="btn" style="width:100%;' + mono + '" value="' +
    esc(f.value) + '">'
  );
}

function boolOption(cur: string, v: string): string {
  return '<option value="' + v + '"' + (v === cur ? " selected" : "") + ">" + v + "</option>";
}

/** Привязка кнопки сохранения. */
function wireServerSave(host: HTMLElement, data: SettingsResponse): void {
  const btn = host.querySelector<HTMLButtonElement>("#serverSave");
  if (!btn) return;

  btn.addEventListener("click", async () => {
    btn.disabled = true;

    try {
      await saveServerSettings(host, data);
    } finally {
      btn.disabled = false;
    }
  });
}

/** Собирает изменённые поля и сохраняет. */
async function saveServerSettings(
  host: HTMLElement,
  data: SettingsResponse,
): Promise<void> {
  const values: Record<string, string> = {};

  for (const f of serverFields) {
    if (!f.editable) continue;

    const el = host.querySelector<HTMLInputElement | HTMLSelectElement>("#sf_" + cssEscape(f.key));
    if (!el) continue;

    const v = el.value;

    if (f.secret) {
      // Пустой секрет — без изменений.
      if (v !== "") values[f.key] = v;
      continue;
    }

    if (v !== serverInitial.get(f.key)) values[f.key] = v;
  }

  if (Object.keys(values).length === 0) {
    setSaveResult(host, '<div class="muted small">Нет изменений для сохранения.</div>');
    return;
  }

  try {
    const resp = await put<SettingsSaveResponse>("/ui/api/settings", { values });

    // Обновляем локальное состояние и перерисовываем с баннером.
    for (const key of resp.saved) {
      const f = serverFields.find((x) => x.key === key);
      if (!f) continue;
      if (!f.secret) serverInitial.set(key, values[key]);
      if (f.secret) f.set = true;
    }

    renderServerSettings(host, data, resp, {});
    wireServerSave(host, data);
  } catch (e) {
    if (e instanceof ApiError && e.status === 422 && e.body) {
      const resp = e.body as SettingsSaveResponse;
      renderServerSettings(host, data, null, resp.errors ?? {});
      wireServerSave(host, data);
      setSaveResult(
        host,
        '<div class="alert-row warn"><span class="dot warn"></span>Проверьте выделенные поля — изменения не сохранены.</div>',
      );
      return;
    }

    setSaveResult(
      host,
      '<div class="alert-row crit"><span class="dot err"></span>' +
      esc(e instanceof Error ? e.message : "ошибка сохранения") +
      "</div>",
    );
  }
}

/** Ставит HTML в область результата сохранения. */
function setSaveResult(host: HTMLElement, html: string): void {
  const area = host.querySelector<HTMLElement>("#serverSaveResult");
  if (area) area.innerHTML = html;
}

/** Экранирование для querySelector-идентификатора. */
function cssEscape(s: string): string {
  return s.replace(/([^a-zA-Z0-9_-])/g, "\\$1");
}

// ---------- Embeddings HA (AUD-39) ----------

/** Строка одного провайдера embeddings в редакторе. */
interface EmbedRow {
  name: string;
  url: string;
  type: string;
  models: string;
  api_key: string;
  timeout_sec: string;
}

const EMBED_TYPE_OPTIONS = ["ollama", "openai"] as const;

/** Рендерит структурный редактор EMBEDDING_PROVIDERS. */
function embedProvidersEditor(f: SettingsField, error: string): string {
  let rows: EmbedRow[] = [];

  try {
    const parsed = JSON.parse(f.value || "[]");
    if (Array.isArray(parsed)) rows = parsed.map(embedRowFromSpec);
  } catch {
    rows = [];
  }

  const badgeHtml =
    '<span class="badge" style="margin-left:6px">hot</span>';

  return (
    '<div class="field" style="margin-bottom:12px" id="embedEditor">' +
    '<label for="sf_EMBEDDING_PROVIDERS">' + esc(f.label) +
    ' <span class="muted" style="font-family:monospace;font-size:11px">' + esc(f.key) + "</span>" +
    badgeHtml + "</label>" +
    '<div class="muted small" style="margin-bottom:6px">Провайдеры одной модели ' +
    "объединяются в HA-кластер: reliability — failover, parallel — шардинг " +
    "input, quality — строгий primary. Пусто = legacy (только ollama).</div>" +
    '<div id="embedRows">' +
    rows.map(embedRowHtml).join("") +
    "</div>" +
    '<button class="btn" id="embedAdd" type="button" style="margin-top:6px">+ провайдер</button>' +
    // Скрытый носитель значения для saveServerSettings.
    '<input type="hidden" id="sf_EMBEDDING_PROVIDERS" value="' + esc(f.value) + '">' +
    (error
      ? '<div class="small" style="color:var(--error);margin-top:4px">' + esc(error) + "</div>"
      : "") +
    "</div>"
  );
}

/** Строка редактора провайдера. */
function embedRowHtml(r: EmbedRow): string {
  const typeOpts = EMBED_TYPE_OPTIONS.map(
    (t) =>
      '<option value="' + t + '"' + (t === r.type ? " selected" : "") + ">" + t + "</option>",
  ).join("");

  return (
    '<div class="emb-row" style="display:grid;grid-template-columns:1fr 110px 2fr 1.5fr 1fr 90px 32px;gap:6px;margin-bottom:6px">' +
    '<input class="btn" data-f="name" placeholder="name" value="' + esc(r.name) + '">' +
    '<select class="btn" data-f="type">' + typeOpts + "</select>" +
    '<input class="btn" data-f="url" placeholder="http://host:11434" value="' + esc(r.url) + '">' +
    '<input class="btn" data-f="models" placeholder="model1, model2" value="' + esc(r.models) + '">' +
    '<input class="btn" type="password" data-f="api_key" ' +
    'placeholder="' + esc(keyPlaceholder(r.api_key)) + '" autocomplete="off">' +
    '<input class="btn" data-f="timeout_sec" placeholder="сек" value="' + esc(r.timeout_sec) + '">' +
    '<button class="btn" data-act="del" type="button" title="удалить">✕</button>' +
    "</div>"
  );
}

/** EmbedRow из JSON-спецификации провайдера. */
function embedRowFromSpec(s: Record<string, unknown>): EmbedRow {
  const models = Array.isArray(s.models) ? s.models.join(", ") : "";
  const timeout = s.timeout_sec;

  return {
    name: typeof s.name === "string" ? s.name : "",
    url: typeof s.url === "string" ? s.url : "",
    type: typeof s.type === "string" ? s.type : "ollama",
    models,
    api_key: typeof s.api_key === "string" ? s.api_key : "",
    timeout_sec: typeof timeout === "number" && timeout > 0 ? String(timeout) : "",
  };
}

/** Привязка событий редактора провайдеров. */
function wireEmbedEditor(host: HTMLElement): void {
  const editor = host.querySelector<HTMLElement>("#embedEditor");
  if (!editor) return;

  const add = editor.querySelector<HTMLButtonElement>("#embedAdd");
  add?.addEventListener("click", () => {
    const rows = editor.querySelector<HTMLElement>("#embedRows");
    rows?.insertAdjacentHTML("beforeend", embedRowHtml(emptyEmbedRow()));
    syncEmbedValue(editor);
  });

  editor.addEventListener("input", () => syncEmbedValue(editor));
  editor.addEventListener("change", () => syncEmbedValue(editor));
  editor.addEventListener("click", (e) => {
    const btn = (e.target as HTMLElement).closest<HTMLButtonElement>("[data-act=del]");
    if (!btn) return;
    btn.closest(".emb-row")?.remove();
    syncEmbedValue(editor);
  });
}

/** Placeholder для password-инпута api_key (маска из GET). */
function keyPlaceholder(mask: string): string {
  if (mask === "") return "api_key (не задан)";
  if (mask.startsWith("•")) return mask + " (задан)";
  return mask;
}

// ---------- Цели скрапа (AUD-40) ----------

/** Строка редактора целей скрапа. */
interface TargetRow {
  provider: string;
  url: string;
  api_key: string;
}

/** Рендерит структурный редактор PROVIDER_METRICS_TARGETS. */
function targetsEditor(f: SettingsField, error: string): string {
  let rows: TargetRow[] = [];

  for (const seg of (f.value || "").split(";")) {
    const trimmed = seg.trim();
    if (trimmed === "") continue;
    const parts = trimmed.split("|");
    if (parts.length < 2) continue;
    rows.push({
      provider: parts[0] ?? "",
      url: parts[1] ?? "",
      api_key: parts[2] ?? "",
    });
  }

  return (
    '<div class="field" style="margin-bottom:12px" id="targetsEditor">' +
    '<label for="sf_PROVIDER_METRICS_TARGETS">' + esc(f.label) +
    ' <span class="muted" style="font-family:monospace;font-size:11px">' + esc(f.key) + "</span>" +
    '<span class="badge" style="margin-left:6px">hot</span></label>' +
    '<div class="muted small" style="margin-bottom:6px">Цели в формате ' +
    "provider|url[|api_key]; несколько целей через ';'. Пустой api_key " +
    "при сохранении = оставить текущий.</div>" +
    '<div id="targetRows">' +
    rows.map(targetRowHtml).join("") +
    "</div>" +
    '<button class="btn" id="targetAdd" type="button" style="margin-top:6px">+ цель</button>' +
    '<input type="hidden" id="sf_PROVIDER_METRICS_TARGETS" value="' + esc(f.value) + '">' +
    (error
      ? '<div class="small" style="color:var(--error);margin-top:4px">' + esc(error) + "</div>"
      : "") +
    "</div>"
  );
}

/** Строка редактора цели скрапа. */
function targetRowHtml(r: TargetRow): string {
  return (
    '<div class="target-row" style="display:grid;grid-template-columns:1fr 2.5fr 1.5fr 32px;gap:6px;margin-bottom:6px">' +
    '<input class="btn" data-f="provider" placeholder="provider" value="' + esc(r.provider) + '">' +
    '<input class="btn" data-f="url" placeholder="http://host:9400/metrics" value="' + esc(r.url) + '">' +
    '<input class="btn" type="password" data-f="api_key" placeholder="' + esc(keyPlaceholder(r.api_key)) + '" autocomplete="off">' +
    '<button class="btn" data-act="del" type="button" title="удалить">✕</button>' +
    "</div>"
  );
}

/** Привязка событий редактора целей скрапа. */
function wireTargetsEditor(host: HTMLElement): void {
  const editor = host.querySelector<HTMLElement>("#targetsEditor");
  if (!editor) return;

  const add = editor.querySelector<HTMLButtonElement>("#targetAdd");
  add?.addEventListener("click", () => {
    const rows = editor.querySelector<HTMLElement>("#targetRows");
    rows?.insertAdjacentHTML(
      "beforeend",
      targetRowHtml({ provider: "", url: "", api_key: "" }),
    );
    syncTargetsValue(editor);
  });

  editor.addEventListener("input", () => syncTargetsValue(editor));
  editor.addEventListener("change", () => syncTargetsValue(editor));
  editor.addEventListener("click", (e) => {
    const btn = (e.target as HTMLElement).closest<HTMLButtonElement>("[data-act=del]");
    if (!btn) return;
    btn.closest(".target-row")?.remove();
    syncTargetsValue(editor);
  });
}

/** Сериализует строки целей в скрытое поле значения. */
function syncTargetsValue(editor: HTMLElement): void {
  const hidden = editor.querySelector<HTMLInputElement>("#sf_PROVIDER_METRICS_TARGETS");
  if (!hidden) return;

  const rows = Array.from(editor.querySelectorAll<HTMLElement>(".target-row"))
    .map((row) => ({
      provider: row.querySelector<HTMLInputElement>('[data-f="provider"]')?.value ?? "",
      url: row.querySelector<HTMLInputElement>('[data-f="url"]')?.value ?? "",
      api_key: row.querySelector<HTMLInputElement>('[data-f="api_key"]')?.value ?? "",
    }))
    .filter((r) => r.provider !== "" || r.url !== "");

  hidden.value = rows
    .map((r) => (r.api_key !== "" ? r.provider + "|" + r.url + "|" + r.api_key : r.provider + "|" + r.url))
    .join(";");
}

/** Пустая строка редактора. */
function emptyEmbedRow(): EmbedRow {
  return { name: "", url: "", type: "ollama", models: "", api_key: "", timeout_sec: "" };
}

/** Сериализует строки редактора в скрытое поле значения. */
function syncEmbedValue(editor: HTMLElement): void {
  const hidden = editor.querySelector<HTMLInputElement>("#sf_EMBEDDING_PROVIDERS");
  if (!hidden) return;

  const rows = Array.from(editor.querySelectorAll<HTMLElement>(".emb-row"))
    .map(embedRowFromDom)
    .filter((r) => r.name !== "" || r.url !== "" || r.models !== "");

  hidden.value = JSON.stringify(
    rows.map((r) => ({
      name: r.name,
      url: r.url,
      type: r.type,
      models: r.models.split(",").map((m) => m.trim()).filter((m) => m !== ""),
      ...(r.api_key !== "" ? { api_key: r.api_key } : {}),
      ...(r.timeout_sec !== "" ? { timeout_sec: Number(r.timeout_sec) } : {}),
    })),
  );
}

/** EmbedRow из DOM-строки редактора. */
function embedRowFromDom(row: HTMLElement): EmbedRow {
  const val = (f: string): string =>
    row.querySelector<HTMLInputElement | HTMLSelectElement>('[data-f="' + f + '"]')?.value ?? "";

  return {
    name: val("name"),
    url: val("url"),
    type: val("type"),
    models: val("models"),
    api_key: val("api_key"),
    timeout_sec: val("timeout_sec"),
  };
}
