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
    '<button class="btn" id="serverSave" type="button">Сохранить в .env</button></div>' +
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
      html += serverFieldRow(f, fieldErrors[f.key] ?? "");
    }

    html += "</div>";
  }

  host.innerHTML = html;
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
