// settings.ts — пользовательские настройки UI (AUD-37, фаза 3).
// Только фронтенд-предпочтения (localStorage); бэкенд-конфигурацию
// не трогаем — authenticated API для её изменения не существует.
import { getSettings, saveSettings } from "../store.js";
import { getThemeMode, setThemeMode } from "../theme.js";
import { getReducedMotion, setReducedMotion } from "../theme.js";
import { renderCurrent } from "../router.js";
const REFRESH_OPTIONS = [
    { v: 0, label: "выключено" },
    { v: 5, label: "5 секунд" },
    { v: 10, label: "10 секунд" },
    { v: 30, label: "30 секунд" },
    { v: 60, label: "60 секунд" },
];
const RANGE_OPTIONS = ["5m", "15m", "1h", "6h", "24h", "7d"];
/** Рендер страницы настроек. */
export function renderSettings(container) {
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
            "</div>";
    // Тема.
    container.querySelector("#setTheme")
        ?.addEventListener("change", (e) => {
        setThemeMode(e.target.value);
        renderCurrent(); // чарты под новую тему
    });
    // Плотность.
    container.querySelector("#setDensity")
        ?.addEventListener("change", (e) => {
        const v = e.target.value;
        saveSettings({ density: v === "compact" ? "compact" : "comfortable" });
        applyDensity();
    });
    // Reduced motion.
    container.querySelector("#setMotion")
        ?.addEventListener("change", (e) => {
        setReducedMotion(e.target.checked);
    });
    // Интервал обновления.
    container.querySelector("#setRefresh")
        ?.addEventListener("change", (e) => {
        saveSettings({ refreshSec: Number(e.target.value) });
        // main.ts перезапускает цикл по событию.
        window.dispatchEvent(new Event("kilg:settings-changed"));
    });
    // Диапазон по умолчанию.
    container.querySelector("#setRange")
        ?.addEventListener("change", (e) => {
        saveSettings({ defaultRange: e.target.value });
    });
    applyDensity();
}
function field(label, control) {
    return '<div class="field"><label>' + label + "</label>" + control + "</div>";
}
function themeSelect(cur) {
    const opts = [
        ["dark", "тёмная"],
        ["light", "светлая"],
        ["system", "системная"],
    ];
    return '<select id="setTheme" class="btn" style="width:100%">' +
        opts.map(([v, l]) => '<option value="' + v + '"' + (v === cur ? " selected" : "") + ">" + l + "</option>").join("") + "</select>";
}
function densitySelect(cur) {
    return '<select id="setDensity" class="btn" style="width:100%">' +
        '<option value="comfortable"' + (cur === "comfortable" ? " selected" : "") + ">comfortable</option>" +
        '<option value="compact"' + (cur === "compact" ? " selected" : "") + ">compact</option>" +
        "</select>";
}
function motionCheckbox(cur) {
    return '<label style="display:flex;align-items:center;gap:8px;font-size:13px">' +
        '<input type="checkbox" id="setMotion"' + (cur ? " checked" : "") + ">" +
        "отключить анимации</label>";
}
function refreshSelect(cur) {
    return '<select id="setRefresh" class="btn" style="width:100%">' +
        REFRESH_OPTIONS.map((o) => '<option value="' + o.v + '"' + (o.v === cur ? " selected" : "") + ">" + o.label + "</option>").join("") + "</select>";
}
function rangeSelect(cur) {
    return '<select id="setRange" class="btn" style="width:100%">' +
        RANGE_OPTIONS.map((r) => '<option value="' + r + '"' + (r === cur ? " selected" : "") + ">" + r + "</option>").join("") + "</select>";
}
/** Применяет плотность к body (CSS-класс). */
export function applyDensity() {
    const s = getSettings();
    document.body.dataset.density = s.density;
}
