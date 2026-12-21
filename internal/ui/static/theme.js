// theme.ts — управление темой (AUD-37): dark/light/system,
// persist в localStorage, reduced-motion.
const THEME_KEY = "kilg-theme";
const MOTION_KEY = "kilg-reduced-motion";
/** Текущий режим темы (что выбрано пользователем). */
export function getThemeMode() {
    const v = localStorage.getItem(THEME_KEY);
    return v === "dark" || v === "light" || v === "system"
        ? v
        : "system";
}
/** Сохраняет и применяет режим темы. */
export function setThemeMode(mode) {
    localStorage.setItem(THEME_KEY, mode);
    applyTheme();
}
/** Цикл dark → light → system → dark (кнопка в topbar). */
export function cycleTheme() {
    const order = ["dark", "light", "system"];
    const cur = getThemeMode();
    const next = order[(order.indexOf(cur) + 1) % order.length];
    setThemeMode(next);
    return next;
}
/** Разрешённая тема с учётом system (matchMedia). */
export function resolvedTheme() {
    const mode = getThemeMode();
    if (mode !== "system")
        return mode;
    return window.matchMedia("(prefers-color-scheme: light)").matches
        ? "light"
        : "dark";
}
/** Применяет data-theme к <html> и слушает смену системной темы. */
export function applyTheme() {
    const t = resolvedTheme();
    document.documentElement.setAttribute("data-theme", t);
    applyReducedMotion();
}
/** Reduced-motion: явный override из настроек либо системный. */
export function getReducedMotion() {
    const v = localStorage.getItem(MOTION_KEY);
    if (v === "true")
        return true;
    if (v === "false")
        return false;
    return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}
export function setReducedMotion(on) {
    localStorage.setItem(MOTION_KEY, String(on));
    applyReducedMotion();
}
function applyReducedMotion() {
    document.documentElement.setAttribute("data-reduced-motion", String(getReducedMotion()));
}
/** Инициализация: применить тему + следить за system-сменой. */
export function initTheme() {
    applyTheme();
    window
        .matchMedia("(prefers-color-scheme: light)")
        .addEventListener("change", () => {
        if (getThemeMode() === "system")
            applyTheme();
    });
}
