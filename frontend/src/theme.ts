// theme.ts — управление темой (AUD-37): dark/light/system,
// persist в localStorage, reduced-motion.

export type ThemeMode = "dark" | "light" | "system";

const THEME_KEY = "kilg-theme";
const MOTION_KEY = "kilg-reduced-motion";

/** Текущий режим темы (что выбрано пользователем). */
export function getThemeMode(): ThemeMode {
  const v = localStorage.getItem(THEME_KEY);
  return v === "dark" || v === "light" || v === "system"
    ? v
    : "system";
}

/** Сохраняет и применяет режим темы. */
export function setThemeMode(mode: ThemeMode): void {
  localStorage.setItem(THEME_KEY, mode);
  applyTheme();
}

/** Цикл dark → light → system → dark (кнопка в topbar). */
export function cycleTheme(): ThemeMode {
  const order: ThemeMode[] = ["dark", "light", "system"];
  const cur = getThemeMode();
  const next = order[(order.indexOf(cur) + 1) % order.length];
  setThemeMode(next);
  return next;
}

/** Разрешённая тема с учётом system (matchMedia). */
export function resolvedTheme(): "dark" | "light" {
  const mode = getThemeMode();
  if (mode !== "system") return mode;
  return window.matchMedia("(prefers-color-scheme: light)").matches
    ? "light"
    : "dark";
}

/** Применяет data-theme к <html> и слушает смену системной темы. */
export function applyTheme(): void {
  const t = resolvedTheme();
  document.documentElement.setAttribute("data-theme", t);
  applyReducedMotion();
}

/** Reduced-motion: явный override из настроек либо системный. */
export function getReducedMotion(): boolean {
  const v = localStorage.getItem(MOTION_KEY);
  if (v === "true") return true;
  if (v === "false") return false;
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

export function setReducedMotion(on: boolean): void {
  localStorage.setItem(MOTION_KEY, String(on));
  applyReducedMotion();
}

function applyReducedMotion(): void {
  document.documentElement.setAttribute(
    "data-reduced-motion",
    String(getReducedMotion()),
  );
}

/** Инициализация: применить тему + следить за system-сменой. */
export function initTheme(): void {
  applyTheme();
  window
    .matchMedia("(prefers-color-scheme: light)")
    .addEventListener("change", () => {
      if (getThemeMode() === "system") applyTheme();
    });
}