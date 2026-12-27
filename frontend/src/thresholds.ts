// thresholds.ts — пороги подсветки метрик (AUD-37).
// Значения — стандартная практика мониторинга GPU (DCGM/exporter):
// температура 80/90°C, утилизация/память/питание 85/95%,
// вентилятор 80/90%. Все метрики — реальные; порог — только
// правило подсветки, данные не подменяются.

/** Уровень здоровья значения. */
export type Level = "ok" | "warn" | "crit" | "na";

/** [warn, crit] — границы порогов. */
export type Threshold = [number, number];

export const THRESHOLDS: Record<string, Threshold> = {
  temp: [80, 90],
  util: [85, 95],
  mem: [85, 95],
  power: [85, 95],
  fan: [80, 90],
};

/**
 * Классификация значения по порогу. null → "na" (Unavailable —
 * нет данных; не путать с ok/zero).
 */
export function classify(
  value: number | null,
  threshold: Threshold,
): Level {
  if (value === null || !Number.isFinite(value)) return "na";
  if (value >= threshold[1]) return "crit";
  if (value >= threshold[0]) return "warn";
  return "ok";
}

/** CSS-класс для уровня (используется в страницах). */
export function levelClass(level: Level): string {
  switch (level) {
    case "warn": return "lvl-warn";
    case "crit": return "lvl-crit";
    case "na": return "lvl-na";
    default: return "lvl-ok";
  }
}

/** Цвет токена для уровня. */
export function levelToken(level: Level): string {
  switch (level) {
    case "warn": return "var(--warning)";
    case "crit": return "var(--error)";
    case "na": return "var(--text-2)";
    default: return "var(--success)";
  }
}

/** Контекстное окно: 32768 → "32K", 131072 → "128K". */
export function fmtContext(n: number | undefined): string {
  if (!n || n <= 0) return "—";
  if (n >= 1024) return Math.round(n / 1024) + "K";
  return String(n);
}

/**
 * Устаревание снимка метрик: age секунд. Интервал скрейпа по
 * умолчанию 30s; считаем устаревшим >120s (4 интервала).
 */
export function isStale(ageSec: number): boolean {
  return ageSec > 120;
}