// store.ts — пользовательские настройки UI (AUD-37).
// Только фронтенд-предпочтения; бэкенд-конфигурация не затрагивается.

export interface UiSettings {
  /** Интервал автообновления данных, секунд (0 = выкл). */
  refreshSec: number;
  /** Диапазон времени по умолчанию для графиков. */
  defaultRange: TimeRange;
  /** Плотность отображения. */
  density: "comfortable" | "compact";
}

export type TimeRange = "5m" | "15m" | "1h" | "6h" | "24h" | "7d";

const SETTINGS_KEY = "kilg-settings";

export const DEFAULT_SETTINGS: UiSettings = {
  refreshSec: 10,
  defaultRange: "1h",
  density: "comfortable",
};

/** Чтение настроек (с дефолтами и валидацией). */
export function getSettings(): UiSettings {
  try {
    const raw = localStorage.getItem(SETTINGS_KEY);
    if (!raw) return { ...DEFAULT_SETTINGS };
    const parsed = JSON.parse(raw) as Partial<UiSettings>;
    return {
      refreshSec:
        typeof parsed.refreshSec === "number" && parsed.refreshSec >= 0
          ? Math.min(parsed.refreshSec, 3600)
          : DEFAULT_SETTINGS.refreshSec,
      defaultRange: isRange(parsed.defaultRange)
        ? parsed.defaultRange
        : DEFAULT_SETTINGS.defaultRange,
      density:
        parsed.density === "compact" || parsed.density === "comfortable"
          ? parsed.density
          : DEFAULT_SETTINGS.density,
    };
  } catch {
    return { ...DEFAULT_SETTINGS };
  }
}

/** Сохранение настроек (слияние с дефолтами). */
export function saveSettings(patch: Partial<UiSettings>): UiSettings {
  const next = { ...getSettings(), ...patch };
  localStorage.setItem(SETTINGS_KEY, JSON.stringify(next));
  return next;
}

function isRange(v: unknown): v is TimeRange {
  return (
    v === "5m" || v === "15m" || v === "1h" ||
    v === "6h" || v === "24h" || v === "7d"
  );
}

/** Диапазон → секунды (для запросов/графиков). */
export function rangeSeconds(r: TimeRange): number {
  const map: Record<TimeRange, number> = {
    "5m": 300, "15m": 900, "1h": 3600,
    "6h": 21600, "24h": 86400, "7d": 604800,
  };
  return map[r];
}

/** Метка диапазона для UI. */
export function rangeLabel(r: TimeRange): string {
  return r.toUpperCase();
}