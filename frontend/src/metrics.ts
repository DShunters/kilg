// metrics.ts — парсер Prometheus exposition + агрегаты (AUD-37).
//
// Семантика данных (правило TASK §3):
// - «Unavailable» — family/series вообще не экспортируется бэкендом;
// - «No data» — series есть, но значений нет (пустой выбор);
// - «Actual zero» — значение реально равно 0.
// Никогда не подставляем фиктивные значения.

/** Тип метрики из exposition. */
export type MetricType = "counter" | "gauge" | "histogram" | "summary" | "untyped";

/** Один отсчёт метрики с метками. */
export interface Sample {
  labels: Record<string, string>;
  value: number;
}

/** Семейство метрик (один name). */
export interface Family {
  type: MetricType;
  samples: Sample[];
  /** Для histogram: name→bucket upper bound→count (cumulative). */
  buckets?: Map<string, number>;
  /** Для histogram: count и sum базовых серий. */
  count?: number;
  sum?: number;
}

/** Результат парсинга exposition. */
export interface PrometheusData {
  families: Map<string, Family>;
  /** Число пропущенных битых строк (для диагностики). */
  parseErrors: number;
  /** Время парсинга (ms epoch) — для rate-трекера. */
  at: number;
}

/** Пустой результат (сервер недоступен и т.п.). */
export function emptyPrometheus(): PrometheusData {
  return { families: new Map(), parseErrors: 0, at: Date.now() };
}

/**
 * Разбор текста Prometheus exposition. Толерантный: битые строки
 * пропускаются и считаются в parseErrors (не бросаем — одна
 * кривая строка не должна ронять дашборд).
 */
export function parsePrometheus(text: string): PrometheusData {
  const out = emptyPrometheus();
  const types = new Map<string, MetricType>();

  for (const rawLine of text.split("\n")) {
    const line = rawLine.trim();
    if (!line) continue;

    if (line.startsWith("#")) {
      const m = /^#\s*TYPE\s+(\S+)\s+(\S+)/.exec(line);
      if (m) types.set(m[1], normalizeType(m[2]));
      continue;
    }

    // Серийная строка: name{labels} value [timestamp]
    const m = /^([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(\{.*\})?\s+([-+0-9.eE]+)(?:\s+\d+)?$/.exec(line);
    if (!m) {
      out.parseErrors++;
      continue;
    }

    const name = m[1];
    const labels = parseLabels(m[2]);
    const value = Number(m[3]);

    if (!Number.isFinite(value)) {
      out.parseErrors++;
      continue;
    }

    let fam = out.families.get(name);
    if (!fam) {
      fam = { type: types.get(baseName(name)) ?? "untyped", samples: [] };
      out.families.set(name, fam);
    }

    fam.samples.push({ labels, value });
  }

  // Агрегируем _bucket/_count/_sum histogram-серий в базовое имя.
  indexHistograms(out);

  return out;
}

function normalizeType(t: string): MetricType {
  switch (t) {
    case "counter": return "counter";
    case "gauge": return "gauge";
    case "histogram": return "histogram";
    case "summary": return "summary";
    default: return "untyped";
  }
}

/** heavy:llamacpp:x → heavy (для поиска # TYPE). */
function baseName(name: string): string {
  return name;
}

/** Разбор {k="v",...} в объект. */
export function parseLabels(src: string | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  if (!src) return out;

  const inner = src.trim().replace(/^\{|\}$/g, "");
  if (!inner) return out;

  const re = /([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"/g;
  let m: RegExpExecArray | null;

  while ((m = re.exec(inner)) !== null) {
    out[m[1]] = m[2].replaceAll('\\"', '"').replaceAll("\\\\", "\\");
  }

  return out;
}

/** Ключ серии для группировки (отсортированные метки). */
export function labelsKey(labels: Record<string, string>): string {
  return Object.keys(labels).sort()
    .map((k) => k + "=" + labels[k])
    .join(",");
}

function indexHistograms(data: PrometheusData): void {
  const suffixes: Array<[string, "buckets" | "count" | "sum"]> = [
    ["_bucket", "buckets"],
    ["_count", "count"],
    ["_sum", "sum"],
  ];

  for (const [name, fam] of Array.from(data.families.entries())) {
    for (const [suffix, field] of suffixes) {
      if (!name.endsWith(suffix)) continue;

      const base = name.slice(0, -suffix.length);
      let baseFam = data.families.get(base);

      if (!baseFam) {
        baseFam = { type: "histogram", samples: [] };
        data.families.set(base, baseFam);
      }

      if (field === "buckets") {
        baseFam.buckets ??= new Map();
        for (const s of fam.samples) {
          const le = s.labels["le"] ?? "+Inf";
          const prev = baseFam.buckets.get(le) ?? 0;
          baseFam.buckets.set(le, prev + s.value);
        }
      } else if (field === "count") {
        baseFam.count = fam.samples.reduce((a, s) => a + s.value, 0);
      } else {
        baseFam.sum = fam.samples.reduce((a, s) => a + s.value, 0);
      }
    }
  }
}

/**
 * Квантиль из histogram-серий (линейная интерполяция внутри
 * bucket'ов). null — нет _bucket series («Unavailable»).
 */
export function histogramQuantile(
  fam: Family | undefined,
  q: number,
): number | null {
  if (!fam?.buckets || !fam.count || fam.count <= 0) return null;

  const bounds = Array.from(fam.buckets.keys())
    .filter((b) => b !== "+Inf")
    .map(Number)
    .sort((a, b) => a - b);

  const target = q * fam.count;
  let prevCount = 0;
  let prevBound = 0;

  for (const bound of bounds) {
    const c = fam.buckets.get(String(bound)) ?? 0;
    if (c >= target) {
      if (bound === 0) return 0;
      // Линейная интерполяция между prevBound и bound.
      const span = c - prevCount;
      if (span <= 0) return prevBound;
      const frac = (target - prevCount) / span;
      return prevBound + frac * (bound - prevBound);
    }
    prevCount = c;
    prevBound = bound;
  }

  // Выше последнего bucket'а — возвращаем последний bound (оценка).
  const inf = fam.buckets.get("+Inf");
  if (inf !== undefined && inf >= target && bounds.length > 0) {
    return bounds[bounds.length - 1];
  }

  return null;
}

/**
 * RateTracker — скорость счётчика по двум снимкам (rate over
 * window). Сбросы счётчика (рестарт процесса) обрабатываются:
 * negative delta → rate = v2/(t2-t1).
 */
export class RateTracker {
  private prev = new Map<string, { value: number; at: number }>();

  /**
   * Вычисляет rate по имени метрики и фильтру меток.
   * Возвращает null — нет предыдущего снимка («Unavailable» для
   * первого опроса) либо метрика отсутствует.
   */
  rate(
    data: PrometheusData,
    name: string,
    labelFilter: Record<string, string> = {},
    aggregate = true,
  ): number | null {
    const fam = data.families.get(name);
    if (!fam) return null;

    const key = name + "|" + labelsKey(labelFilter);
    let value = 0;
    let found = false;

    for (const s of fam.samples) {
      if (!matches(s.labels, labelFilter)) continue;
      found = true;
      value += s.value;
    }

    if (!found) return null;

    const at = data.at;
    const prev = this.prev.get(key);
    this.prev.set(key, { value, at });

    if (!prev) return null; // первый снимок — rate ещё не вычислим

    const dt = (at - prev.at) / 1000;
    if (dt <= 0) return null;

    const delta = value - prev.value;
    if (delta < 0) {
      // Сброс счётчика — rate с момента рестарта.
      return value / dt;
    }

    return aggregate ? delta / dt : delta / dt;
  }

  /** Сброс состояния (например, при смене источника). */
  reset(): void {
    this.prev.clear();
  }
}

/** Проверка соответствия меток фильтру (подмножество). */
export function matches(
  labels: Record<string, string>,
  filter: Record<string, string>,
): boolean {
  for (const [k, v] of Object.entries(filter)) {
    if (labels[k] !== v) return false;
  }
  return true;
}

/** Сумма gauge/counter по фильтру. null — нет series. */
export function sumMetric(
  data: PrometheusData,
  name: string,
  filter: Record<string, string> = {},
): number | null {
  const fam = data.families.get(name);
  if (!fam) return null;

  let sum: number | null = null;

  for (const s of fam.samples) {
    if (!matches(s.labels, filter)) continue;
    sum = (sum ?? 0) + s.value;
  }

  return sum;
}

/** Все значения метрики по фильтру (для построения серий). */
export function samplesOf(
  data: PrometheusData,
  name: string,
  filter: Record<string, string> = {},
): Sample[] {
  const fam = data.families.get(name);
  if (!fam) return [];
  return fam.samples.filter((s) => matches(s.labels, filter));
}