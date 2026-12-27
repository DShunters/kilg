// charts.ts — минимальные canvas-чарты без зависимостей (AUD-37).
// Причины не брать ECharts via CDN: air-gapped среда, нулевые
// runtime-зависимости, полная темизация через CSS-токены.
//
// Поддерживаются: line/area (время vs значение), bar. Анимации
// нет (мониторинг под continuous load; reduced-motion тривиален).

/** Точка временного ряда. */
export interface Point {
  t: number; // ms epoch
  v: number;
}

/** Серия для чарта. */
export interface Series {
  name: string;
  color: string; // CSS-цвет (var() уже разрешён вызывающей стороной)
  points: Point[];
  fill?: boolean;
}

export interface ChartOptions {
  /** Формат подписи оси Y. */
  yFormat?: (v: number) => string;
  /** Подписи оси X (редкие). */
  xLabels?: Array<{ t: number; label: string }>;
  /** Максимум по Y (0 = авто). */
  yMax?: number;
}

/** Цвет токена из CSS-переменных текущей темы. */
export function token(name: string): string {
  return getComputedStyle(document.documentElement)
    .getPropertyValue(name)
    .trim() || "#888";
}

/**
 * Рендерит линейный чарт в canvas. При пустых данных рисует
 * состояние «No data» (не фиктивный ноль).
 */
export function renderLineChart(
  canvas: HTMLCanvasElement,
  series: Series[],
  opts: ChartOptions = {},
): void {
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  const W = canvas.clientWidth;
  const H = canvas.clientHeight;

  if (W === 0 || H === 0) return;

  canvas.width = W * dpr;
  canvas.height = H * dpr;

  const ctx = canvas.getContext("2d");
  if (!ctx) return;

  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);

  const pad = { l: 46, r: 10, t: 10, b: 22 };
  const muted = token("--text-2");
  const border = token("--border");

  const allPoints = series.flatMap((s) => s.points);

  if (allPoints.length === 0) {
    ctx.fillStyle = muted;
    ctx.font = "12px system-ui, sans-serif";
    ctx.textAlign = "center";
    ctx.fillText("No data", W / 2, H / 2);
    return;
  }

  const tMin = Math.min(...allPoints.map((p) => p.t));
  const tMax = Math.max(...allPoints.map((p) => p.t));
  let vMax = opts.yMax && opts.yMax > 0
    ? opts.yMax
    : Math.max(...allPoints.map((p) => p.v), 0);
  if (vMax <= 0) vMax = 1;

  const X = (t: number) =>
    pad.l + ((t - tMin) / Math.max(1, tMax - tMin)) * (W - pad.l - pad.r);
  const Y = (v: number) =>
    pad.t + (1 - v / vMax) * (H - pad.t - pad.b);

  // Сетка + подписи Y.
  ctx.font = "10px system-ui, sans-serif";
  ctx.textAlign = "right";

  for (let i = 0; i <= 3; i++) {
    const v = (vMax / 3) * i;
    const y = Y(v);
    ctx.strokeStyle = border;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(pad.l, y);
    ctx.lineTo(W - pad.r, y);
    ctx.stroke();
    ctx.fillStyle = muted;
    ctx.fillText(
      opts.yFormat ? opts.yFormat(v) : String(Math.round(v)),
      pad.l - 6,
      y + 3,
    );
  }

  // Подписи X (редкие).
  if (opts.xLabels) {
    ctx.textAlign = "center";
    for (const l of opts.xLabels) {
      ctx.fillStyle = muted;
      ctx.fillText(l.label, X(l.t), H - 6);
    }
  }

  // Серии.
  for (const s of series) {
    if (s.points.length === 0) continue;

    const sorted = [...s.points].sort((a, b) => a.t - b.t);

    if (s.fill) {
      ctx.beginPath();
      sorted.forEach((p, i) => {
        if (i === 0) ctx.moveTo(X(p.t), Y(p.v));
        else ctx.lineTo(X(p.t), Y(p.v));
      });
      ctx.lineTo(X(sorted[sorted.length - 1].t), Y(0));
      ctx.lineTo(X(sorted[0].t), Y(0));
      ctx.closePath();
      ctx.fillStyle = s.color + "33"; // полупрозрачная подложка
      ctx.fill();
    }

    ctx.beginPath();
    sorted.forEach((p, i) => {
      if (i === 0) ctx.moveTo(X(p.t), Y(p.v));
      else ctx.lineTo(X(p.t), Y(p.v));
    });
    ctx.strokeStyle = s.color;
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.stroke();
  }
}

/**
 * Рендерит горизонтальные bar-пропорции (provider streams и т.п.)
 * в DOM-контейнер. values — [name, value][].
 */
export function renderBars(
  container: HTMLElement,
  values: Array<{ name: string; value: number; color: string }>,
): void {
  container.innerHTML = "";

  const total = values.reduce((a, v) => a + Math.max(0, v.value), 0);

  if (total <= 0) {
    const d = document.createElement("div");
    d.className = "state";
    d.textContent = "No data";
    container.appendChild(d);
    return;
  }

  for (const v of values) {
    const pct = Math.max(0, v.value) / total * 100;

    const row = document.createElement("div");
    row.style.marginBottom = "10px";

    const head = document.createElement("div");
    head.style.cssText =
      "display:flex;justify-content:space-between;font-size:12.5px;margin-bottom:4px";

    const name = document.createElement("span");
    name.textContent = v.name;
    const val = document.createElement("span");
    val.className = "muted";
    val.textContent = pct.toFixed(1) + "%";
    head.append(name, val);

    const bar = document.createElement("div");
    bar.style.cssText =
      "height:6px;border-radius:3px;background:var(--chip);overflow:hidden";

    const fill = document.createElement("i");
    fill.style.cssText =
      "display:block;height:100%;border-radius:3px;width:" + pct.toFixed(1) + "%";
    fill.style.background = v.color;
    bar.appendChild(fill);

    row.append(head, bar);
    container.appendChild(row);
  }
}