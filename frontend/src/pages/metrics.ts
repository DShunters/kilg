// metrics.ts — страница Metrics: Grafana-style поиск метрик и
// построение графиков (AUD-37, фаза 4).
//
// Механика:
// - поиск по именам семейств (typeahead, как в Grafana Explore);
// - выбор серии (комбинация меток) — чекбоксы, мульти-серии;
// - график: canvas из charts.ts, точки накапливаются в память
//   с момента открытия (исторической series-БД у бэкенда нет —
//   честно документируем в UI);
// - режимы Raw / Rate (Rate — по двум снимкам, RateTracker);
// - опрос /metrics каждые 5s отдельным таймером.
//
// Защита от утечек (audit):
// - буфер точек capped (MAX_POINTS на серию, FIFO);
// - seriesStore capped (MAX_SERIES, FIFO по старым ключам);
// - таймер самоочистляется, когда DOM страницы исчез (навигция);
// - флаг sampling не допускает наложение опросов.

import { getText } from "../api.js";
import {
  parsePrometheus,
  RateTracker,
  labelsKey,
  type PrometheusData,
  type MetricType,
} from "../metrics.js";
import { renderLineChart, token, type Series, type Point } from "../charts.js";
import { esc, fmtNum } from "../dom.js";

const SAMPLE_MS = 5_000;
const MAX_POINTS = 2_000;
const MAX_SERIES = 200;
const DROPDOWN_MAX = 50;

/** Состояние страницы (переживает перерисовки роутера). */
interface PageState {
  query: string;
  family: string | null;
  series: Set<string>; // labelsKey выбранных серий
  mode: "raw" | "rate";
}

/** Серия в хранилище точек. */
interface StoredSeries {
  family: string;
  labels: Record<string, string>;
  type: MetricType;
  points: Point[];
  insertedAt: number;
}

const state: PageState = {
  query: "",
  family: null,
  series: new Set(),
  mode: "raw",
};

const seriesStore = new Map<string, StoredSeries>();
const rateTracker = new RateTracker();

let lastData: PrometheusData | null = null;
let sampleTimer: number | null = null;
let sampling = false;

/** Рендер страницы Metrics. */
export function renderMetricsPage(container: HTMLElement): void {
  container.innerHTML =
    '<div class="hero"><h2>Metrics</h2>' +
    '<div class="sub">Поиск метрик и графики (Grafana-style)</div>' +
    '<div class="tag">Many streams. One powerful river.</div></div>' +

    '<div class="card" style="margin-bottom:14px">' +
    '<div class="card-head"><h3>Поиск метрики</h3>' +
    '<span class="muted small">имя или часть имени, например: llamacpp или gpu</span></div>' +
    '<input id="mSearch" class="btn" style="width:100%" placeholder="Начните вводить имя метрики…" autocomplete="off">' +
    '<div id="mDropdown"></div></div>' +

    '<div class="card" id="mSeriesCard" style="margin-bottom:14px;display:none">' +
    '<div class="card-head"><h3 id="mSeriesTitle">Серии</h3>' +
    '<span><button class="btn" id="mAllBtn">все</button> ' +
    '<button class="btn" id="mNoneBtn">снять</button></span></div>' +
    '<div id="mSeriesList" style="max-height:220px;overflow-y:auto"></div></div>' +

    '<div class="card">' +
    '<div class="card-head"><h3 id="mChartTitle">График</h3>' +
    '<span class="ranges">' +
    '<button id="mRawBtn" data-mode="raw">Raw</button>' +
    '<button id="mRateBtn" data-mode="rate">Rate/s</button>' +
    "</span></div>" +
    '<div class="chart-box" style="height:300px"><canvas id="mChart"></canvas></div>' +
    '<div class="chart-legend" id="mLegend"></div>' +
    '<p class="muted small" id="mNote" style="margin-top:8px"></p>' +
    "</div>";

  bindControls(container);
  restoreSelection(container);
  startSampling();
}

/** Привязка обработчиков элементов страницы. */
function bindControls(container: HTMLElement): void {
  const search = container.querySelector<HTMLInputElement>("#mSearch");

  if (search) {
    search.value = state.query;
    search.addEventListener("input", () => {
      state.query = search.value;
      renderDropdown(container);
    });
    search.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") {
        const first = container.querySelector<HTMLButtonElement>(".m-item");
        first?.click();
      }
    });
  }

  container.querySelector("#mAllBtn")?.addEventListener("click", () => {
    if (!state.family || !lastData) return;
    for (const key of familySeriesKeys(state.family)) {
      state.series.add(key);
      ensureSeries(key);
    }
    renderSeriesList(container);
    updateChart(container);
  });

  container.querySelector("#mNoneBtn")?.addEventListener("click", () => {
    state.series.clear();
    renderSeriesList(container);
    updateChart(container);
  });

  container.querySelectorAll<HTMLButtonElement>("[data-mode]").forEach((b) => {
    b.addEventListener("click", () => {
      const mode = b.getAttribute("data-mode") === "rate" ? "rate" : "raw";
      if (mode === state.mode) return;
      state.mode = mode;
      // Точки Raw и Rate несмешиваем: перезапускаем накопление.
      for (const s of seriesStore.values()) s.points = [];
      updateModeButtons(container);
      void sampleNow(container);
    });
  });

  updateModeButtons(container);
}

/** Восстановление выбора после перерисовки (глобальный refresh). */
function restoreSelection(container: HTMLElement): void {
  if (state.family && lastData) {
    renderSeriesList(container);
  } else if (state.query) {
    renderDropdown(container);
  }
  updateChart(container);
  updateNote(container);
}

function updateModeButtons(container: HTMLElement): void {
  const raw = container.querySelector("#mRawBtn");
  const rate = container.querySelector("#mRateBtn");
  raw?.classList.toggle("active", state.mode === "raw");
  rate?.classList.toggle("active", state.mode === "rate");
}

/** Dropdown результатов поиска. */
function renderDropdown(container: HTMLElement): void {
  const dd = container.querySelector<HTMLElement>("#mDropdown");
  if (!dd) return;

  if (!lastData || state.query.trim() === "") {
    dd.innerHTML = "";
    return;
  }

  const q = state.query.trim().toLowerCase();
  const matches: Array<{ name: string; type: MetricType; count: number }> = [];

  for (const [name, fam] of lastData.families.entries()) {
    if (!name.toLowerCase().includes(q)) continue;
    matches.push({ name, type: fam.type, count: fam.samples.length });
    if (matches.length >= DROPDOWN_MAX) break;
  }

  if (matches.length === 0) {
    dd.innerHTML = '<div class="state">Метрика не найдена</div>';
    return;
  }

  dd.innerHTML = matches
    .map(
      (m) =>
        '<button class="m-item" data-family="' + esc(m.name) + '" style="display:flex;width:100%;text-align:left;padding:7px 10px;background:transparent;border:none;border-bottom:1px solid var(--border);color:var(--text)">' +
        '<code style="flex:1">' + esc(m.name) + "</code>" +
        '<span class="muted small">' + esc(m.type) + " · " + m.count + " серий</span></button>",
    )
    .join("");

  dd.querySelectorAll<HTMLButtonElement>(".m-item").forEach((b) => {
    b.addEventListener("click", () => {
      void selectFamily(b.getAttribute("data-family") ?? "", container);
    });
  });
}

/** Выбор семейства метрики: чекбоксы серий + первый снимок. */
async function selectFamily(
  family: string,
  container: HTMLElement,
): Promise<void> {
  state.family = family;
  state.series.clear();
  for (const key of familySeriesKeys(family)) {
    state.series.add(key);
    ensureSeries(key);
  }

  const search = container.querySelector<HTMLInputElement>("#mSearch");
  if (search) search.value = family;

  const dd = container.querySelector<HTMLElement>("#mDropdown");
  if (dd) dd.innerHTML = "";

  renderSeriesList(container);
  updateNote(container);
  await sampleNow(container);
}

/** Создание записи серии при выборе (иначе нечего накапливать). */
function ensureSeries(key: string): void {
  if (seriesStore.has(key) || !lastData || !state.family) return;

  const fam = lastData.families.get(state.family);
  if (!fam) return;

  for (const s of fam.samples) {
    if (state.family + "|" + labelsKey(s.labels) === key) {
      seriesStore.set(key, {
        family: state.family,
        labels: s.labels,
        type: fam.type,
        points: [],
        insertedAt: Date.now(),
      });
      return;
    }
  }
}

/** Ключи серий семейства из последних данных. */
function familySeriesKeys(family: string): string[] {
  if (!lastData) return [];
  const fam = lastData.families.get(family);
  if (!fam) return [];
  return fam.samples.map((s) => family + "|" + labelsKey(s.labels));
}

/** Список серий с чекбоксами. */
function renderSeriesList(container: HTMLElement): void {
  const card = container.querySelector<HTMLElement>("#mSeriesCard");
  const list = container.querySelector<HTMLElement>("#mSeriesList");
  const title = container.querySelector<HTMLElement>("#mSeriesTitle");

  if (!card || !list || !state.family || !lastData) return;

  card.style.display = "";
  if (title) title.textContent = "Серии: " + state.family;

  const fam = lastData.families.get(state.family);
  if (!fam || fam.samples.length === 0) {
    list.innerHTML = '<div class="state">Серий нет (Unavailable)</div>';
    return;
  }

  list.innerHTML = fam.samples
    .map((s) => {
      const key = state.family + "|" + labelsKey(s.labels);
      const checked = state.series.has(key) ? " checked" : "";
      return (
        '<label style="display:flex;gap:8px;align-items:center;padding:4px 0;font-size:12.5px">' +
        '<input type="checkbox" data-skey="' + esc(key) + '"' + checked + ">" +
        "<code>" + esc(formatLabels(s.labels) || "(без меток)") + "</code></label>"
      );
    })
    .join("");

  list.querySelectorAll<HTMLInputElement>("[data-skey]").forEach((cb) => {
    cb.addEventListener("change", () => {
      const key = cb.getAttribute("data-skey") ?? "";
      if (cb.checked) {
        state.series.add(key);
        ensureSeries(key);
      } else {
        state.series.delete(key);
      }
      updateChart(container);
      updateNote(container);
    });
  });
}

/** Метки в человекочитаемый вид. */
function formatLabels(labels: Record<string, string>): string {
  const keys = Object.keys(labels);
  if (keys.length === 0) return "";
  return keys
    .sort()
    .map((k) => k + '="' + labels[k] + '"')
    .join(", ");
}

/** Запуск таймера опроса (самоочистка при уходе со страницы). */
function startSampling(): void {
  stopSampling();
  sampleTimer = window.setInterval(() => {
    // Страница могла быть заменена роутером — чистим таймер.
    if (!document.getElementById("mChart")) {
      stopSampling();
      return;
    }
    void sampleNow(document.body);
  }, SAMPLE_MS);
}

function stopSampling(): void {
  if (sampleTimer !== null) {
    clearInterval(sampleTimer);
    sampleTimer = null;
  }
}

/** Немедленный опрос + накопление точек (без наложений). */
async function sampleNow(container: HTMLElement): Promise<void> {
  if (sampling) return;
  sampling = true;

  try {
    const text = await getText("/metrics", undefined);
    const data = parsePrometheus(text);
    lastData = data;

    sampleIntoStore(data);
    updateChart(container);
    updateNote(container);
  } catch {
    // Сеть/бэкенд недоступны — тихий пропуск, следующий тик
    // повторит. Ошибка видна по stagnating счётчику точек.
  } finally {
    sampling = false;
  }
}

/** Накопление точек по выбранным сериям (capped FIFO). */
function sampleIntoStore(data: PrometheusData): void {
  const now = Date.now();

  for (const [key, s] of seriesStore.entries()) {
    if (!state.series.has(key)) continue;

    const fam = data.families.get(s.family);
    if (!fam) continue;

    let value: number | null = null;

    if (state.mode === "rate") {
      value = rateTracker.rate(data, s.family, s.labels);
    } else {
      for (const sample of fam.samples) {
        if (sameLabels(sample.labels, s.labels)) {
          value = sample.value;
          break;
        }
      }
    }

    if (value === null) continue; // Unavailable — не подставляем ноль

    s.points.push({ t: now, v: value });
    if (s.points.length > MAX_POINTS) s.points.shift();
  }

  // FIFO-ограничение числа ключей (защита от разрастания карты).
  while (seriesStore.size > MAX_SERIES) {
    let oldestKey: string | null = null;
    let oldest = Infinity;
    for (const [k, s] of seriesStore) {
      if (s.insertedAt < oldest) {
        oldest = s.insertedAt;
        oldestKey = k;
      }
    }
    if (oldestKey === null) break;
    seriesStore.delete(oldestKey);
  }
}

/** Сравнение меток (строгое равенство множеств). */
function sameLabels(
  a: Record<string, string>,
  b: Record<string, string>,
): boolean {
  const ka = Object.keys(a);
  const kb = Object.keys(b);
  if (ka.length !== kb.length) return false;
  return ka.every((k) => a[k] === b[k]);
}

/** Перерисовка графика по накопленным точкам. */
function updateChart(container: HTMLElement): void {
  const canvas = container.querySelector<HTMLCanvasElement>("#mChart");
  if (!canvas) return;

  const colors = ["--primary", "--cyan", "--success", "--warning", "--error"];
  const series: Series[] = [];
  const legend = container.querySelector<HTMLElement>("#mLegend");
  let li = 0;

  for (const [key, s] of seriesStore) {
    if (!state.series.has(key)) continue;

    series.push({
      name: formatLabels(s.labels) || s.family,
      color: token(colors[li % colors.length]),
      points: s.points,
      fill: series.length === 0 && s.points.length > 0,
    });

    li++;
  }

  renderLineChart(canvas, series, {
    yFormat: (v) => fmtNum(v),
  });

  if (legend) {
    legend.innerHTML = series
      .map(
        (s) =>
          '<span><i style="background:' + s.color + '"></i>' +
          esc(s.name) + "</span>",
      )
      .join("");
  }
}

/** Примечание под графиком (честные состояния). */
function updateNote(container: HTMLElement): void {
  const note = container.querySelector<HTMLElement>("#mNote");
  if (!note) return;

  if (!state.family) {
    note.textContent =
      "Найдите метрику через поиск — график пострится сразу после выбора серии. Данные накапливаются с момента открытия (исторической БД метрик у бэкенда нет).";
    return;
  }

  let total = 0;
  let missing = 0;

  for (const [key, s] of seriesStore) {
    if (!state.series.has(key)) continue;
    total += s.points.length;
    if (s.points.length === 0) missing++;
  }

  let txt =
    "Серий выбрано: " + state.series.size +
    " · точек: " + total +
    " · окно: с момента открытия страницы";

  if (state.mode === "rate") {
    txt += " · Rate: точки появляются со второго снимка (интервал 5s)";
  }

  if (missing > 0) {
    txt += " · " + missing + " серий без данных (Unavailable — метрика не экспортируется для этих меток)";
  }

  note.textContent = txt;
}