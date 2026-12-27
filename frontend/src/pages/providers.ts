// providers.ts — страница Providers (AUD-37, фаза 5).
//
// Реальные данные:
// - GET /v1/models — модели провайдеров + context window
//   (additive-поля provider/context_length);
// - GET /metrics — nvidia_gpu_* (температура, утилизация,
//   питание, память, энергия, стоимость, вентилятор),
//   llamacpp:* (обработка, токены, скорость),
//   provider_metrics_up/errors/last_scrape (доступность).
//
// Пороги — thresholds.ts (подсветка, не подмена данных).
// Скорость токенов — RateTracker (нужны два снимка; первый
// рендер честно показывает «—»).

import { get, getText, ApiError } from "../api.js";
import {
  parsePrometheus,
  sumMetric,
  samplesOf,
  RateTracker,
  type PrometheusData,
} from "../metrics.js";
import { esc, fmtNum } from "../dom.js";
import {
  classify,
  THRESHOLDS,
  levelClass,
  fmtContext,
  isStale,
  type Level,
} from "../thresholds.js";
import type { ModelsList, ModelInfo } from "../types.js";

/** Трекер скорости (между рендерами). */
const tracker = new RateTracker();

/** Оповещение для баннера. */
interface Alert {
  level: "warn" | "crit";
  text: string;
}

/** Агрегированные GPU-метрики провайдера. */
interface GpuAgg {
  temp: number | null;
  util: number | null;
  powerDraw: number | null;
  powerLimit: number | null;
  memUsed: number | null;
  memTotal: number | null;
  energyKwh: number | null;
  cost: number | null;
  currency: string;
  fan: number | null;
  name: string;
}

/** Рендер страницы Providers. */
export async function renderProviders(
  container: HTMLElement,
): Promise<void> {
  container.innerHTML =
    '<div class="hero"><h2>Providers</h2>' +
    '<div class="sub">Модели, GPU и llama.cpp метрики провайдеров</div></div>' +
    '<div id="alerts"></div>' +
    '<div id="provGrid"><div class="card"><div class="state">' +
    '<span class="spinner"></span> Загрузка…</div></div></div>';

  const results = await Promise.allSettled([
    get<ModelsList>("/v1/models"),
    getText("/metrics"),
  ]);

  const mRes = results[0];
  const xRes = results[1];

  if (xRes.status === "rejected") {
    renderError(xRes.reason);
    return;
  }

  const data = parsePrometheus(xRes.value);
  const models = mRes.status === "fulfilled" ? mRes.value.data : [];
  const alerts: Alert[] = [];

  if (mRes.status === "rejected") {
    alerts.push({
      level: "warn",
      text: "Список моделей недоступен: " + msg(mRes.reason),
    });
  }

  collectAvailabilityAlerts(data, alerts);

  const grid = document.getElementById("provGrid");
  if (!grid) return;
  grid.innerHTML = "";

  const byProvider = groupByProvider(models);
  const names = providerNames(byProvider, data);

  for (const name of names) {
    grid.appendChild(
      renderProviderCard(name, byProvider.get(name) ?? [], data, alerts),
    );
  }

  renderAlerts(alerts);
}

/** Ошибка загрузки метрик. */
function renderError(e: unknown): void {
  const grid = document.getElementById("provGrid");
  if (!grid) return;

  grid.innerHTML =
    '<div class="card"><div class="state err">' +
    esc("Не удалось загрузить метрики: " + msg(e)) +
    "</div></div>";
}

function msg(e: unknown): string {
  return e instanceof ApiError && e.status === 0
    ? "сервис недоступен"
    : e instanceof Error ? e.message : String(e);
}

/** Группировка моделей по провайдеру. */
function groupByProvider(
  models: ModelInfo[],
): Map<string, ModelInfo[]> {
  const out = new Map<string, ModelInfo[]>();

  for (const m of models) {
    const p = m.provider || "unknown";
    const list = out.get(p) ?? [];
    list.push(m);
    out.set(p, list);
  }

  return out;
}

/** Имена провайдеров: из моделей + из метрик (provider label). */
function providerNames(
  byProvider: Map<string, ModelInfo[]>,
  data: PrometheusData,
): string[] {
  const names = new Set<string>(byProvider.keys());

  for (const famName of [
    "nvidia_gpu_temperature_celsius",
    "llamacpp:requests_processing",
  ]) {
    const fam = data.families.get(famName);
    for (const s of fam?.samples ?? []) {
      if (s.labels["provider"]) names.add(s.labels["provider"]);
    }
  }

  const order = ["heavy", "litellm", "ollama"];
  const sorted = Array.from(names).sort((a, b) => {
    const ia = order.indexOf(a);
    const ib = order.indexOf(b);
    return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
  });

  return sorted;
}

/** Алерты доступности targets (provider_metrics_up). */
function collectAvailabilityAlerts(
  data: PrometheusData,
  alerts: Alert[],
): void {
  const ups = samplesOf(data, "provider_metrics_up");

  for (const s of ups) {
    if (s.value >= 1) continue;

    const provider = s.labels["provider"] ?? "?";
    const url = s.labels["url"] ?? "";
    const errSum = sumMetric(data, "provider_metrics_scrape_errors_total", {
      provider,
      url,
    });

    alerts.push({
      level: "crit",
      text:
        "Провайдер " + provider + ": метрики недоступны (" + url + ")" +
        (errSum && errSum > 0 ? ", ошибок: " + Math.round(errSum) : ""),
    });
  }

  // Устаревание снимков.
  const last = samplesOf(data, "provider_metrics_last_scrape_timestamp_seconds");
  const now = Date.now() / 1000;

  for (const s of last) {
    if (s.value <= 0) continue;

    const age = now - s.value;
    if (!isStale(age)) continue;

    alerts.push({
      level: "warn",
      text:
        "Провайдер " + (s.labels["provider"] ?? "?") +
        ": снимок метрик устарел (" + Math.round(age) + "s)",
    });
  }
}

/** Карточка провайдера. */
function renderProviderCard(
  name: string,
  models: ModelInfo[],
  data: PrometheusData,
  alerts: Alert[],
): HTMLElement {
  const card = document.createElement("div");
  card.className = "card";
  card.style.marginBottom = "14px";

  const gpu = aggregateGpu(name, data);
  const up = providerUp(name, data);

  // Бейдж доступности.
  let upBadge: string;
  if (up === null) {
    upBadge = '<span class="badge">metrics: no data</span>';
  } else if (up >= 1) {
    upBadge = '<span class="badge ok">metrics: ok</span>';
  } else {
    upBadge = '<span class="badge err">metrics: down</span>';
  }

  let html =
    '<div class="card-head"><h3>' + esc(name) + " " + upBadge + "</h3>" +
    (gpu.name ? '<span class="muted small">' + esc(gpu.name) + "</span>" : "") +
    "</div>";

  // GPU-плитки.
  if (gpu.temp === null && gpu.util === null && gpu.memUsed === null) {
    html +=
      '<div class="state">GPU-метрики недоступны (exporter не ' +
      "экспортирует nvidia_gpu_* для этого провайдера)</div>";
  } else {
    html += '<div class="tile-grid">' + gpuTiles(gpu, alerts, name) + "</div>";
  }

  // llama.cpp плитки.
  const lcHtml = llamacppTiles(name, data);
  if (lcHtml) {
    html +=
      '<div class="card-head" style="margin-top:14px"><h3>llama.cpp</h3></div>' +
      '<div class="tile-grid">' + lcHtml + "</div>";
  }

  // Таблица моделей.
  if (models.length > 0) {
    html +=
      '<div class="card-head" style="margin-top:14px"><h3>Модели</h3></div>' +
      '<table class="data"><thead><tr><th>ID</th><th>Контекст</th></tr></thead><tbody>' +
      models
        .map(
          (m) =>
            "<tr><td style=\"word-break:break-all\">" + esc(m.id) +
            "</td><td>" + esc(fmtContext(m.context_length)) + "</td></tr>",
        )
        .join("") +
      "</tbody></table>";
  } else {
    html += '<p class="muted small" style="margin-top:10px">Модели не зарегистрированы</p>';
  }

  card.innerHTML = html;
  return card;
}

/** Агрегация GPU-метрик провайдера (несколько GPU → sum/max). */
function aggregateGpu(name: string, data: PrometheusData): GpuAgg {
  const maxOf = (metric: string): number | null => {
    const s = samplesOf(data, metric, { provider: name });
    if (s.length === 0) return null;
    return Math.max(...s.map((x) => x.value));
  };

  const sumOf = (metric: string): number | null =>
    sumMetric(data, metric, { provider: name });

  const costSamples = samplesOf(data, "nvidia_gpu_energy_cost_total", {
    provider: name,
  });
  const currency = costSamples[0]?.labels["currency"] ?? "";
  const nameSamples = samplesOf(data, "nvidia_gpu_temperature_celsius", {
    provider: name,
  });

  return {
    temp: maxOf("nvidia_gpu_temperature_celsius"),
    util: maxOf("nvidia_gpu_utilization_percent"),
    powerDraw: sumOf("nvidia_gpu_power_draw_watts"),
    powerLimit: sumOf("nvidia_gpu_power_limit_watts"),
    memUsed: sumOf("nvidia_gpu_memory_used_mib"),
    memTotal: sumOf("nvidia_gpu_memory_total_mib"),
    energyKwh: sumOf("nvidia_gpu_energy_consumption_kwh_total"),
    cost: costSamples.length
      ? costSamples.reduce((a, s) => a + s.value, 0)
      : null,
    currency,
    fan: maxOf("nvidia_gpu_fan_speed_percent"),
    name: nameSamples[0]?.labels["name"] ?? "",
  };
}

/** Плитки GPU с пороговой подсветкой. */
function gpuTiles(
  gpu: GpuAgg,
  alerts: Alert[],
  provider: string,
): string {
  const tiles: string[] = [];

  const push = (
    label: string,
    value: string,
    level: Level,
    sub?: string,
  ) => {
    tiles.push(
      '<div class="tile ' + levelClass(level) + '">' +
      '<div class="tile-lbl">' + esc(label) + "</div>" +
      '<div class="tile-val">' + esc(value) + "</div>" +
      (sub ? '<div class="tile-sub">' + esc(sub) + "</div>" : "") +
      "</div>",
    );
  };

  // Температура.
  const tempLvl = classify(gpu.temp, THRESHOLDS.temp);
  push("Температура", gpu.temp === null ? "—" : gpu.temp.toFixed(0) + "°C", tempLvl,
    "порог " + THRESHOLDS.temp.join("/"));
  if (tempLvl === "crit") {
    alerts.push({
      level: "crit",
      text: provider + ": температура GPU " + gpu.temp?.toFixed(0) + "°C ≥ " + THRESHOLDS.temp[1],
    });
  }

  // Утилизация.
  const utilLvl = classify(gpu.util, THRESHOLDS.util);
  push("Утилизация", gpu.util === null ? "—" : gpu.util.toFixed(0) + "%", utilLvl);
  if (utilLvl === "crit") {
    alerts.push({
      level: "warn",
      text: provider + ": утилизация GPU " + gpu.util?.toFixed(0) + "%",
    });
  }

  // Питание (draw/limit).
  let powerLvl: Level = "na";
  let powerVal = "—";
  if (gpu.powerDraw !== null && gpu.powerLimit && gpu.powerLimit > 0) {
    const pct = (gpu.powerDraw / gpu.powerLimit) * 100;
    powerLvl = classify(pct, THRESHOLDS.power);
    powerVal = gpu.powerDraw.toFixed(0) + " / " + gpu.powerLimit.toFixed(0) + " W";
  } else if (gpu.powerDraw !== null) {
    powerVal = gpu.powerDraw.toFixed(0) + " W";
    powerLvl = "ok";
  }
  push("Питание", powerVal, powerLvl, "draw / limit");

  // Память.
  let memLvl: Level = "na";
  let memVal = "—";
  let memPct: number | null = null;
  if (gpu.memUsed !== null && gpu.memTotal && gpu.memTotal > 0) {
    memPct = (gpu.memUsed / gpu.memTotal) * 100;
    memLvl = classify(memPct, THRESHOLDS.mem);
    memVal = fmtNum(gpu.memUsed) + " / " + fmtNum(gpu.memTotal) + " MiB";
  } else if (gpu.memUsed !== null) {
    memVal = fmtNum(gpu.memUsed) + " MiB";
    memLvl = "ok";
  }
  push("Память", memVal + (memPct !== null ? " (" + memPct.toFixed(0) + "%)" : ""), memLvl);
  if (memLvl === "crit") {
    alerts.push({
      level: "crit",
      text: provider + ": память GPU " + memPct?.toFixed(0) + "% ≥ " + THRESHOLDS.mem[1],
    });
  }

  // Энергия и стоимость.
  push("Энергия", gpu.energyKwh === null ? "—" : gpu.energyKwh.toFixed(3) + " kWh", "ok", "с момента старта exporter'а");
  push("Стоимость", gpu.cost === null ? "—" : gpu.cost.toFixed(2) + " " + (gpu.currency || ""), "ok", "энергетические затраты");

  // Вентилятор.
  const fanLvl = classify(gpu.fan, THRESHOLDS.fan);
  push("Вентилятор", gpu.fan === null ? "—" : gpu.fan.toFixed(0) + "%", fanLvl);

  return tiles.join("");
}

/** Плитки llama.cpp. */
function llamacppTiles(
  provider: string,
  data: PrometheusData,
): string {
  const processing = sumMetric(data, "llamacpp:requests_processing", { provider });
  const deferred = sumMetric(data, "llamacpp:requests_deferred", { provider });
  const promptTokens = sumMetric(data, "llamacpp:prompt_tokens_total", { provider });
  const predictedTokens = sumMetric(data, "llamacpp:tokens_predicted_total", { provider });

  if (processing === null && promptTokens === null) return "";

  const tiles: string[] = [];

  const push = (label: string, value: string, level: Level = "ok") => {
    tiles.push(
      '<div class="tile ' + levelClass(level) + '">' +
      '<div class="tile-lbl">' + esc(label) + "</div>" +
      '<div class="tile-val">' + esc(value) + "</div></div>",
    );
  };

  push("В обработке", processing === null ? "—" : String(Math.round(processing)));

  const defLvl = deferred !== null && deferred > 0 ? "warn" : "ok";
  push("Отложено", deferred === null ? "—" : String(Math.round(deferred)), defLvl);

  push("Prompt tokens", promptTokens === null ? "—" : fmtNum(promptTokens));
  push("Predicted tokens", predictedTokens === null ? "—" : fmtNum(predictedTokens));

  // Скорость: rate по tokens_predicted_total (нужны 2 снимка).
  const speed = tracker.rate(data, "llamacpp:tokens_predicted_total", { provider });
  push("Скорость", speed === null ? "—" : speed.toFixed(1) + " tok/s", "ok");

  return tiles.join("");
}

/** Доступность провайдера: min по targets (null — нет series). */
function providerUp(name: string, data: PrometheusData): number | null {
  const s = samplesOf(data, "provider_metrics_up", { provider: name });
  if (s.length === 0) return null;
  return Math.min(...s.map((x) => x.value));
}

/** Баннер оповещений. */
function renderAlerts(alerts: Alert[]): void {
  const el = document.getElementById("alerts");
  if (!el) return;

  if (alerts.length === 0) {
    el.innerHTML = "";
    return;
  }

  el.innerHTML =
    '<div class="card" style="margin-bottom:14px;border-color:var(--warning)">' +
    '<div class="card-head"><h3>Оповещения (' + alerts.length + ")</h3></div>" +
    alerts
      .map(
        (a) =>
          '<div class="alert-row ' + (a.level === "crit" ? "crit" : "warn") + '">' +
          '<span class="dot ' + (a.level === "crit" ? "err" : "warn") + '"></span>' +
          esc(a.text) + "</div>",
      )
      .join("") +
    "</div>";
}