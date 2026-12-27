// traffic.ts — страница Traffic Flow (AUD-37, фаза 4).
//
// Визуализация потоков запросов: Clients → KILG → две ветки
// (Direct / Kafka→Worker) → Providers. Все значения — реальные
// из /metrics gateway + /ui/api/worker-metrics.
//
// Ограничение (capability matrix AUD-37): split direct/heavy не
// метрируется напрямую — heavy-ветка = kafka_publish_total{topic=
// "llm.requests"} (gateway публикует только heavy-запросы),
// direct-ветка = terminal outcomes минус heavy (аппроксимация —
// помечено в UI).

import { getText, ApiError } from "../api.js";
import {
  parsePrometheus,
  sumMetric,
  histogramQuantile,
  type PrometheusData,
} from "../metrics.js";
import { fmtNum, fmtDur, esc } from "../dom.js";
import { navigate } from "../router.js";

/** Данные потока для рендера. */
interface FlowData {
  total: number | null;
  heavy: number | null;
  direct: number | null;
  active: number | null;
  pubErrors: number | null;
  queueP50: number | null;
  queueP95: number | null;
  disconnects: number | null;
  reconnects: number | null;
  replayed: number | null;
  lag: number | null;
  providers: Array<{ name: string; value: number }>;
}

/** Рендер страницы Traffic Flow. */
export async function renderTraffic(
  container: HTMLElement,
): Promise<void> {
  container.innerHTML =
    '<div class="hero"><h2>Traffic Flow</h2>' +
    '<div class="sub">Потоки запросов: direct и Kafka-ветка</div></div>' +
    '<div class="card"><div class="state"><span class="spinner"></span> Загрузка…</div></div>';

  const results = await Promise.allSettled([
    getText("/metrics"),
    getText("/ui/api/worker-metrics"),
  ]);

  const mRes = results[0];

  if (mRes.status === "rejected") {
    const el = container.querySelector<HTMLElement>(".card");
    if (el) {
      el.innerHTML =
        '<div class="state err">Метрики недоступны: ' +
        esc(mRes.reason instanceof ApiError && mRes.reason.status === 0
          ? "сервис недоступен"
          : String(mRes.reason)) +
        "</div>";
    }
    return;
  }

  const data = parsePrometheus(mRes.value);

  // Worker-метрики опциональны (lag) — при ошибке просто нет lag.
  let workerLag: number | null = null;
  if (results[1].status === "fulfilled") {
    const wData = parsePrometheus(results[1].value);
    workerLag = sumMetric(wData, "kafka_consumer_lag");
  }

  const flow = collectFlow(data, workerLag);
  renderFlow(container, flow);
}

/** Сбор реальных значений потока. */
function collectFlow(
  data: PrometheusData,
  workerLag: number | null,
): FlowData {
  const completed = sumMetric(data, "llm_requests_total", { status: "completed" });
  const failed = sumMetric(data, "llm_requests_total", { status: "failed" });

  const total =
    completed === null && failed === null
      ? null
      : (completed ?? 0) + (failed ?? 0);

  // heavy-ветка: gateway публикует в llm.requests только heavy.
  const heavy = sumMetric(data, "kafka_publish_total", {
    topic: "llm.requests",
  });

  // direct — аппроксимация: terminal минус heavy-публикации.
  const direct =
    total !== null && heavy !== null ? Math.max(0, total - heavy) : null;

  const genFam = data.families.get("llm_queue_duration_seconds");
  const providers = collectProviders(data);

  return {
    total,
    heavy,
    direct,
    active: sumMetric(data, "llm_requests_active"),
    pubErrors: sumMetric(data, "kafka_publish_errors_total"),
    queueP50: histogramQuantile(genFam, 0.5),
    queueP95: histogramQuantile(genFam, 0.95),
    disconnects: sumMetric(data, "llm_client_disconnects_total"),
    reconnects: sumMetric(data, "llm_reconnects_total"),
    replayed: sumMetric(data, "llm_replayed_events_total"),
    lag: workerLag,
    providers,
  };
}

/** Терминальные итоги по провайдерам. */
function collectProviders(
  data: PrometheusData,
): Array<{ name: string; value: number }> {
  const out = new Map<string, number>();
  const fam = data.families.get("llm_requests_total");

  if (!fam) return [];

  for (const s of fam.samples) {
    if (s.labels["status"] !== "completed" && s.labels["status"] !== "failed") {
      continue;
    }
    const p = s.labels["provider"] ?? "unknown";
    out.set(p, (out.get(p) ?? 0) + s.value);
  }

  return Array.from(out.entries())
    .sort((a, b) => b[1] - a[1])
    .map(([name, value]) => ({ name, value }));
}

/** Рендер SVG-диаграммы + таблиц. */
function renderFlow(container: HTMLElement, f: FlowData): void {
  container.innerHTML =
    '<div class="hero"><h2>Traffic Flow</h2>' +
    '<div class="sub">Потоки запросов: direct и Kafka-ветка</div>' +
    '<div class="tag">split direct/heavy — аппроксимация (см. capability matrix AUD-37)</div></div>' +
    flowDiagram(f) +
    '<div class="grid kpi" style="margin-top:14px">' +
    statCard("Всего запросов", f.total, "terminal outcomes") +
    statCard("Активные сейчас", f.active, "llm_requests_active") +
    statCard("Kafka-ветка (heavy)", f.heavy, "kafka_publish_total{llm.requests}") +
    statCard("Direct-ветка", f.direct, "аппроксимация: total − heavy") +
    "</div>" +
    '<div class="grid row-2" style="margin-top:14px">' +
    '<div class="card"><div class="card-head"><h3>Очереди и SSE</h3></div>' +
    queueTable(f) + "</div>" +
    '<div class="card" id="trafficProvCard" style="cursor:pointer" title="Открыть Providers">' +
    '<div class="card-head"><h3>Провайдеры (terminal)</h3></div>' +
    providerBars(f) + "</div></div>";

  document.getElementById("trafficProvCard")?.addEventListener("click", () => {
    navigate("/providers");
  });
}

/** SVG-диаграмма потоков. */
function flowDiagram(f: FlowData): string {
  const heavyVal = f.heavy === null ? "нет данных" : fmtNum(f.heavy);
  const directVal = f.direct === null ? "нет данных" : fmtNum(f.direct);
  const totalVal = f.total === null ? "нет данных" : fmtNum(f.total);
  const activeVal = f.active === null ? "—" : fmtNum(f.active);
  const lagVal = f.lag === null ? "нет данных" : fmtNum(f.lag);

  const providersText = f.providers.length > 0
    ? f.providers.map((p) => p.name + " " + fmtNum(p.value)).join(" · ")
    : "нет данных";

  return (
    '<div class="card"><div class="card-head"><h3>Схема потоков</h3></div>' +
    '<svg viewBox="0 0 900 300" style="width:100%;height:auto" role="img" aria-label="Схема потоков запросов">' +
    '<defs><marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto"><path d="M0 0 L8 4 L0 8 z" fill="var(--border)"/></marker></defs>' +
    // Clients
    node(20, 110, 130, 70, "Clients", totalVal + " всего", "var(--text)") +
    // Gateway
    node(230, 95, 170, 100, "KILG Gateway", activeVal + " активных", "var(--primary)") +
    // Direct branch
    node(500, 30, 150, 60, "Direct", directVal, "var(--success)") +
    // Kafka branch
    node(500, 120, 150, 60, "Kafka → Worker", heavyVal + " · lag " + lagVal, "var(--warning)") +
    // Providers
    node(720, 75, 160, 70, "Providers", "terminal-итоги", "var(--cyan)") +
    // Edges
    edge(150, 145, 230, 145, totalVal) +
    edge(400, 120, 500, 60, directVal) +
    edge(400, 170, 500, 150, heavyVal) +
    edge(650, 60, 720, 95, "") +
    edge(650, 150, 720, 125, "") +
    // Providers detail
    '<text x="720" y="170" fill="var(--text-2)" font-size="11">' + esc(providersText.slice(0, 60)) + "</text>" +
    "</svg></div>"
  );
}

/** Узел диаграммы. */
function node(
  x: number, y: number, w: number, h: number,
  title: string, subtitle: string, color: string,
): string {
  return (
    '<g><rect x="' + x + '" y="' + y + '" width="' + w + '" height="' + h +
    '" rx="10" fill="var(--bg-2)" stroke="' + color + '" stroke-width="1.5"/>' +
    '<text x="' + (x + w / 2) + '" y="' + (y + 24) + '" text-anchor="middle" fill="var(--text)" font-size="13" font-weight="700">' + esc(title) + "</text>" +
    '<text x="' + (x + w / 2) + '" y="' + (y + 44) + '" text-anchor="middle" fill="var(--text-2)" font-size="11">' + esc(subtitle) + "</text></g>"
  );
}

/** Связь диаграммы. */
function edge(x1: number, y1: number, x2: number, y2: number, label: string): string {
  const mx = (x1 + x2) / 2;
  const my = (y1 + y2) / 2;
  const labelEl = label
    ? '<text x="' + mx + '" y="' + (my - 6) + '" text-anchor="middle" fill="var(--text-2)" font-size="10">' + esc(label) + "</text>"
    : "";
  return (
    '<path d="M' + x1 + " " + y1 + " C" + mx + " " + y1 + ", " + mx + " " + y2 + ", " + x2 + " " + y2 +
    '" stroke="var(--border)" stroke-width="2" fill="none" marker-end="url(#arr)"/>' + labelEl
  );
}

/** Таблица очередей/SSE. */
function queueTable(f: FlowData): string {
  const rows: Array<[string, string]> = [
    ["Очередь P50 (llm_queue_duration)", f.queueP50 === null ? "Unavailable" : fmtDur(f.queueP50)],
    ["Очередь P95", f.queueP95 === null ? "Unavailable" : fmtDur(f.queueP95)],
    ["Kafka publish errors", f.pubErrors === null ? "Unavailable" : fmtNum(f.pubErrors)],
    ["Client disconnects", f.disconnects === null ? "Unavailable" : fmtNum(f.disconnects)],
    ["SSE reconnects", f.reconnects === null ? "Unavailable" : fmtNum(f.reconnects)],
    ["Replayed events", f.replayed === null ? "Unavailable" : fmtNum(f.replayed)],
    ["Consumer lag (worker)", f.lag === null ? "Unavailable (worker)" : fmtNum(f.lag)],
  ];

  return (
    '<table class="data"><tbody>' +
    rows.map((r) => "<tr><td>" + esc(r[0]) + "</td><td>" + esc(r[1]) + "</td></tr>").join("") +
    "</tbody></table>"
  );
}

/** Бар-пропорции провайдеров (DOM, как на dashboard). */
function providerBars(f: FlowData): string {
  if (f.providers.length === 0) {
    return '<div class="state">Unavailable: llm_requests_total не экспортируется</div>';
  }

  const total = f.providers.reduce((a, p) => a + p.value, 0);
  const colors = ["var(--primary)", "var(--cyan)", "var(--success)", "var(--warning)", "var(--error)"];

  return f.providers
    .map((p, i) => {
      const pct = total > 0 ? (p.value / total) * 100 : 0;
      return (
        '<div style="margin-bottom:10px">' +
        '<div style="display:flex;justify-content:space-between;font-size:12.5px;margin-bottom:4px"><span>' + esc(p.name) + "</span>" +
        '<span class="muted">' + fmtNum(p.value) + " (" + pct.toFixed(1) + "%)</span></div>" +
        '<div style="height:6px;border-radius:3px;background:var(--chip);overflow:hidden"><i style="display:block;height:100%;width:' + pct.toFixed(1) + "%;background:" + colors[i % colors.length] + '"></i></div></div>'
      );
    })
    .join("");
}

/** KPI-карточка потока. */
function statCard(label: string, value: number | null, sub: string): string {
  return (
    '<div class="card stat"><div><div class="lbl">' + esc(label) + "</div>" +
    '<div class="val">' + esc(value === null ? "—" : fmtNum(value)) + "</div>" +
    '<div class="delta">' + esc(sub) + "</div></div></div>"
  );
}