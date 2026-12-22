// dashboard.ts — мониторинг-дашборд KILG (AUD-37, фаза 3).
//
// Источники (реальные, без фиктивных данных):
// - GET /metrics — Prometheus exposition (парсер metrics.ts);
// - GET /v1/jobs — active jobs;
// - rate-трекер: скорость счётчиков считается по двум снимкам —
//   на первом опросе rate недоступен («Unavailable», не ноль).
//
// График throughput накапливается в памяти с момента открытия
// UI (исторической series-БД у бэкенда нет — честно документируем).
import { getText, get, ApiError } from "../api.js";
import { parsePrometheus, RateTracker, sumMetric, histogramQuantile, } from "../metrics.js";
import { renderLineChart, renderBars, token } from "../charts.js";
import { fmtNum, fmtDur, esc } from "../dom.js";
import { navigate } from "../router.js";
/** Трекер rate-счётчиков (состояние между рендерами). */
const tracker = new RateTracker();
/** Буфер throughput (terminal outcomes rate), точки msepoch→req/s. */
const throughputBuffer = [];
const BUFFER_CAP = 720; // ~2 часа при refresh 10s
const ICONS = {
    requests: "M21 11.5a8.5 8.5 0 0 1-8.5 8.5c-1.3 0-2.6-.3-3.7-.8L3 21l1.8-5.8A8.5 8.5 0 1 1 21 11.5z",
    success: "M22 11.08V12a10 10 0 1 1-5.93-9.14M22 4 12 14.01l-3-3",
    latency: "M12 22a10 10 0 1 1 0-20 10 10 0 0 1 0 20zM12 6v6l4 2",
    active: "M4 4h16v16H4zM9 9h6v6H9z",
    error: "M12 9v4M12 17h.01M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z",
    kafka: "M4 6h16M4 12h16M4 18h16M8 6v12",
};
/** Рендер дашборда. */
export async function renderDashboard(container) {
    container.innerHTML =
        '<div class="hero"><h2>KILG</h2>' +
            '<div class="sub">Kafka Interference LLM Gateway</div>' +
            '<div class="tag">Many streams. One powerful river.</div></div>' +
            '<div class="grid kpi" id="kpis">' + kpiSkeleton() + "</div>" +
            '<div class="grid row-2" style="margin-top:14px">' +
            '<div class="card"><div class="card-head"><h3>Request Throughput</h3>' +
            '<span class="muted small">накапливается с момента открытия UI</span></div>' +
            '<div class="chart-box"><canvas id="throughputChart"></canvas></div>' +
            '<div class="chart-legend"><span><i style="background:var(--primary)"></i>terminal outcomes/s</span></div></div>' +
            '<div class="card" id="provCard" style="cursor:pointer" title="Открыть Providers">' +
            '<div class="card-head"><h3>Provider Streams</h3></div>' +
            '<div id="provBars"><div class="state"><span class="spinner"></span></div></div>' +
            '<p class="muted small" style="margin-top:8px">доли llm_requests_total с момента старта бэкенда</p>' +
            "</div></div>";
    document.getElementById("provCard")?.addEventListener("click", () => {
        navigate("/providers");
    });
    let data;
    let jobs = null;
    let workerLag = null;
    const alerts = [];
    try {
        const results = await Promise.allSettled([
            getText("/metrics"),
            get("/v1/jobs"),
            getText("/ui/api/worker-metrics"),
        ]);
        const mRes = results[0];
        const jRes = results[1];
        const wRes = results[2];
        if (mRes.status === "rejected") {
            renderKpiError(mRes.reason);
            return;
        }
        data = parsePrometheus(mRes.value);
        if (jRes.status === "fulfilled")
            jobs = jRes.value;
        if (wRes.status === "fulfilled") {
            const wData = parsePrometheus(wRes.value);
            workerLag = sumMetric(wData, "kafka_consumer_lag");
        }
        else {
            alerts.push({
                level: "warn",
                text: "Worker-метрики недоступны (kafka_consumer_lag): " +
                    (wRes.reason instanceof Error ? wRes.reason.message : "неизвестная ошибка"),
            });
        }
    }
    catch (e) {
        renderKpiError(e);
        return;
    }
    // Алерты доступности провайдеров (provider_metrics_up=0).
    collectProviderAlerts(data, alerts);
    // Честное состояние «нет трафика».
    const anyRequests = data.families.has("llm_requests_total");
    if (!anyRequests) {
        alerts.push({
            level: "warn",
            text: "Запросов с момента старта шлюза ещё не было — счётчики " +
                "llm_requests_total и гистограмма латентности появятся после первого запроса.",
        });
    }
    const kpis = computeKpis(data, jobs, workerLag);
    renderKpis(kpis);
    renderDashAlerts(alerts);
    renderThroughput(data);
    renderProviderStreams(data);
}
/** Алерты provider_metrics_up=0. */
function collectProviderAlerts(data, alerts) {
    const fam = data.families.get("provider_metrics_up");
    if (!fam)
        return;
    for (const s of fam.samples) {
        if (s.value >= 1)
            continue;
        alerts.push({
            level: "crit",
            text: "Провайдер " + (s.labels["provider"] ?? "?") +
                ": метрики недоступны (" + (s.labels["url"] ?? "") + ")",
        });
    }
}
/** Баннер оповещений дашборда. */
function renderDashAlerts(alerts) {
    const kpis = document.getElementById("kpis");
    if (!kpis || alerts.length === 0)
        return;
    const box = document.createElement("div");
    box.className = "card";
    box.style.cssText = "margin-top:14px;border-color:var(--warning)";
    box.innerHTML =
        '<div class="card-head"><h3>Оповещения (' + alerts.length + ")</h3></div>" +
            alerts
                .map((a) => '<div class="alert-row ' + (a.level === "crit" ? "crit" : "warn") + '">' +
                '<span class="dot ' + (a.level === "crit" ? "err" : "warn") + '"></span>' +
                esc(a.text) + "</div>")
                .join("");
    kpis.parentNode?.insertBefore(box, kpis.nextSibling);
}
/** KPI из данных. */
function computeKpis(data, jobs, workerLag) {
    const completed = sumMetric(data, "llm_requests_total", { status: "completed" });
    const failed = sumMetric(data, "llm_requests_total", { status: "failed" });
    const totalTerminal = completed !== null || failed !== null
        ? (completed ?? 0) + (failed ?? 0)
        : null;
    const successRate = totalTerminal && totalTerminal > 0 && completed !== null
        ? (completed / totalTerminal) * 100
        : null;
    const genFam = data.families.get("llm_generation_duration_seconds");
    const p50 = histogramQuantile(genFam, 0.5);
    const p95 = histogramQuantile(genFam, 0.95);
    const p99 = histogramQuantile(genFam, 0.99);
    const activeJobs = jobs
        ? jobs.data.filter((j) => j.status === "queued" || j.status === "running").length
        : null;
    const errRate = tracker.rate(data, "llm_requests_failed_total");
    // kafka_consumer_lag экспортируется только worker'ом —
    // берём из worker-metrics proxy (AUD-37).
    const lag = workerLag ?? sumMetric(data, "kafka_consumer_lag");
    const avail = (v, suffix = "") => v === null ? "—" : v + suffix;
    return [
        {
            id: "total", label: "Total Requests",
            value: avail(totalTerminal === null ? null : fmtNum(totalTerminal)),
            sub: "completed + failed",
            tone: "blue", icon: ICONS.requests,
            tooltip: "Сумма llm_requests_total{status=completed|failed}. " +
                "queued/started не суммируются (двойной счёт одного запроса).",
        },
        {
            id: "success", label: "Success Rate",
            value: avail(successRate === null ? null : successRate.toFixed(1), "%"),
            tone: "green", icon: ICONS.success,
            tooltip: "completed / (completed + failed) по llm_requests_total.",
        },
        {
            id: "p50", label: "P50 Latency",
            value: p50 === null ? "—" : fmtDur(p50),
            tone: "purple", icon: ICONS.latency,
            tooltip: "Медиана llm_generation_duration_seconds (worker). " +
                "Нет histogram-серий — Unavailable.",
        },
        {
            id: "p95", label: "P95 Latency",
            value: p95 === null ? "—" : fmtDur(p95),
            tone: "purple", icon: ICONS.latency,
            tooltip: "95-й перцентиль llm_generation_duration_seconds.",
        },
        {
            id: "p99", label: "P99 Latency",
            value: p99 === null ? "—" : fmtDur(p99),
            tone: "purple", icon: ICONS.latency,
            tooltip: "99-й перцентиль llm_generation_duration_seconds.",
        },
        {
            id: "active", label: "Active Jobs",
            value: activeJobs === null ? "—" : String(activeJobs),
            sub: "queued + running",
            tone: "blue", icon: ICONS.active, href: "/jobs",
            tooltip: "Jobs со статусами queued/running из GET /v1/jobs.",
        },
        {
            id: "errrate", label: "Error Rate",
            value: errRate === null ? "—" : errRate.toFixed(2) + "/s",
            tone: "red", icon: ICONS.error, href: "/events",
            tooltip: "Скорость llm_requests_failed_total. Требуется два " +
                "снимка метрик — на первом опросе Unavailable.",
        },
        {
            id: "lag", label: "Kafka Consumer Lag",
            value: lag === null ? "—" : fmtNum(lag),
            tone: "green", icon: ICONS.kafka, href: "/kafka",
            tooltip: "Сумма kafka_consumer_lag{topic,partition} — из " +
                "/ui/api/worker-metrics (worker экспортирует лаг, AUD-34).",
        },
    ];
}
/** Каркас KPI-сетки (loading). */
function kpiSkeleton() {
    let out = "";
    for (let i = 0; i < 8; i++) {
        out += '<div class="card"><div class="state"><span class="spinner"></span></div></div>';
    }
    return out;
}
/** Ошибка загрузки метрик. */
function renderKpiError(e) {
    const el = document.getElementById("kpis");
    if (!el)
        return;
    const msg = e instanceof ApiError && e.status === 401
        ? "Метрики недоступны: требуется API_KEYS (GET /metrics под токеном, AUD-35). UI-сессия не подменяет API_KEYS."
        : "Не удалось загрузить метрики: " + esc(e instanceof Error ? e.message : String(e));
    el.innerHTML =
        '<div class="card" style="grid-column:1/-1"><div class="state err">' +
            esc(msg) + "</div></div>";
}
/** Рендер KPI-карточек. */
function renderKpis(kpis) {
    const el = document.getElementById("kpis");
    if (!el)
        return;
    el.innerHTML = "";
    for (const k of kpis) {
        const card = document.createElement("div");
        card.className = "card stat";
        card.title = k.tooltip;
        if (k.href) {
            card.style.cursor = "pointer";
            card.addEventListener("click", () => navigate(k.href));
        }
        card.innerHTML =
            '<div class="ic ' + k.tone + '"><svg viewBox="0 0 24 24"><path d="' + k.icon + '"/></svg></div>' +
                "<div><div class=\"lbl\">" + esc(k.label) + "</div>" +
                '<div class="val">' + esc(k.value) + "</div>" +
                (k.sub ? '<div class="delta">' + esc(k.sub) + "</div>" : "") +
                "</div>";
        el.appendChild(card);
    }
}
/** Throughput-график: добавляем текущий rate в буфер. */
function renderThroughput(data) {
    const completed = tracker.rate(data, "llm_requests_total", { status: "completed" });
    const failed = tracker.rate(data, "llm_requests_total", { status: "failed" });
    const rate = completed === null && failed === null
        ? null
        : (completed ?? 0) + (failed ?? 0);
    if (rate !== null) {
        throughputBuffer.push({ t: Date.now(), v: rate });
        if (throughputBuffer.length > BUFFER_CAP)
            throughputBuffer.shift();
    }
    const canvas = document.getElementById("throughputChart");
    if (!canvas)
        return;
    renderLineChart(canvas, [
        { name: "terminal", color: token("--primary"), points: throughputBuffer, fill: true },
    ], { yFormat: (v) => v.toFixed(1) });
}
/** Provider streams: доли llm_requests_total по provider. */
function renderProviderStreams(data) {
    const el = document.getElementById("provBars");
    if (!el)
        return;
    const fam = data.families.get("llm_requests_total");
    if (!fam || fam.samples.length === 0) {
        el.innerHTML = '<div class="state">Unavailable: llm_requests_total не экспортируется</div>';
        return;
    }
    const byProvider = new Map();
    for (const s of fam.samples) {
        const p = s.labels["provider"] ?? "unknown";
        byProvider.set(p, (byProvider.get(p) ?? 0) + s.value);
    }
    const colors = ["--primary", "--cyan", "--success", "--warning", "--error"];
    const values = Array.from(byProvider.entries())
        .sort((a, b) => b[1] - a[1])
        .map(([name, value], i) => ({
        name,
        value,
        color: token(colors[i % colors.length]),
    }));
    renderBars(el, values);
}
