// kafka.ts — страница Kafka (AUD-37, фаза 5).
//
// Источники (реальные):
// - gateway /metrics: kafka_publish_total{topic,result},
//   kafka_publish_errors_total{topic};
// - worker /ui/api/worker-metrics: kafka_consumer_lag{topic,partition}.
//
// Ограничения (capability matrix AUD-37): broker-admin API нет —
// ни конфигурации топиков, ни групп consumer'ов, ни числа
// партиций (партиции видны только по сериям lag). Разделы
// «Unavailable» помечены честно.
import { getText, ApiError } from "../api.js";
import { parsePrometheus, sumMetric, samplesOf } from "../metrics.js";
import { fmtNum, esc } from "../dom.js";
/** Известные топик-темы системы (internal/config defaults). */
const KNOWN_TOPICS = [
    "llm.requests",
    "llm.events",
    "llm.completed",
    "llm.failed",
    "llm.dlq",
];
/** Рендер страницы Kafka. */
export async function renderKafka(container) {
    container.innerHTML =
        '<div class="hero"><h2>Kafka</h2>' +
            '<div class="sub">Топики, публикации и consumer lag</div></div>' +
            '<div class="card"><div class="state"><span class="spinner"></span> Загрузка…</div></div>';
    const results = await Promise.allSettled([
        getText("/metrics"),
        getText("/ui/api/worker-metrics"),
    ]);
    const mRes = results[0];
    if (mRes.status === "rejected") {
        const el = container.querySelector(".card");
        if (el) {
            el.innerHTML =
                '<div class="state err">Метрики gateway недоступны: ' +
                    esc(mRes.reason instanceof ApiError && mRes.reason.status === 0
                        ? "сервис недоступен"
                        : String(mRes.reason)) +
                    "</div>";
        }
        return;
    }
    const data = parsePrometheus(mRes.value);
    let workerData = null;
    let workerError = null;
    if (results[1].status === "fulfilled") {
        workerData = parsePrometheus(results[1].value);
    }
    else {
        workerError = results[1].reason instanceof Error
            ? results[1].reason.message
            : "неизвестная ошибка";
    }
    renderKafkaPage(container, data, workerData, workerError);
}
/** Рендер страницы по данным. */
function renderKafkaPage(container, data, workerData, workerError) {
    let html = '<div class="hero"><h2>Kafka</h2>' +
        '<div class="sub">Топики, публикации и consumer lag</div></div>';
    if (workerError) {
        html +=
            '<div class="card" style="margin-bottom:14px;border-color:var(--warning)">' +
                '<div class="alert-row warn"><span class="dot warn"></span>Worker-метрики недоступны (consumer lag не показать): ' +
                esc(workerError) + "</div></div>";
    }
    // Публикации по топикам.
    html +=
        '<div class="card" style="margin-bottom:14px"><div class="card-head"><h3>Публикации gateway</h3>' +
            '<span class="muted small">kafka_publish_total · с момента старта бэкенда</span></div>' +
            publishTable(data) + "</div>";
    // Consumer lag.
    html +=
        '<div class="card" style="margin-bottom:14px"><div class="card-head"><h3>Consumer lag (worker)</h3></div>' +
            lagTable(workerData) + "</div>";
    // Ограничения.
    html +=
        '<div class="card"><div class="card-head"><h3>Ограничения источника</h3></div>' +
            '<ul style="padding-left:18px;display:flex;flex-direction:column;gap:6px;font-size:13px">' +
            "<li>Broker-admin API отсутствует: нет конфигурации топиков, групп consumer'ов и полного числа партиций.</li>" +
            "<li>Партиции видны только по сериям kafka_consumer_lag (worker).</li>" +
            "<li>Число сообщений в топике (log size) не экспортируется — только публикации gateway.</li>" +
            "</ul></div>";
    container.innerHTML = html;
}
/** Таблица публикаций по топикам. */
function publishTable(data) {
    const fam = data.families.get("kafka_publish_total");
    if (!fam || fam.samples.length === 0) {
        return '<div class="state">Unavailable: kafka_publish_total не экспортируется (нет трафика или метрика не создана)</div>';
    }
    const rows = [];
    for (const topic of KNOWN_TOPICS) {
        const success = sumMetric(data, "kafka_publish_total", {
            topic,
            result: "success",
        });
        const errors = sumMetric(data, "kafka_publish_errors_total", { topic });
        rows.push("<tr><td><code>" + esc(topic) + "</code></td>" +
            "<td>" + (success === null ? "Unavailable" : fmtNum(success)) + "</td>" +
            "<td>" + (errors === null || errors === 0 ? "0" : fmtNum(errors)) + "</td>" +
            "<td>" + (success === null && errors === null ? "—" : rateLabel(success, errors)) + "</td></tr>");
    }
    return ('<table class="data"><thead><tr><th>Топик</th><th>Опубликовано</th><th>Ошибки</th><th>Статус</th></tr></thead><tbody>' +
        rows.join("") + "</tbody></table>");
}
function rateLabel(success, errors) {
    if (success === null && errors === null)
        return "—";
    if ((errors ?? 0) > 0)
        return "есть ошибки";
    return "ok";
}
/** Таблица consumer lag по worker-метрикам. */
function lagTable(workerData) {
    if (!workerData) {
        return '<div class="state">Unavailable: worker-метрики не получены</div>';
    }
    const samples = samplesOf(workerData, "kafka_consumer_lag");
    if (samples.length === 0) {
        return '<div class="state">Unavailable: kafka_consumer_lag не экспортируется worker\'ом</div>';
    }
    const byTopic = new Map();
    const partitions = new Map();
    for (const s of samples) {
        const topic = s.labels["topic"] ?? "?";
        byTopic.set(topic, (byTopic.get(topic) ?? 0) + s.value);
        const part = s.labels["partition"] ?? "?";
        partitions.set(topic + ":" + part, s.value);
    }
    const rows = Array.from(byTopic.entries())
        .sort((a, b) => b[1] - a[1])
        .map(([topic, lag]) => {
        const parts = Array.from(partitions.entries())
            .filter(([k]) => k.startsWith(topic + ":"))
            .map(([k, v]) => k.split(":")[1] + "=" + fmtNum(v))
            .join(" ");
        const lvl = lag > 1000 ? "err" : lag > 100 ? "warn" : "ok";
        return ("<tr><td><code>" + esc(topic) + "</code></td>" +
            '<td><span class="badge ' + lvl + '">' + fmtNum(lag) + "</span></td>" +
            '<td class="muted small">' + esc(parts) + "</td></tr>");
    })
        .join("");
    return ('<table class="data"><thead><tr><th>Топик</th><th>Суммарный lag</th><th>По партициям</th></tr></thead><tbody>' +
        rows + "</tbody></table>");
}
