// stubs.ts — честные заглушки разделов в разработке (AUD-37).
// Не притворяются реализованными: показывают, какие данные уже
// доступны бэкендом и в какой фазе раздел будет заполнен.
import { esc } from "../dom.js";
/** Данные источников по разделам (capability matrix AUD-37). */
const SOURCES = {
    traffic: [
        "llm_requests_total{provider,status} — объёмы по провайдерам",
        "kafka_publish_total{topic} — объём heavy-ветки (Kafka)",
        "llm_queue_duration_seconds — ожидание в очереди",
        "Ограничение: split direct/heavy не метризуется напрямую — используется аппроксимация по provider (PLAN AUD-37)",
    ],
    providers: [
        "GET /v1/models — статический список моделей из конфига",
        "llamacpp:*{provider} и nvidia_gpu_*{provider} — метрики провайдеров (AUD-34)",
        "provider_metrics_up — доступность endpoints'ов метрик",
        "Ограничение: live-health-check провайдеров бэкендом не реализован",
    ],
    jobs: [
        "GET /v1/jobs — список JobInfo (статусы queued/running/completed/failed/cancelled)",
        "GET /v1/jobs/{id}/events — SSE-события с Last-Event-ID",
        "DELETE /v1/jobs/{id} — отмена queued/running",
    ],
    metrics: [
        "GET /metrics — полный Prometheus exposition (llm_*, kafka_*, provider_metrics_*, llamacpp:*, nvidia_gpu_*)",
        "Парсер и чарты уже реализованы (используются на Dashboard)",
    ],
    kafka: [
        "kafka_consumer_lag{topic,partition} — consumer lag (worker, AUD-34)",
        "kafka_publish_total / kafka_publish_errors_total — публикации gateway",
        "Ограничение: broker-admin API (топики, группы, участники) отсутствует",
    ],
    events: [
        "Per-job SSE: GET /v1/jobs/{id}/events",
        "Ограничение: глобальный event-bus endpoint не реализован; Events строится из jobs + их событий",
    ],
};
/** Рендерит заглушку раздела. */
export function stubRenderer(section, phase) {
    return (container) => {
        const sources = SOURCES[section] ?? [];
        container.innerHTML =
            '<div class="hero"><h2>' + esc(sectionLabel(section)) + "</h2>" +
                '<div class="sub">Раздел в разработке — фаза ' + phase +
                " (AUD-37)</div>" +
                '<div class="tag">Many streams. One powerful river.</div></div>' +
                '<div class="card"><div class="card-head"><h3>Доступные данные бэкенда</h3></div>' +
                '<ul style="padding-left:18px;display:flex;flex-direction:column;gap:7px;font-size:13px">' +
                sources.map((s) => "<li>" + esc(s) + "</li>").join("") +
                "</ul>" +
                '<p class="muted small" style="margin-top:12px">Реализация раздела — ' +
                "следующие фазы AUD-37 (PLAN.md). Данные не выдумываются: " +
                "отсутствующие метрики показываются как Unavailable.</p></div>";
    };
}
function sectionLabel(s) {
    const map = {
        traffic: "Traffic Flow",
        providers: "Providers",
        jobs: "Jobs",
        metrics: "Metrics",
        kafka: "Kafka",
        events: "Events",
    };
    return map[s] ?? s;
}
