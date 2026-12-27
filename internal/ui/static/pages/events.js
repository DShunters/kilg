// events.ts — страница Events: живой поток событий job'ов
// (AUD-37, фаза 5).
//
// Источник: GET /v1/jobs/{id}/events (SSE). Глобального event-bus
// endpoint'а у бэкенда нет (capability matrix AUD-37) — страница
// строится из списка jobs + per-job SSE.
//
// Протокол SSE (internal/streaming/sse.go + api/jobs.go):
// - id: <EventID> (Last-Event-ID работает штатно — браузер сам
//   шлёт заголовок при переподключении);
// - data: JSON protocol.Event ИЛИ [DONE] (конец батча/потока);
// - для RawSSE-событий data — сырой апстрим-chunk.
//
// Жизненный цикл EventSource (защита от утечек):
// - один активный ES на модуль (предыдущий закрывается при
//   смене job'а и при уходе с маршрута — kilg:route-change);
// - терминальная последовательность (completed/failed/cancelled +
//   [DONE]) → ES закрывается клиентом (иначе браузер бы
//   переподключался бесконечно);
// - журнал событий capped (MAX_LOG, FIFO);
// - pagehide → close.
import { get, ApiError } from "../api.js";
import { esc, fmtAgo } from "../dom.js";
const MAX_LOG = 500;
const TERMINAL_TYPES = new Set(["completed", "failed", "cancelled"]);
/** Модульное состояние (переживает перерисовки роутера). */
let selectedJob = null;
let activeEs = null;
const log = [];
let sawTerminal = false;
let streamStatus = "idle";
/** Рендер страницы Events. */
export function renderEvents(container) {
    container.innerHTML =
        '<div class="hero"><h2>Events</h2>' +
            '<div class="sub">Живой поток событий задач (SSE, Last-Event-ID)</div></div>' +
            '<div class="grid" style="grid-template-columns:1fr 1.6fr;align-items:start">' +
            '<div class="card"><div class="card-head"><h3>Задачи</h3></div>' +
            '<div id="evJobs"><div class="state"><span class="spinner"></span></div></div></div>' +
            '<div class="card"><div class="card-head"><h3 id="evTitle">Поток событий</h3>' +
            '<span><span class="badge" id="evStatus">—</span> ' +
            '<button class="btn" id="evClear">очистить</button></span></div>' +
            '<div id="evLog" style="max-height:520px;overflow-y:auto"></div>' +
            '<p class="muted small" style="margin-top:8px">Глобального event-bus у ' +
            "бэкенда нет — поток по выбранной задаче. События доставляются " +
            "at-least-once с реплеем по Last-Event-ID.</p></div></div>";
    document.getElementById("evClear")?.addEventListener("click", () => {
        log.length = 0;
        renderLog(container);
    });
    // Восстановление журнала/статуса после перерисовки роутером.
    if (selectedJob) {
        const title = document.getElementById("evTitle");
        if (title)
            title.textContent = "Поток: " + selectedJob.slice(0, 16) + "…";
        setStatus(streamStatus);
        renderLog(container);
    }
    void loadJobs(container);
}
/** Список задач (выбор источника потока). */
async function loadJobs(container) {
    const el = document.getElementById("evJobs");
    if (!el)
        return;
    let jobs;
    try {
        jobs = await get("/v1/jobs");
    }
    catch (e) {
        el.innerHTML =
            '<div class="state err">Задачи недоступны: ' +
                esc(e instanceof ApiError && e.status === 0 ? "сервис недоступен" : String(e)) +
                "</div>";
        return;
    }
    if (jobs.data.length === 0) {
        el.innerHTML =
            '<div class="state">Задач пока нет — события появятся после первого запроса</div>';
        return;
    }
    el.innerHTML = jobs.data
        .slice(0, 50)
        .map((j) => '<div class="ev-job" data-job="' + esc(j.id) + '" style="padding:8px;border-bottom:1px solid var(--border);cursor:pointer' +
        (j.id === selectedJob ? ";background:var(--chip)" : "") + '">' +
        '<div style="font-family:monospace;font-size:11.5px">' + esc(j.id.slice(0, 16)) + "…</div>" +
        '<div style="display:flex;gap:8px;align-items:center;margin-top:3px">' +
        '<span class="status-pill ' + esc(j.status) + '">' + esc(j.status) + "</span>" +
        '<span class="muted small">' + esc(j.provider ?? "—") + " · " + esc(fmtAgo(j.created_at)) + "</span></div></div>")
        .join("");
    el.querySelectorAll("[data-job]").forEach((node) => {
        node.addEventListener("click", () => {
            selectJob(node.getAttribute("data-job") ?? "", container);
        });
    });
    // Автовыбор первой задачи, если selection пуст.
    if (!selectedJob && jobs.data.length > 0) {
        selectJob(jobs.data[0].id, container);
    }
}
/** Выбор задачи: (пере)открытие SSE. */
function selectJob(jobId, container) {
    if (jobId === selectedJob && activeEs) {
        renderLog(container);
        return;
    }
    closeSSE();
    selectedJob = jobId;
    log.length = 0;
    sawTerminal = false;
    streamStatus = "idle";
    const title = document.getElementById("evTitle");
    if (title)
        title.textContent = "Поток: " + jobId.slice(0, 16) + "…";
    openSSE(jobId, container);
    renderLog(container);
}
/** Открытие EventSource (один активный на модуль). */
function openSSE(jobId, container) {
    activeEs = new EventSource("/v1/jobs/" + encodeURIComponent(jobId) + "/events");
    activeEs.onopen = () => {
        if (streamStatus !== "done")
            setStatus("live");
    };
    activeEs.onerror = () => {
        // Браузер переподключится автоматически с Last-Event-ID.
        if (streamStatus !== "done")
            setStatus("reconnecting");
    };
    activeEs.onmessage = (ev) => {
        const data = String(ev.data ?? "");
        if (data === "[DONE]") {
            // Конец батча. Если последнее событие терминальное — поток
            // завершён окончательно, закрываем (иначе браузер бы
            // переподключался бесконечно к завершённой задаче).
            if (sawTerminal) {
                setStatus("done");
                closeSSE();
            }
            else {
                setStatus("reconnecting");
            }
            return;
        }
        try {
            const event = JSON.parse(data);
            log.push(event);
            if (log.length > MAX_LOG)
                log.shift();
            if (TERMINAL_TYPES.has(event.type))
                sawTerminal = true;
            renderLog(container);
        }
        catch {
            // не-JSON data — пропускаем (RawSSE с вложенным JSON уже
            // разобран выше по event.type).
        }
    };
}
/** Закрытие ES (смена задачи / уход с маршрута / unload). */
function closeSSE() {
    if (activeEs) {
        activeEs.close();
        activeEs = null;
    }
}
// У уходе с маршрута Events закрываем поток (один раз на загрузку).
window.addEventListener("kilg:route-change", (ev) => {
    const path = ev.detail?.path;
    if (path !== "/events")
        closeSSE();
});
// pagehide — гарантированное закрытие при выгрузке.
window.addEventListener("pagehide", closeSSE);
/** Статус-бейдж. */
function setStatus(s) {
    streamStatus = s;
    const badge = document.getElementById("evStatus");
    if (!badge)
        return;
    const map = {
        idle: ["—", ""],
        live: ["live", "ok"],
        reconnecting: ["переподключение…", "warn"],
        done: ["поток завершён", "ok"],
        error: ["ошибка", "err"],
    };
    const [text, cls] = map[s];
    badge.className = "badge " + cls;
    badge.textContent = text;
}
/** Рендер журнала событий (capped FIFO). */
function renderLog(container) {
    const el = container.querySelector("#evLog");
    if (!el)
        return;
    if (log.length === 0) {
        el.innerHTML =
            '<div class="state">' +
                (selectedJob ? "Ожидание событий…" : "Выберите задачу слева") +
                "</div>";
        return;
    }
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 60;
    el.innerHTML = log
        .map((e) => '<div style="padding:5px 0;border-bottom:1px solid var(--border);font-size:12px">' +
        '<span class="muted">seq ' + esc(String(e.sequence)) + "</span> " +
        '<span class="status-pill running">' + esc(e.type) + "</span> " +
        (e.provider ? '<span class="muted">' + esc(e.provider) + "</span> " : "") +
        '<div style="margin-top:2px;word-break:break-all"><code>' +
        esc(summarize(e)) + "</code></div></div>")
        .join("");
    if (nearBottom)
        el.scrollTop = el.scrollHeight;
}
/** Краткое содержание события payload (без разрастания DOM). */
function summarize(e) {
    const p = e.payload;
    if (p === null || p === undefined)
        return "";
    const text = typeof p === "string" ? p : JSON.stringify(p);
    return text.length > 200 ? text.slice(0, 200) + "…" : text;
}
