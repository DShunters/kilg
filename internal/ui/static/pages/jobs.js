// jobs.ts — страница Jobs (AUD-37, фаза 5).
//
// Реальные данные: GET /v1/jobs ({object:"list",data:[JobInfo]}).
// Счётчики по статусам, таблица, отмена queued/running
// (DELETE /v1/jobs/{id} — 409, если уже терминален).
// Пустой список — честное «Нет задач» (не фиктивный ноль).
import { get, del, ApiError } from "../api.js";
import { esc, fmtAgo, fmtDur, fmtNum } from "../dom.js";
const STATUSES = [
    "queued",
    "running",
    "completed",
    "failed",
    "cancelled",
];
const STATUS_LABEL = {
    queued: "в очереди",
    running: "выполняется",
    completed: "завершена",
    failed: "ошибка",
    cancelled: "отменена",
};
/** Рендер страницы Jobs. */
export async function renderJobs(container) {
    container.innerHTML =
        '<div class="hero"><h2>Jobs</h2>' +
            '<div class="sub">Асинхронные задачи LLM-шлюза</div></div>' +
            '<div id="jobCounts"></div>' +
            '<div class="card" id="jobsCard" style="margin-top:14px">' +
            '<div class="card-head"><h3>Задачи</h3>' +
            '<span class="muted small" id="jobsUpdated"></span></div>' +
            '<div class="state"><span class="spinner"></span> Загрузка…</div></div>';
    let jobs;
    try {
        jobs = await get("/v1/jobs");
    }
    catch (e) {
        const card = document.getElementById("jobsCard");
        if (card) {
            card.innerHTML =
                '<div class="state err">Не удалось загрузить задачи: ' +
                    esc(e instanceof ApiError && e.status === 0 ? "сервис недоступен" : String(e)) +
                    "</div>";
        }
        return;
    }
    renderCounts(jobs.data);
    renderTable(jobs.data);
    const upd = document.getElementById("jobsUpdated");
    if (upd)
        upd.textContent = "обновлено " + new Date().toLocaleTimeString("ru-RU");
}
/** Счётчики по статусам. */
function renderCounts(jobs) {
    const el = document.getElementById("jobCounts");
    if (!el)
        return;
    const counts = new Map();
    for (const j of jobs) {
        counts.set(j.status, (counts.get(j.status) ?? 0) + 1);
    }
    const active = (counts.get("queued") ?? 0) + (counts.get("running") ?? 0);
    el.innerHTML =
        '<div class="grid kpi">' +
            kpiCard("Активные", String(active), "queued + running", "blue") +
            kpiCard("Всего за всё время", fmtNum(jobs.length), "из /v1/jobs (memory store)", "purple") +
            STATUSES
                .filter((s) => s !== "queued" && s !== "running")
                .map((s) => kpiCard(label(s), String(counts.get(s) ?? 0), "", statusTone(s)))
                .join("") +
            "</div>";
}
function statusTone(s) {
    if (s === "completed")
        return "green";
    if (s === "failed")
        return "red";
    return "purple";
}
function kpiCard(label, value, sub, tone) {
    return ('<div class="card stat"><div><div class="lbl">' + esc(label) + "</div>" +
        '<div class="val">' + esc(value) + "</div>" +
        (sub ? '<div class="delta">' + esc(sub) + "</div>" : "") +
        "</div></div>").replace('class="card stat"', 'class="card stat" data-tone="' + tone + '"');
}
function label(s) {
    return STATUS_LABEL[s] ?? s;
}
/** Длительность задачи.
 *  queued — «—» (ещё не началась); running — прошедшее время от
 *  создания (обновляется refresh-циклом); terminal —
 *  completed_at - created_at. */
function durationCell(j) {
    const created = Date.parse(j.created_at ?? "");
    if (!Number.isFinite(created))
        return "—";
    if (j.status === "queued")
        return "—";
    if (j.status === "running") {
        return (esc(fmtDur((Date.now() - created) / 1000)) +
            ' <span class="muted small">идёт</span>');
    }
    const done = Date.parse(j.completed_at ?? "");
    if (!Number.isFinite(done))
        return "—";
    return esc(fmtDur((done - created) / 1000));
}
/** Таблица задач. */
function renderTable(jobs) {
    const card = document.getElementById("jobsCard");
    if (!card)
        return;
    if (jobs.length === 0) {
        card.innerHTML =
            '<div class="card-head"><h3>Задачи</h3></div>' +
                '<div class="state">Задач пока нет — отправьте запрос через ' +
                "POST /v1/chat/completions</div>";
        return;
    }
    const rows = jobs
        .map((j) => "<tr>" +
        '<td style="font-family:monospace;font-size:12px">' + esc(j.id.slice(0, 12)) + "…</td>" +
        '<td><span class="status-pill ' + esc(j.status) + '">' + esc(label(j.status)) + "</span></td>" +
        "<td>" + esc(j.provider ?? "—") + "</td>" +
        '<td style="max-width:220px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="' + esc(j.model ?? "") + '">' + esc(j.model ?? "—") + "</td>" +
        "<td>" + esc(fmtAgo(j.created_at)) + "</td>" +
        "<td>" + durationCell(j) + "</td>" +
        "<td>" + esc(fmtAgo(j.completed_at)) + "</td>" +
        "<td>" + esc(j.finish_reason ?? j.error ?? "—") + "</td>" +
        "<td>" +
        (j.status === "queued" || j.status === "running"
            ? '<button class="btn danger" data-cancel="' + esc(j.id) + '">Отменить</button>'
            : '<span class="muted">—</span>') +
        "</td>" +
        "</tr>")
        .join("");
    card.innerHTML =
        '<div class="card-head"><h3>Задачи (' + jobs.length + ")</h3>" +
            '<span class="muted small" id="jobsUpdated">обновлено ' +
            new Date().toLocaleTimeString("ru-RU") + "</span></div>" +
            '<table class="data"><thead><tr>' +
            "<th>ID</th><th>Статус</th><th>Провайдер</th><th>Модель</th>" +
            "<th>Создана</th><th>Длительность</th><th>Завершена</th>" +
            "<th>Итог</th><th></th>" +
            "</tr></thead><tbody>" + rows + "</tbody></table>";
    // Обработчики отмены.
    card.querySelectorAll("[data-cancel]").forEach((btn) => {
        btn.addEventListener("click", async () => {
            const id = btn.getAttribute("data-cancel") ?? "";
            btn.disabled = true;
            btn.textContent = "…";
            try {
                await del("/v1/jobs/" + encodeURIComponent(id));
                await refreshJobsTable();
            }
            catch (e) {
                btn.disabled = false;
                btn.textContent = "Отменить";
                const st = e instanceof ApiError ? e.status : 0;
                btn.title = st === 409
                    ? "Задача уже терминальна"
                    : "Ошибка отмены: " + String(e);
            }
        });
    });
}
/** Перезагрузка таблицы после отмены. */
async function refreshJobsTable() {
    const container = document.getElementById("app");
    if (!container)
        return;
    // Перерисовываем страницу Jobs целиком (счётчики тоже).
    const content = document.getElementById("content");
    if (content)
        await renderJobs(content);
}
