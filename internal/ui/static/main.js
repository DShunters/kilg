// main.ts — точка входа KILG Admin UI (AUD-37).
// Boot: тема → проверка сессии → Login или Application Shell →
// hash-роутинг → фоновое обновление (health + данные).
import { initTheme, cycleTheme, getThemeMode } from "./theme.js";
import { get, post, ApiError } from "./api.js";
import { initRouter, registerRoute, updateNavActive, renderCurrent, } from "./router.js";
import { esc } from "./dom.js";
import { getSettings } from "./store.js";
import { renderDashboard } from "./pages/dashboard.js";
import { renderSettings, applyDensity } from "./pages/settings.js";
import { renderProviders } from "./pages/providers.js";
import { renderJobs } from "./pages/jobs.js";
import { renderMetricsPage } from "./pages/metrics.js";
import { renderTraffic } from "./pages/traffic.js";
import { renderKafka } from "./pages/kafka.js";
import { renderEvents } from "./pages/events.js";
/** Пункты навигации (AUD-37 §6). */
const NAV = [
    { path: "/dashboard", label: "Dashboard", icon: "M3 10.5 12 3l9 7.5M5 9.5V21h14V9.5" },
    { path: "/traffic", label: "Traffic Flow", icon: "M2 12h4l3-8 4 16 3-8h6" },
    { path: "/providers", label: "Providers", icon: "M12 2 3 7v10l9 5 9-5V7zM3 7l9 5 9-5M12 12v10" },
    { path: "/jobs", label: "Jobs", icon: "M4 4h16v16H4zM9 9h6v6H9z" },
    { path: "/metrics", label: "Metrics", icon: "M4 20V10M10 20V4M16 20v-7M22 20H2" },
    { path: "/kafka", label: "Kafka", icon: "M4 6h16M4 12h16M4 18h16M8 6v12" },
    { path: "/events", label: "Events", icon: "M12 8v4l3 3M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0" },
    { path: "/settings", label: "Settings", icon: "M12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM19 12a7 7 0 0 0-.1-1.2l2-1.6-2-3.4-2.4 1a7 7 0 0 0-2-1.2L14 3h-4l-.5 2.6a7 7 0 0 0-2 1.2l-2.4-1-2 3.4 2 1.6A7 7 0 0 0 5 12c0 .4 0 .8.1 1.2l-2 1.6 2 3.4 2.4-1a7 7 0 0 0 2 1.2L10 21h4l.5-2.6a7 7 0 0 0 2-1.2l2.4 1 2-3.4-2-1.6c.1-.4.1-.8.1-1.2z" },
];
let refreshTimer = null;
async function main() {
    initTheme();
    const app = document.getElementById("app");
    if (!app)
        return;
    app.setAttribute("aria-busy", "false");
    let session;
    try {
        session = await get("/ui/api/session");
    }
    catch (e) {
        renderFatal(app, e);
        return;
    }
    if (!session.authenticated) {
        renderLogin(app);
        return;
    }
    renderShell(app, session);
}
/** Критическая ошибка (gateway недоступен). */
function renderFatal(app, e) {
    const msg = e instanceof ApiError && e.status === 0
        ? "Gateway недоступен — проверьте, что сервис запущен."
        : "Не удалось загрузить интерфейс: " + String(e);
    app.innerHTML =
        '<div class="login-wrap"><div class="login-card">' +
            '<h1>KILG</h1><p class="sub">' + esc(msg) + "</p>" +
            '<button class="btn primary" id="retry" style="width:100%">' +
            "Повторить</button></div></div>";
    document.getElementById("retry")?.addEventListener("click", () => {
        window.location.reload();
    });
}
/** Страница логина (admin:admin по умолчанию). */
function renderLogin(app) {
    app.innerHTML =
        '<div class="login-wrap"><form class="login-card" id="loginForm">' +
            '<div class="logo"><svg viewBox="0 0 24 24"><path d="M2 14c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5M2 9c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5M2 19c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5" stroke="#fff" stroke-width="2" fill="none" stroke-linecap="round"/></svg></div>' +
            "<h1>KILG</h1>" +
            '<p class="sub">Kafka Interference LLM Gateway — Many streams. One powerful river.</p>' +
            '<div class="login-error" id="loginErr" hidden></div>' +
            '<div class="field"><label for="user">Логин</label>' +
            '<input id="user" name="username" autocomplete="username" required></div>' +
            '<div class="field"><label for="pass">Пароль</label>' +
            '<input id="pass" name="password" type="password" autocomplete="current-password" required></div>' +
            '<button class="btn primary" type="submit" id="loginBtn" style="width:100%">Войти</button>' +
            "</form></div>";
    const form = document.getElementById("loginForm");
    const errBox = document.getElementById("loginErr");
    const btn = document.getElementById("loginBtn");
    form.addEventListener("submit", async (ev) => {
        ev.preventDefault();
        errBox.hidden = true;
        btn.disabled = true;
        btn.textContent = "Вход…";
        const fd = new FormData(form);
        try {
            await post("/ui/api/login", {
                username: String(fd.get("username") ?? ""),
                password: String(fd.get("password") ?? ""),
            });
            window.location.reload();
        }
        catch (e) {
            errBox.hidden = false;
            errBox.textContent = e instanceof ApiError
                ? e.message
                : "Ошибка входа";
            btn.disabled = false;
            btn.textContent = "Войти";
        }
    });
}
/** Application shell: sidebar + topbar + контент. */
function renderShell(app, session) {
    app.innerHTML =
        '<div class="app-shell">' +
            '<aside class="sidebar" id="sidebar">' +
            '<div class="brand"><div class="logo"><svg viewBox="0 0 24 24"><path d="M2 14c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5M2 9c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5M2 19c2.5-3 5-3 7.5 0s5 3 7.5 0 4-2.5 5-1.5" stroke="#fff" stroke-width="2" fill="none" stroke-linecap="round"/></svg></div>' +
            '<div class="brand-text"><h1>KILG</h1><small> Inference Gateway </small></div></div>' +
            '<nav class="nav" id="nav"></nav>' +
            '<div class="side-status"><span class="side-status-text">' +
            '<span class="dot" id="statusDot"></span><span id="statusText">…</span></span></div>' +
            "</aside>" +
            '<main class="main">' +
            '<div class="topbar">' +
            '<div class="page-title" id="pageTitle">Dashboard</div>' +
            '<span class="badge" id="healthBadge"><span class="dot"></span>…</span>' +
            '<span class="badge" id="userBadge" title="Вы вошли как"></span>' +
            '<button class="icon-btn" id="themeBtn" title="Тема: …"></button>' +
            '<button class="icon-btn" id="logoutBtn" title="Выйти"><svg viewBox="0 0 24 24"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4M16 17l5-5-5-5M21 12H9"/></svg></button>' +
            "</div>" +
            '<div id="content"></div>' +
            "</main></div>";
    // Навигация.
    const nav = document.getElementById("nav");
    for (const item of NAV) {
        const a = document.createElement("a");
        a.href = "#" + item.path;
        a.innerHTML =
            '<svg viewBox="0 0 24 24"><path d="' + item.icon + '"/></svg>' +
                '<span class="nav-label">' + esc(item.label) + "</span>";
        nav.appendChild(a);
    }
    // Маршруты.
    const routes = [
        { name: "dashboard", path: "/dashboard", title: "Dashboard", render: renderDashboard },
        { name: "settings", path: "/settings", title: "Settings", render: renderSettings },
        { name: "traffic", path: "/traffic", title: "Traffic Flow", render: renderTraffic },
        { name: "providers", path: "/providers", title: "Providers", render: renderProviders },
        { name: "jobs", path: "/jobs", title: "Jobs", render: renderJobs },
        { name: "metrics", path: "/metrics", title: "Metrics", render: renderMetricsPage },
        { name: "kafka", path: "/kafka", title: "Kafka", render: renderKafka },
        { name: "events", path: "/events", title: "Events", render: renderEvents },
    ];
    for (const r of routes)
        registerRoute(r);
    const content = document.getElementById("content");
    initRouter(content, (c) => {
        c.innerHTML = '<div class="card"><div class="state">Страница не найдена. ' +
            '<a href="#/dashboard">На Dashboard</a></div></div>';
    });
    // Заголовки + подсветка nav при смене маршрута.
    window.addEventListener("hashchange", () => {
        updateNavActive();
        const cur = window.location.hash.replace(/^#/, "").split("?")[0] || "/dashboard";
        const route = routes.find((r) => r.path === cur);
        const t = document.getElementById("pageTitle");
        if (t && route)
            t.textContent = route.title;
    });
    updateNavActive();
    const initial = window.location.hash.replace(/^#/, "").split("?")[0];
    const initialRoute = routes.find((r) => r.path === (initial || "/dashboard"));
    const t0 = document.getElementById("pageTitle");
    if (t0 && initialRoute)
        t0.textContent = initialRoute.title;
    // Пользователь.
    const userBadge = document.getElementById("userBadge");
    if (userBadge) {
        userBadge.textContent = session.user ?? "admin";
    }
    // Тема.
    const themeBtn = document.getElementById("themeBtn");
    const updateThemeBtn = () => {
        const mode = getThemeMode();
        const icon = mode === "dark" ? "M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"
            : mode === "light"
                ? "M12 2v2.5M12 19.5V22M2 12h2.5M19.5 12H22M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8z"
                : "M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18zM12 3v18M3 12h18";
        themeBtn.innerHTML = '<svg viewBox="0 0 24 24"><path d="' + icon + '"/></svg>';
        themeBtn.title = "Тема: " + mode;
    };
    updateThemeBtn();
    themeBtn.addEventListener("click", () => {
        cycleTheme();
        updateThemeBtn();
        renderCurrent(); // чарты перерисовываются под новую тему
    });
    // Выход.
    document.getElementById("logoutBtn")?.addEventListener("click", async () => {
        try {
            await post("/ui/api/logout");
        }
        catch { /* сессия всё равно гасится на клиенте */ }
        window.location.hash = "";
        window.location.reload();
    });
    // Статус системы + автообновление.
    refreshStatus();
    startRefreshLoop();
    applyDensity();
    // Страница Settings могла изменить интервал/плотность.
    window.addEventListener("kilg:settings-changed", () => {
        startRefreshLoop();
        applyDensity();
    });
}
/** Фоновый цикл обновления: status + текущая страница. */
function startRefreshLoop() {
    stopRefreshLoop();
    const settings = getSettings();
    if (settings.refreshSec <= 0)
        return;
    refreshTimer = window.setInterval(() => {
        refreshStatus();
        renderCurrent();
    }, settings.refreshSec * 1000);
}
function stopRefreshLoop() {
    if (refreshTimer !== null) {
        clearInterval(refreshTimer);
        refreshTimer = null;
    }
}
/** Опрос /health + /ready → бейдж и side-status. */
async function refreshStatus() {
    const badge = document.getElementById("healthBadge");
    const dot = document.getElementById("statusDot");
    const text = document.getElementById("statusText");
    if (!badge)
        return;
    try {
        const [health, ready] = await Promise.all([
            get("/health"),
            get("/ready"),
        ]);
        const ok = health.status === "ok" && ready.status === "ready";
        badge.className = "badge " + (ok ? "ok" : "warn");
        badge.innerHTML = '<span class="dot ' + (ok ? "ok" : "warn") + '"></span>' +
            (ok ? "Healthy" : "Degraded");
        if (dot)
            dot.className = "dot ok";
        if (text)
            text.textContent = "All systems online";
    }
    catch {
        badge.className = "badge err";
        badge.innerHTML = '<span class="dot err"></span>Gateway unreachable';
        if (dot)
            dot.className = "dot err";
        if (text)
            text.textContent = "Gateway unreachable";
    }
}
// Очистка таймера при выгрузке (без утечек).
window.addEventListener("pagehide", stopRefreshLoop);
void main();
