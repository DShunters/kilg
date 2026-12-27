// router.ts — минимальный hash-router SPA (AUD-37).
// Hash-роутинг выбран сознательно: SPA встроен в gateway,
// server-side fallback не нужен, ссылки шарятся как #/jobs.
const routes = new Map();
let container = null;
let notFound = null;
/** Регистрация маршрута. */
export function registerRoute(r) {
    routes.set(r.path, r);
}
/** Инициализация роутера: контейнер + обработчик hashchange. */
export function initRouter(c, onNotFound) {
    container = c;
    notFound = onNotFound ?? null;
    window.addEventListener("hashchange", () => renderCurrent());
    renderCurrent();
}
/** Навигация (изменяет location.hash). */
export function navigate(path) {
    window.location.hash = path;
}
/** Текущий активный путь (для подсветки nav). */
export function currentPath() {
    const h = window.location.hash.replace(/^#/, "");
    return h.split("?")[0] || "/dashboard";
}
/** Рендерит текущий маршрут. */
export function renderCurrent() {
    if (!container)
        return;
    const raw = window.location.hash.replace(/^#/, "");
    const [path, query] = raw.split("?");
    // AUD-37: страницы подчищают ресурсы при уходе с маршрута (SSE и т.п.).
    window.dispatchEvent(new CustomEvent("kilg:route-change", { detail: { path: path || "/dashboard" } }));
    const params = new URLSearchParams(query ?? "");
    const route = routes.get(path || "/dashboard");
    container.innerHTML = "";
    if (route) {
        route.render(container, params);
    }
    else if (notFound) {
        notFound(container);
    }
    // Прокрутка наверх при смене страницы.
    window.scrollTo(0, 0);
}
/** Обновление подсветки активного пункта навигации. */
export function updateNavActive() {
    const cur = currentPath();
    document.querySelectorAll(".nav a").forEach((a) => {
        const p = (a.getAttribute("href") ?? "").replace(/^#/, "");
        a.classList.toggle("active", p === cur);
    });
}
