// router.ts — минимальный hash-router SPA (AUD-37).
// Hash-роутинг выбран сознательно: SPA встроен в gateway,
// server-side fallback не нужен, ссылки шарятся как #/jobs.

export interface Route {
  /** Имя раздела (для nav и заголовка). */
  name: string;
  /** Путь hash (без #). */
  path: string;
  /** Заголовок страницы. */
  title: string;
  /** Рендер содержимого в контейнер. */
  render: (container: HTMLElement, params: URLSearchParams) => void;
}

const routes = new Map<string, Route>();
let container: HTMLElement | null = null;
let notFound: ((c: HTMLElement) => void) | null = null;

/** Регистрация маршрута. */
export function registerRoute(r: Route): void {
  routes.set(r.path, r);
}

/** Инициализация роутера: контейнер + обработчик hashchange. */
export function initRouter(
  c: HTMLElement,
  onNotFound?: (c: HTMLElement) => void,
): void {
  container = c;
  notFound = onNotFound ?? null;
  window.addEventListener("hashchange", () => renderCurrent());
  renderCurrent();
}

/** Навигация (изменяет location.hash). */
export function navigate(path: string): void {
  window.location.hash = path;
}

/** Текущий активный путь (для подсветки nav). */
export function currentPath(): string {
  const h = window.location.hash.replace(/^#/, "");
  return h.split("?")[0] || "/dashboard";
}

/** Рендерит текущий маршрут. */
export function renderCurrent(): void {
  if (!container) return;

  const raw = window.location.hash.replace(/^#/, "");
  const [path, query] = raw.split("?");

  // AUD-37: страницы подчищают ресурсы при уходе с маршрута (SSE и т.п.).
  window.dispatchEvent(
    new CustomEvent("kilg:route-change", { detail: { path: path || "/dashboard" } }),
  );
  const params = new URLSearchParams(query ?? "");
  const route = routes.get(path || "/dashboard");

  container.innerHTML = "";

  if (route) {
    route.render(container, params);
  } else if (notFound) {
    notFound(container);
  }

  // Прокрутка наверх при смене страницы.
  window.scrollTo(0, 0);
}

/** Обновление подсветки активного пункта навигации. */
export function updateNavActive(): void {
  const cur = currentPath();
  document.querySelectorAll<HTMLAnchorElement>(".nav a").forEach((a) => {
    const p = (a.getAttribute("href") ?? "").replace(/^#/, "");
    a.classList.toggle("active", p === cur);
  });
}