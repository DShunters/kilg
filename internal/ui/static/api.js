// api.ts — централизованный клиент API KILG (AUD-37).
// - JSON + централизованная обработка ошибок ({error:{message}});
// - 401 на /v1/* (API_KEYS) не трактуется как сессия UI — сессия
//   проверяется отдельно через /ui/api/session;
// - все запросы через AbortController-сигнал (отмена при unmount).
/** Ошибка API с HTTP-кодом и сообщением бэкенда. */
export class ApiError extends Error {
    status;
    /** Распарсенное тело ошибки (для 422 и др. структурированных ответов). */
    body;
    constructor(status, message, body) {
        super(message);
        this.name = "ApiError";
        this.status = status;
        this.body = body;
    }
}
const DEFAULT_TIMEOUT_MS = 15_000;
/** Извлекает сообщение из тела ошибки API (или generic). */
export function errorMessage(body, fallback) {
    if (body && typeof body === "object") {
        const err = body.error;
        if (err && typeof err.message === "string" && err.message) {
            return err.message;
        }
    }
    return fallback;
}
/**
 * Выполняет запрос к API. Базовый URL — origin страницы (SPA
 * встроен в gateway, тот же порт; настраивается через
 * KILG_API_BASE только в dev-режиме Vite-прокси).
 */
export async function request(path, opts = {}) {
    const { method = "GET", body, signal, timeoutMs = DEFAULT_TIMEOUT_MS, } = opts;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    // Проксирование внешнего сигнала (отмена при unmount).
    signal?.addEventListener("abort", () => ctrl.abort(), { once: true });
    const headers = { Accept: "application/json" };
    if (body !== undefined) {
        headers["Content-Type"] = "application/json";
    }
    let resp;
    try {
        resp = await fetch(path, {
            method,
            headers,
            body: body === undefined ? undefined : JSON.stringify(body),
            signal: ctrl.signal,
            credentials: "same-origin",
        });
    }
    catch (e) {
        clearTimeout(timer);
        if (ctrl.signal.aborted && !signal?.aborted) {
            throw new ApiError(0, "timeout");
        }
        throw new ApiError(0, "network error");
    }
    clearTimeout(timer);
    let parsed = null;
    const text = await resp.text();
    if (text) {
        try {
            parsed = JSON.parse(text);
        }
        catch {
            parsed = null; // не-JSON тело (например, prometheus text)
        }
    }
    if (!resp.ok) {
        throw new ApiError(resp.status, errorMessage(parsed, `HTTP ${resp.status}`), parsed ?? undefined);
    }
    return parsed;
}
/** GET с типизацией. */
export function get(path, signal) {
    return request(path, { signal });
}
/** POST с JSON-телом. */
export function post(path, body, signal) {
    return request(path, { method: "POST", body, signal });
}
/** DELETE. */
export function put(path, body, signal) {
    return request(path, { method: "PUT", body, signal });
}
export function del(path, signal) {
    return request(path, { method: "DELETE", signal });
}
/**
 * GET текстового ответа (метрики Prometheus) — без JSON-парсинга.
 */
export async function getText(path, signal) {
    const resp = await fetch(path, { signal, credentials: "same-origin" });
    if (!resp.ok) {
        throw new ApiError(resp.status, `HTTP ${resp.status}`);
    }
    return resp.text();
}
