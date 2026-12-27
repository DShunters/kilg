// dom.ts — безопасные DOM-хелперы (AUD-37).
// Правило XSS: весь выводимый текст проходит esc(); innerHTML
// используется только с заранее собранной разметкой + esc().
/** Экранирование для вставки в HTML-текст/атрибуты. */
export function esc(s) {
    return String(s ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#39;");
}
/** Создание элемента с классом и текстом. */
export function el(tag, opts = {}) {
    const node = document.createElement(tag);
    if (opts.class)
        node.className = opts.class;
    if (opts.text !== undefined)
        node.textContent = opts.text;
    if (opts.attrs) {
        for (const [k, v] of Object.entries(opts.attrs)) {
            node.setAttribute(k, v);
        }
    }
    return node;
}
/** Форматирование байт/секунд для KPI. */
export function fmtNum(n) {
    if (!Number.isFinite(n))
        return "—";
    if (Math.abs(n) >= 1_000_000)
        return (n / 1_000_000).toFixed(1) + "M";
    if (Math.abs(n) >= 1_000)
        return (n / 1_000).toFixed(1) + "K";
    return Number.isInteger(n) ? String(n) : n.toFixed(1);
}
/** Форматирование длительности (сек) в человекочитаемый вид. */
export function fmtDur(sec) {
    if (!Number.isFinite(sec))
        return "—";
    if (sec < 1)
        return Math.round(sec * 1000) + "ms";
    if (sec < 60)
        return sec.toFixed(1) + "s";
    const m = Math.floor(sec / 60);
    if (m < 60)
        return m + "m " + Math.round(sec % 60) + "s";
    return Math.floor(m / 60) + "h " + (m % 60) + "m";
}
/** Относительное время от ISO-строки. */
export function fmtAgo(iso) {
    if (!iso)
        return "—";
    const t = Date.parse(iso);
    if (Number.isNaN(t))
        return "—";
    const diff = Math.max(0, Date.now() - t);
    const s = Math.floor(diff / 1000);
    if (s < 60)
        return s + "s назад";
    const m = Math.floor(s / 60);
    if (m < 60)
        return m + "m назад";
    const h = Math.floor(m / 60);
    if (h < 24)
        return h + "h назад";
    return Math.floor(h / 24) + "d назад";
}
