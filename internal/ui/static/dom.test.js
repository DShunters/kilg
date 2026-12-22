// dom.test.ts — DOM-хелперы: экранирование и форматирование (AUD-37).
import { describe, it, expect } from "vitest";
import { esc, fmtNum, fmtDur, fmtAgo } from "./dom.js";
describe("esc", () => {
    it("экранирует опасные символы (XSS)", () => {
        expect(esc('<script>alert("x")</script>')).toBe("&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;");
        expect(esc("a & b")).toBe("a &amp; b");
        expect(esc("it's")).toBe("it&#39;s");
    });
    it("null/undefined → пустая строка", () => {
        expect(esc(null)).toBe("");
        expect(esc(undefined)).toBe("");
    });
});
describe("fmtNum", () => {
    it("K/M-суффиксы", () => {
        expect(fmtNum(1500)).toBe("1.5K");
        expect(fmtNum(2_500_000)).toBe("2.5M");
    });
    it("NaN/Infinity — «—»", () => {
        expect(fmtNum(Number.NaN)).toBe("—");
        expect(fmtNum(Number.POSITIVE_INFINITY)).toBe("—");
    });
    it("малые значения без суффикса", () => {
        expect(fmtNum(42)).toBe("42");
        expect(fmtNum(3.14)).toBe("3.1");
    });
});
describe("fmtDur", () => {
    it("мс/секунды/минуты/часы", () => {
        expect(fmtDur(0.5)).toBe("500ms");
        expect(fmtDur(1.5)).toBe("1.5s");
        expect(fmtDur(65)).toBe("1m 5s");
        expect(fmtDur(3700)).toBe("1h 1m");
    });
    it("NaN — «—»", () => {
        expect(fmtDur(Number.NaN)).toBe("—");
    });
});
describe("fmtAgo", () => {
    it("недавнее время — «назад»", () => {
        const iso = new Date(Date.now() - 90_000).toISOString();
        expect(fmtAgo(iso)).toContain("назад");
    });
    it("невалидный ввод — «—»", () => {
        expect(fmtAgo(undefined)).toBe("—");
        expect(fmtAgo("not-a-date")).toBe("—");
    });
});
