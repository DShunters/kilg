// thresholds.test.ts — пороги подсветки (AUD-37).
import { describe, it, expect } from "vitest";
import { classify, levelClass, levelToken, fmtContext, isStale, THRESHOLDS, } from "./thresholds.js";
describe("classify", () => {
    it("null/NaN — na (Unavailable, не ok)", () => {
        expect(classify(null, THRESHOLDS.temp)).toBe("na");
        expect(classify(Number.NaN, THRESHOLDS.temp)).toBe("na");
    });
    it("границы warn/crit", () => {
        expect(classify(79.9, THRESHOLDS.temp)).toBe("ok");
        expect(classify(80, THRESHOLDS.temp)).toBe("warn");
        expect(classify(89.9, THRESHOLDS.temp)).toBe("warn");
        expect(classify(90, THRESHOLDS.temp)).toBe("crit");
        expect(classify(150, THRESHOLDS.temp)).toBe("crit");
    });
    it("пороги util/mem/power/fan заданы", () => {
        expect(THRESHOLDS.util).toEqual([85, 95]);
        expect(THRESHOLDS.mem).toEqual([85, 95]);
        expect(THRESHOLDS.power).toEqual([85, 95]);
        expect(THRESHOLDS.fan).toEqual([80, 90]);
    });
});
describe("levelClass / levelToken", () => {
    it("уровни маппятся в CSS-классы", () => {
        expect(levelClass("ok")).toBe("lvl-ok");
        expect(levelClass("warn")).toBe("lvl-warn");
        expect(levelClass("crit")).toBe("lvl-crit");
        expect(levelClass("na")).toBe("lvl-na");
    });
    it("уровни маппятся в CSS-токены", () => {
        expect(levelToken("warn")).toContain("warning");
        expect(levelToken("crit")).toContain("error");
        expect(levelToken("na")).toContain("text-2");
    });
});
describe("fmtContext", () => {
    it("форматирует контекстные окна", () => {
        expect(fmtContext(32768)).toBe("32K");
        expect(fmtContext(131072)).toBe("128K");
        expect(fmtContext(16384)).toBe("16K");
    });
    it("0/undefined/отрицательные — «—» (unknown, не выдумка)", () => {
        expect(fmtContext(0)).toBe("—");
        expect(fmtContext(undefined)).toBe("—");
        expect(fmtContext(-5)).toBe("—");
    });
});
describe("isStale", () => {
    it("устаревание снимка > 120s", () => {
        expect(isStale(60)).toBe(false);
        expect(isStale(120)).toBe(false);
        expect(isStale(121)).toBe(true);
    });
});
