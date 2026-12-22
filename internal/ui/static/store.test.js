// store.test.ts — пользовательские настройки (AUD-37).
// localStorage мокается in-memory (окружение node).
import { describe, it, expect, beforeEach, vi } from "vitest";
import { getSettings, saveSettings, rangeSeconds, rangeLabel, DEFAULT_SETTINGS, } from "./store.js";
function makeLocalStorageMock() {
    const m = new Map();
    return m;
}
let ls;
beforeEach(() => {
    ls = makeLocalStorageMock();
    vi.stubGlobal("localStorage", {
        getItem: (k) => ls.get(k) ?? null,
        setItem: (k, v) => {
            ls.set(k, String(v));
        },
        removeItem: (k) => {
            ls.delete(k);
        },
        clear: () => ls.clear(),
    });
});
describe("getSettings", () => {
    it("дефолты без сохранённых настроек", () => {
        const s = getSettings();
        expect(s.refreshSec).toBe(DEFAULT_SETTINGS.refreshSec);
        expect(s.defaultRange).toBe(DEFAULT_SETTINGS.defaultRange);
        expect(s.density).toBe(DEFAULT_SETTINGS.density);
    });
    it("битый JSON — дефолты (не падение)", () => {
        ls.set("kilg-settings", "{not json");
        expect(getSettings().refreshSec).toBe(DEFAULT_SETTINGS.refreshSec);
    });
    it("/clamp refreshSec и валидация полей", () => {
        ls.set("kilg-settings", JSON.stringify({
            refreshSec: 99999,
            defaultRange: "bogus",
            density: "weird",
        }));
        const s = getSettings();
        expect(s.refreshSec).toBe(3600); // clamp
        expect(s.defaultRange).toBe("1h"); // fallback
        expect(s.density).toBe("comfortable"); // fallback
    });
});
describe("saveSettings", () => {
    it("слияние с существующими настройками", () => {
        saveSettings({ refreshSec: 30 });
        saveSettings({ density: "compact" });
        const s = getSettings();
        expect(s.refreshSec).toBe(30);
        expect(s.density).toBe("compact");
    });
    it("персистентность через localStorage", () => {
        saveSettings({ defaultRange: "24h" });
        expect(ls.has("kilg-settings")).toBe(true);
        expect(getSettings().defaultRange).toBe("24h");
    });
});
describe("rangeSeconds / rangeLabel", () => {
    it("диапазоны в секундах", () => {
        expect(rangeSeconds("5m")).toBe(300);
        expect(rangeSeconds("1h")).toBe(3600);
        expect(rangeSeconds("7d")).toBe(604800);
    });
    it("метки диапазонов", () => {
        expect(rangeLabel("1h")).toBe("1H");
    });
});
