// metrics.test.ts — тесты парсера Prometheus и агрегатов (AUD-37).
import { describe, it, expect } from "vitest";
import { parsePrometheus, labelsKey, matches, sumMetric, samplesOf, histogramQuantile, RateTracker, parseLabels, emptyPrometheus, } from "./metrics.js";
const SAMPLE_EXPOSITION = [
    "# HELP llm_requests_total Total requests.",
    "# TYPE llm_requests_total counter",
    'llm_requests_total{provider="heavy",status="completed"} 42',
    'llm_requests_total{provider="litellm",status="failed"} 3',
    "# TYPE llm_requests_active gauge",
    "llm_requests_active 7",
    "# TYPE llm_generation_duration_seconds histogram",
    'llm_generation_duration_seconds_bucket{provider="heavy",le="0.5"} 5',
    'llm_generation_duration_seconds_bucket{provider="heavy",le="1"} 9',
    'llm_generation_duration_seconds_bucket{provider="heavy",le="+Inf"} 10',
    'llm_generation_duration_seconds_count{provider="heavy"} 10',
    'llm_generation_duration_seconds_sum{provider="heavy"} 8.5',
    "malformed line without value",
].join("\n");
describe("parsePrometheus", () => {
    it("парсит counter/gauge с метками", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        const fam = d.families.get("llm_requests_total");
        expect(fam).toBeDefined();
        expect(fam?.type).toBe("counter");
        expect(fam?.samples).toHaveLength(2);
        expect(fam?.samples[0]?.labels).toEqual({
            provider: "heavy",
            status: "completed",
        });
        expect(fam?.samples[0]?.value).toBe(42);
    });
    it("битые строки считаются в parseErrors, не роняя парсер", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        expect(d.parseErrors).toBeGreaterThanOrEqual(1);
        expect(d.families.has("llm_requests_active")).toBe(true);
    });
    it("агрегирует histogram-серии в базовое имя", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        const h = d.families.get("llm_generation_duration_seconds");
        expect(h?.type).toBe("histogram");
        expect(h?.count).toBe(10);
        expect(h?.sum).toBe(8.5);
        expect(h?.buckets?.get("0.5")).toBe(5);
        expect(h?.buckets?.get("+Inf")).toBe(10);
    });
    it("пустой ввод — пустые данные", () => {
        const d = parsePrometheus("");
        expect(d.families.size).toBe(0);
        expect(emptyPrometheus().families.size).toBe(0);
    });
});
describe("parseLabels", () => {
    it("разбирает метки и escape-последовательности", () => {
        const labels = parseLabels('{provider="heavy",msg="say \\"hi\\""}');
        expect(labels.provider).toBe("heavy");
        expect(labels.msg).toBe('say "hi"');
    });
    it("пустые метки — пустой объект", () => {
        expect(parseLabels(undefined)).toEqual({});
        expect(parseLabels("{}")).toEqual({});
    });
});
describe("labelsKey / matches / sumMetric", () => {
    it("labelsKey сортирует метки (стабильный ключ)", () => {
        const a = labelsKey({ b: "2", a: "1" });
        const b = labelsKey({ a: "1", b: "2" });
        expect(a).toBe(b);
        expect(a).toBe("a=1,b=2");
    });
    it("matches — подмножество меток", () => {
        expect(matches({ provider: "heavy", status: "ok" }, { provider: "heavy" }))
            .toBe(true);
        expect(matches({ provider: "heavy" }, { provider: "litellm" })).toBe(false);
    });
    it("sumMetric суммирует по фильтру; null если family нет", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        expect(sumMetric(d, "llm_requests_total", { status: "completed" })).toBe(42);
        expect(sumMetric(d, "llm_requests_total", { provider: "heavy" })).toBe(42);
        expect(sumMetric(d, "missing_metric")).toBeNull();
        expect(sumMetric(d, "llm_requests_active")).toBe(7);
    });
    it("samplesOf фильтрует по меткам", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        const s = samplesOf(d, "llm_requests_total", { provider: "litellm" });
        expect(s).toHaveLength(1);
        expect(s[0]?.value).toBe(3);
    });
});
describe("histogramQuantile", () => {
    it("p50 интерполирует внутри bucket'ов", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        const h = d.families.get("llm_generation_duration_seconds");
        // count=10; p50 → target 5 → bucket le=0.5 count 5 → граница 0.5
        const q = histogramQuantile(h, 0.5);
        expect(q).not.toBeNull();
        expect(q).toBeGreaterThanOrEqual(0);
        expect(q).toBeLessThanOrEqual(0.5);
    });
    it("null когда histogram-серий нет (Unavailable)", () => {
        const d = parsePrometheus(SAMPLE_EXPOSITION);
        expect(histogramQuantile(undefined, 0.5)).toBeNull();
        expect(histogramQuantile(d.families.get("llm_requests_active"), 0.5))
            .toBeNull();
    });
});
describe("RateTracker", () => {
    function dataAt(at, value) {
        const d = emptyPrometheus();
        d.at = at;
        const fam = { type: "counter", samples: [
                { labels: { provider: "heavy" }, value },
            ] };
        d.families.set("llm_requests_failed_total", fam);
        return d;
    }
    it("первый снимок — null (Unavailable, не ноль)", () => {
        const t = new RateTracker();
        expect(t.rate(dataAt(1000, 5), "llm_requests_failed_total")).toBeNull();
    });
    it("второй снимок — delta/dt", () => {
        const t = new RateTracker();
        t.rate(dataAt(1000, 5), "llm_requests_failed_total");
        const r = t.rate(dataAt(2000, 15), "llm_requests_failed_total");
        expect(r).not.toBeNull();
        expect(r).toBeCloseTo(10, 6); // 10 единиц за 1s
    });
    it("сброс счётчика (negative delta) — value/dt", () => {
        const t = new RateTracker();
        t.rate(dataAt(1000, 100), "llm_requests_failed_total");
        const r = t.rate(dataAt(2000, 50), "llm_requests_failed_total"); // рестарт
        expect(r).not.toBeNull();
        expect(r).toBeCloseTo(50, 6); // 50/1s
    });
    it("reset очищает состояние", () => {
        const t = new RateTracker();
        t.rate(dataAt(1000, 5), "llm_requests_failed_total");
        t.reset();
        expect(t.rate(dataAt(2000, 15), "llm_requests_failed_total")).toBeNull();
    });
    it("фильтр меток применяется", () => {
        const t = new RateTracker();
        const d1 = dataAt(1000, 5);
        // фильтр не совпадает → null (family есть, метрика не найдена)
        expect(t.rate(d1, "llm_requests_failed_total", { provider: "x" })).toBeNull();
    });
});
