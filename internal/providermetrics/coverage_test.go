package providermetrics

// coverage_test.go — маскирование секретов, String target,
// цикл Run и конвертация dto-метрик во все типы.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// ---- маскирование ----

func TestMaskTargetKeysMultiple(t *testing.T) {
	got := MaskTargetKeys(
		testProviderHeavy + "|https://deep.llm.net/metrics|MEGASECRET1;" +
			testProviderLitellm + "|http://fast.llm.net:9400/metrics|MEGASECRET2",
	)

	if strings.Contains(got, "MEGASECRET") {
		t.Errorf("ключи не замаскированы: %s", got)
	}

	if !strings.Contains(got, "•••ET1") || !strings.Contains(got, "•••ET2") {
		t.Errorf("маска неверна: %s", got)
	}
}

func TestMaskKeyBranches(t *testing.T) {
	cases := map[string]string{
		"":       "",
		"ab":     "••",
		"abcd":   "•••bcd",
		"secret": "•••ret",
	}

	for in, want := range cases {
		if got := MaskKey(in); got != want {
			t.Errorf("MaskKey(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTargetString(t *testing.T) {
	target := Target{
		Provider: testProviderHeavy,
		URL:      "https://deep.llm.net/metrics",
	}

	want := testProviderHeavy + "=https://deep.llm.net/metrics"
	if got := target.String(); got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestParseTargetsSkipsEmptySegments(t *testing.T) {
	targets, warnings := ParseTargets(
		testProviderHeavy + "|http://a.test;;" + testProviderLitellm + "|http://b.test",
	)

	if len(targets) != 2 || len(warnings) != 0 {
		t.Errorf("targets = %+v, warnings = %v", targets, warnings)
	}
}

// ---- Run: фоновый цикл скрейпа ----

func TestScraperRunLoop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("up_metric 1\n"))
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{
			Provider: testProviderHeavy,
			URL:      srv.URL,
		}},
		Interval: 10 * time.Millisecond,
		Timeout:  time.Second,
	}, reg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})

	go func() {
		s.Run(ctx)
		close(done)
	}()

	// Дожидаемся первого успешного скрейпа.
	deadline := time.Now().Add(3 * time.Second)

	for time.Now().Before(deadline) {
		byName, _, _ := gatherIndex(t, reg)
		if byName[testMetricsUp] {
			break
		}

		time.Sleep(10 * time.Millisecond)
	}

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run не завершился по отмене ctx")
	}

	byName, _, _ := gatherIndex(t, reg)
	if !byName[testMetricsUp] {
		t.Error("provider_metrics_up не экспонирован")
	}
}

func TestScrapeTargetInvalidURL(t *testing.T) {
	s := &Scraper{
		timeout: time.Second,
		client:  &http.Client{},
	}

	_, err := s.scrapeTarget(context.Background(), Target{
		Provider: testProviderHeavy,
		URL:      "://bad",
	})
	if err == nil || !strings.Contains(err.Error(), "create request") {
		t.Errorf("err = %v", err)
	}
}

// ---- dtoMetricToProm: все ветки типов ----

func TestDtoMetricToPromNilMetric(t *testing.T) {
	family := &dto.MetricFamily{
		Name: ptrString("probe"),
		Type: enumPtr(dto.MetricType_GAUGE),
	}

	if m := dtoMetricToProm(nil, family, testProviderHeavy); m != nil {
		t.Errorf("nil metric = %v", m)
	}
}

func TestDtoMetricToPromUntypedBranches(t *testing.T) {
	// UNTYPED + gauge -> gauge-метрика.
	untypedGauge := &dto.MetricFamily{
		Name: ptrString("untyped_gauge"),
		Type: enumPtr(dto.MetricType_UNTYPED),
		Metric: []*dto.Metric{{
			Gauge: &dto.Gauge{Value: ptrFloat(5)},
		}},
	}

	if m := dtoMetricToProm(
		untypedGauge.Metric[0], untypedGauge, testProviderHeavy,
	); m == nil {
		t.Error("UNTYPED+gauge: метрика потеряна")
	}

	// UNTYPED без gauge -> counter-путь.
	untypedCounter := &dto.MetricFamily{
		Name: ptrString("untyped_counter"),
		Type: enumPtr(dto.MetricType_UNTYPED),
		Metric: []*dto.Metric{{
			Counter: &dto.Counter{Value: ptrFloat(7)},
		}},
	}

	if m := dtoMetricToProm(
		untypedCounter.Metric[0], untypedCounter, testProviderHeavy,
	); m == nil {
		t.Error("UNTYPED+counter: метрика потеряна")
	}

	// Неизвестный тип -> nil (без паники).
	unknown := &dto.MetricFamily{
		Name: ptrString("unknown_family"),
		Type: enumPtr(dto.MetricType(99)),
		Metric: []*dto.Metric{{
			Gauge: &dto.Gauge{Value: ptrFloat(1)},
		}},
	}

	if m := dtoMetricToProm(
		unknown.Metric[0], unknown, testProviderHeavy,
	); m != nil {
		t.Errorf("unknown type = %v, want nil", m)
	}
}

func TestDtoMetricToPromSummary(t *testing.T) {
	family := &dto.MetricFamily{
		Name: ptrString("request_latency"),
		Help: ptrString("latency"),
		Type: enumPtr(dto.MetricType_SUMMARY),
		Metric: []*dto.Metric{{
			Summary: &dto.Summary{
				SampleCount: ptrUint(3),
				SampleSum:   ptrFloat(30),
				Quantile: []*dto.Quantile{{
					Quantile: ptrFloat(0.5),
					Value:    ptrFloat(10),
				}},
			},
		}},
	}

	m := dtoMetricToProm(
		family.Metric[0], family, testProviderLitellm,
	)
	if m == nil {
		t.Fatal("summary-метрика потеряна")
	}
}

func TestConstMetricInvalidLabels(t *testing.T) {
	desc := prometheus.NewDesc(
		"probe_metric", "help", []string{providerLabel}, nil,
	)

	// Не совпало число label values -> ошибка -> nil.
	if m := constMetric(desc, prometheus.GaugeValue, 1, nil); m != nil {
		t.Errorf("metric = %v, want nil", m)
	}
}

func TestConstHistogramBranches(t *testing.T) {
	desc := prometheus.NewDesc(
		"probe_hist", "help", []string{providerLabel}, nil,
	)

	// Нет histogram в dto -> nil.
	if m := constHistogram(&dto.Metric{}, desc, []string{testProviderHeavy}); m != nil {
		t.Errorf("empty histogram = %v, want nil", m)
	}

	h := &dto.Metric{
		Histogram: &dto.Histogram{
			SampleCount: ptrUint(2),
			SampleSum:   ptrFloat(4),
			Bucket: []*dto.Bucket{{
				UpperBound:      ptrFloat(10),
				CumulativeCount: ptrUint(2),
			}},
		},
	}

	// Ошибка NewConstHistogram (label values) -> nil.
	if m := constHistogram(h, desc, nil); m != nil {
		t.Errorf("bad labels = %v, want nil", m)
	}

	if m := constHistogram(h, desc, []string{testProviderHeavy}); m == nil {
		t.Error("валидный histogram потерян")
	}
}

func TestConstSummaryBranches(t *testing.T) {
	desc := prometheus.NewDesc(
		"probe_sum", "help", []string{providerLabel}, nil,
	)

	// Нет summary в dto -> nil.
	if m := constSummary(&dto.Metric{}, desc, []string{testProviderHeavy}); m != nil {
		t.Errorf("empty summary = %v, want nil", m)
	}

	sm := &dto.Metric{
		Summary: &dto.Summary{
			SampleCount: ptrUint(1),
			SampleSum:   ptrFloat(2),
			Quantile: []*dto.Quantile{{
				Quantile: ptrFloat(0.9),
				Value:    ptrFloat(2),
			}},
		},
	}

	// Ошибка NewConstSummary (label values) -> nil.
	if m := constSummary(sm, desc, nil); m != nil {
		t.Errorf("bad labels = %v, want nil", m)
	}

	if m := constSummary(sm, desc, []string{testProviderHeavy}); m == nil {
		t.Error("валидный summary потерян")
	}
}

func TestMetricLabelsExistingProvider(t *testing.T) {
	metric := &dto.Metric{
		Label: []*dto.LabelPair{
			{Name: ptrString("url"), Value: ptrString("http://x")},
			{Name: ptrString(providerLabel), Value: ptrString("custom")},
		},
	}

	names, values := metricLabels(metric, testProviderHeavy)

	// Имена отсортированы; provider не дублируется.
	if len(names) != 2 || names[0] != providerLabel || names[1] != "url" {
		t.Errorf("names = %v", names)
	}

	if values[0] != "custom" || values[1] != "http://x" {
		t.Errorf("values = %v", values)
	}
}

func ptrFloat(v float64) *float64 { return &v }
func ptrUint(v uint64) *uint64    { return &v }
func ptrString(v string) *string  { return &v }

func enumPtr(v dto.MetricType) *dto.MetricType { return &v }
