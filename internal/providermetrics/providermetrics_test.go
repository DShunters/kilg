package providermetrics

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// Тестовые константы (goconst).
const (
	testProviderHeavy    = "heavy"
	testProviderLitellm  = "litellm"
	testMetricsUp        = "provider_metrics_up"
	testScrapeErrorsName = "provider_metrics_scrape_errors_total"
)

func TestParseTargets(t *testing.T) {
	targets, warnings := ParseTargets(
		testProviderHeavy + "|https://example.com/metrics|key1;" +
			testProviderLitellm + "|http://10.0.0.1:9400/metrics",
	)

	if len(targets) != 2 || len(warnings) != 0 {
		t.Fatalf("targets = %+v, warnings = %v", targets, warnings)
	}

	if targets[0].Provider != testProviderHeavy ||
		targets[0].URL != "https://example.com/metrics" ||
		targets[0].APIKey != "key1" {
		t.Errorf("target 0 = %+v", targets[0])
	}

	if targets[1].APIKey != "" {
		t.Errorf("target 1 apiKey = %q, want empty",
			targets[1].APIKey)
	}
}

func TestParseTargetsMalformed(t *testing.T) {
	targets, warnings := ParseTargets(
		"broken-entry;|onlyurl;" + testProviderHeavy + "|;ok|http://x|k",
	)

	if len(targets) != 1 || targets[0].Provider != "ok" {
		t.Errorf("targets = %+v, want only 'ok'", targets)
	}

	if len(warnings) != 3 {
		t.Errorf("warnings = %v, want 3", warnings)
	}
}

func TestParseTargetsWarningsMaskKey(t *testing.T) {
	// AUD-35: apiKey не должен фигурировать в warning'ах (они
	// попадают в логи).
	_, warnings := ParseTargets("ok|http://x|supersecret;bad|entry|supersecret|extra")

	joined := strings.Join(warnings, ";")

	if strings.Contains(joined, "supersecret") {
		t.Errorf("warning leaks apiKey: %s", joined)
	}

	// AUD-40: единая маска секретов (•••last3).
	if !strings.Contains(joined, "•••ret") {
		t.Errorf("warning missing mask: %s", joined)
	}
}

func TestParseTargetsEmpty(t *testing.T) {
	targets, warnings := ParseTargets("  ")

	if len(targets) != 0 || len(warnings) != 0 {
		t.Errorf("targets = %+v, warnings = %v", targets, warnings)
	}
}

// testRegistry — изолированный registry для тестов скрапера.
func testRegistry() *prometheus.Registry {
	return prometheus.NewRegistry()
}

// gatherIndex индексирует families по имени и provider-метку.
func gatherIndex(
	t *testing.T,
	reg *prometheus.Registry,
) (map[string]bool, map[string]string, []*dto.MetricFamily) {
	t.Helper()

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	byName := map[string]bool{}
	providerLabels := map[string]string{}

	for _, f := range families {
		byName[f.GetName()] = true

		for _, m := range f.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == providerLabel {
					providerLabels[f.GetName()] = lp.GetValue()
				}
			}
		}
	}

	return byName, providerLabels, families
}

func TestScraperScrapeAndCollect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer k1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}

			_, _ = w.Write([]byte(
				"# HELP llamacpp:tokens_predicted_total gen\n" +
					"# TYPE llamacpp:tokens_predicted_total counter\n" +
					"llamacpp:tokens_predicted_total 42\n" +
					"# TYPE llamacpp:requests_processing gauge\n" +
					"llamacpp:requests_processing 1\n" +
					"# TYPE llamacpp:latency histogram\n" +
					"llamacpp:latency_bucket{le=\"1\"} 5\n" +
					"llamacpp:latency_bucket{le=\"+Inf\"} 9\n" +
					"llamacpp:latency_count 9\n" +
					"llamacpp:latency_sum 12.5\n"))
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{
			Provider: testProviderHeavy,
			URL:      srv.URL,
			APIKey:   "k1",
		}},
		Log: slog.Default(),
	}, reg)

	s.scrapeOnce(context.Background())

	byName, _, families := gatherIndex(t, reg)

	wants := []string{
		"llamacpp:tokens_predicted_total",
		"llamacpp:requests_processing",
		"llamacpp:latency",
		testMetricsUp,
		"provider_metrics_last_scrape_timestamp_seconds",
	}

	for _, want := range wants {
		if !byName[want] {
			t.Errorf("missing family %q", want)
		}
	}

	// up = 1 после успеха.
	for _, f := range families {
		if f.GetName() != testMetricsUp {
			continue
		}

		if f.GetMetric()[0].GetGauge().GetValue() != 1 {
			t.Error("provider_metrics_up != 1 after success")
		}
	}
}

// TestScraperProviderLabel проверяет метку provider и отсутствие
// дублирования при наличии своей label'ы у провайдера.
func TestScraperProviderLabel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(
				"# TYPE llamacpp:tokens_predicted_total gen\n" +
					"llamacpp:tokens_predicted_total 42\n"))
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{
			Provider: testProviderHeavy,
			URL:      srv.URL,
		}},
		Log: slog.Default(),
	}, reg)

	s.scrapeOnce(context.Background())

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	for _, f := range families {
		if f.GetName() != "llamacpp:tokens_predicted_total" {
			continue
		}

		count := 0

		for _, lp := range f.GetMetric()[0].GetLabel() {
			if lp.GetName() == providerLabel {
				count++

				if lp.GetValue() != testProviderHeavy {
					t.Errorf("provider label = %q",
						lp.GetValue())
				}
			}
		}

		if count != 1 {
			t.Errorf("provider labels = %d, want 1", count)
		}
	}
}

func TestScraperFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{Provider: testProviderLitellm, URL: srv.URL}},
		Log:     slog.Default(),
	}, reg)

	s.scrapeOnce(context.Background())

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	var upValue, errCount float64

	for _, f := range families {
		switch f.GetName() {
		case testMetricsUp:
			upValue = f.GetMetric()[0].GetGauge().GetValue()
		case testScrapeErrorsName:
			errCount = f.GetMetric()[0].GetCounter().GetValue()
		}
	}

	if upValue != 0 {
		t.Errorf("up = %v, want 0", upValue)
	}

	if errCount != 1 {
		t.Errorf("errors = %v, want 1", errCount)
	}
}

func TestScraperStaleSnapshotKept(t *testing.T) {
	attempts := 0

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			attempts++

			if attempts == 1 {
				_, _ = w.Write([]byte(
					"# TYPE llamacpp:gauge gauge\nllamacpp:gauge 7\n"))

				return
			}

			w.WriteHeader(http.StatusBadGateway)
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{Provider: testProviderHeavy, URL: srv.URL}},
		Log:     slog.Default(),
	}, reg)

	s.scrapeOnce(context.Background())
	s.scrapeOnce(context.Background())

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	found := false

	for _, f := range families {
		if f.GetName() == "llamacpp:gauge" &&
			f.GetMetric()[0].GetGauge().GetValue() == 7 {
			found = true
		}
	}

	if !found {
		t.Error("stale snapshot not kept after failure")
	}
}

func TestScraperProviderLabelNotDuplicated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(
				"# TYPE x_counter c\n" +
					`x_counter{provider="own"} 3` + "\n"))
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{Provider: testProviderHeavy, URL: srv.URL}},
		Log:     slog.Default(),
	}, reg)

	s.scrapeOnce(context.Background())

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	for _, f := range families {
		if f.GetName() != "x_counter" {
			continue
		}

		count := 0

		for _, lp := range f.GetMetric()[0].GetLabel() {
			if lp.GetName() == "provider" {
				count++

				if lp.GetValue() != "own" {
					t.Errorf("provider label overwritten: %q",
						lp.GetValue())
				}
			}
		}

		if count != 1 {
			t.Errorf("provider labels = %d, want 1", count)
		}
	}
}

func TestScraperGarbageExposition(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			// Битая exposition — не должна паниковать.
			_, _ = w.Write([]byte("not a metric family\n???"))
		},
	))
	defer srv.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{{Provider: testProviderHeavy, URL: srv.URL}},
		Log:     slog.Default(),
	}, reg)

	// expfmt tolerates unknown lines; gather должен пройти.
	s.scrapeOnce(context.Background())

	if _, err := reg.Gather(); err != nil &&
		!strings.Contains(err.Error(), "text") {
		t.Fatalf("gather after garbage: %v", err)
	}
}

// TestScraperParallelIsolation — AUD-37: targets скрейпятся
// параллельно; медленный endpoint не блокирует быстрые (у каждого
// независимый таймаут).
func TestScraperParallelIsolation(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
			}

			_, _ = w.Write([]byte("llamacpp:requests_processing 0\n"))
		},
	))
	defer slow.Close()

	fast := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("llamacpp:requests_processing 1\n"))
		},
	))
	defer fast.Close()

	reg := testRegistry()

	s := New(Config{
		Targets: []Target{
			{Provider: "slowprov", URL: slow.URL},
			{Provider: "fastprov", URL: fast.URL},
		},
		Timeout: 300 * time.Millisecond,
		Log:     slog.Default(),
	}, reg)

	s.scrapeOnce(context.Background())

	up := upGaugesByProvider(t, reg)

	if up["fastprov"] != 1 {
		t.Errorf("fastprov up = %v, want 1 (не должен голодать)", up["fastprov"])
	}

	if up["slowprov"] != 0 {
		t.Errorf("slowprov up = %v, want 0 (таймаут изолирован)", up["slowprov"])
	}
}

// upGaugesByProvider — provider → значение provider_metrics_up.
func upGaugesByProvider(
	t *testing.T,
	reg *prometheus.Registry,
) map[string]float64 {
	t.Helper()

	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	up := map[string]float64{}

	for _, f := range fams {
		if f.GetName() != "provider_metrics_up" {
			continue
		}

		for _, m := range f.GetMetric() {
			prov := ""

			for _, l := range m.GetLabel() {
				if l.GetName() == "provider" {
					prov = l.GetValue()
				}
			}

			up[prov] = m.GetGauge().GetValue()
		}
	}

	return up
}

// TestSetTargetsHotSwap — AUD-40: цели скрапа меняются
// горячо без рестарта.
func TestSetTargetsHotSwap(t *testing.T) {
	s := New(Config{Targets: []Target{{Provider: "a", URL: "http://a"}}},
		prometheus.NewRegistry())

	if len(s.Targets()) != 1 {
		t.Fatalf("targets = %v", s.Targets())
	}

	s.SetTargets([]Target{
		{Provider: "b", URL: "http://b"},
		{Provider: "c", URL: "http://c"},
	})

	got := s.Targets()
	if len(got) != 2 || got[0].Provider != "b" {
		t.Errorf("targets after swap = %v", got)
	}
}

// TestSetTargetsPurgeStaleSnapshot — AUD-40: после горячего
// удаления цели провайдер вычищается из снимка и из меток
// gauge-векторов (иначе устаревшие метрики экспонировались бы).
func TestSetTargetsPurgeStaleSnapshot(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("llamacpp:requests_processing 1\n"))
	})

	srvA := httptest.NewServer(handler)
	defer srvA.Close()

	srvB := httptest.NewServer(handler)
	defer srvB.Close()

	reg := prometheus.NewRegistry()

	s := New(Config{Targets: []Target{
		{Provider: "a", URL: srvA.URL},
		{Provider: "b", URL: srvB.URL},
	}}, reg)

	s.scrapeOnce(context.Background())

	s.mu.Lock()
	snapshotLen := len(s.snapshot)
	s.mu.Unlock()

	if snapshotLen != 2 {
		t.Fatalf("snapshot = %d, want 2", snapshotLen)
	}

	s.SetTargets([]Target{{Provider: "a", URL: srvA.URL}})
	s.scrapeOnce(context.Background())

	s.mu.Lock()
	_, stale := s.snapshot["b"]
	s.mu.Unlock()

	if stale {
		t.Error("stale snapshot entry for removed provider b")
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}

	for _, mf := range mfs {
		if mf.GetName() != "provider_metrics_up" {
			continue
		}

		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == providerLabel && l.GetValue() == "b" {
					t.Error("stale up series for removed provider b")
				}
			}
		}
	}
}
