// Package providermetrics скрейпит Prometheus-метрики LLM-
// провайдеров и ре-экспонировать их на registry gateway с меткой
// `provider` (AUD-34).
//
// Источники (плейсхолдеры; реальные значения — в .env):
//
//   - heavy (llama.cpp): https://deep.llm.net/metrics,
//     метрики `llamacpp:*`, требует Bearer-ключ;
//   - litellm GPU-экспортер: http://fast.llm.net:9400/metrics,
//     метрики `nvidia_gpu_*` (энергия и стоимость), без
//     авторизации.
//
// Безопасность:
//
//   - ошибки скрейпа не прерывают работу и не паникуют: gauge
//     `provider_metrics_up` и счётчик
//     `provider_metrics_scrape_errors_total` на каждый target;
//   - при недоступности провайдера последний снимок сохраняется
//     (up=0 сигнализирует устаревание);
//   - имена метрик провайдеров не меняются (`llamacpp:` допустим
//     в exposition-формате); добавляется только метка provider.
package providermetrics

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// DefaultInterval — интервал скрейпа по умолчанию.
const DefaultInterval = 30 * time.Second

// DefaultTimeout — таймаут одного скрейпа по умолчанию.
const DefaultTimeout = 10 * time.Second

// Метки собственных метрик скрапера (AUD-34, goconst).
const (
	providerLabel = "provider"
	urlLabel      = "url"
)

// maskEntry скрывает apiKey в тексте warning'ов, чтобы
// провайдерские токены не фигурировали в логах (AUD-35).
func maskEntry(entry string) string {
	return MaskTargetSeg(entry)
}

// MaskTargetSeg маскирует api_key в одной цели
// (provider|url|api_key) в стиле secret-полей UI (•••last3).
func MaskTargetSeg(entry string) string {
	parts := strings.Split(entry, "|")
	if len(parts) < 3 {
		return entry
	}

	parts[2] = MaskKey(parts[2])

	return strings.Join(parts, "|")
}

// MaskTargetKeys маскирует api_key во всей строке целей
// (seg через ';') — для GET /ui/api/settings и логов (AUD-40).
func MaskTargetKeys(spec string) string {
	segs := strings.Split(spec, ";")

	for i, seg := range segs {
		segs[i] = MaskTargetSeg(seg)
	}

	return strings.Join(segs, ";")
}

// MaskKey — маскирование ключа (•••last3; короткие — все •).
func MaskKey(v string) string {
	if v == "" {
		return ""
	}

	if len(v) <= 3 {
		return strings.Repeat("•", len(v))
	}

	return "•••" + v[len(v)-3:]
}

// Target — endpoint метрик одного провайдера.
type Target struct {
	// Provider: heavy | litellm | ollama.
	Provider string
	// URL метрик провайдера.
	URL string
	// APIKey — Bearer-ключ; пусто = без заголовка.
	APIKey string
}

// String — человекочитаемое представление target.
func (t Target) String() string {
	return t.Provider + "=" + t.URL
}

// ParseTargets разбирает спецификацию
// PROVIDER_METRICS_TARGETS:
//
//	provider|url|apiKey;provider2|url2
//
// apiKey необязателен (2 или 3 части). Пустая спецификация даёт
// пустой список без ошибок. Некорректные записи пропускаются и
// возвращаются отдельным списком предупреждений.
func ParseTargets(spec string) ([]Target, []string) {
	spec = strings.TrimSpace(spec)

	if spec == "" {
		return nil, nil
	}

	var (
		targets  []Target
		warnings []string
	)

	for _, entry := range strings.Split(spec, ";") {
		entry = strings.TrimSpace(entry)

		if entry == "" {
			continue
		}

		parts := strings.Split(entry, "|")

		if len(parts) < 2 || len(parts) > 3 {
			warnings = append(warnings,
				"malformed target entry: "+maskEntry(entry))
			continue
		}

		provider := strings.TrimSpace(parts[0])
		url := strings.TrimSpace(parts[1])
		apiKey := ""

		if len(parts) == 3 {
			apiKey = strings.TrimSpace(parts[2])
		}

		if provider == "" || url == "" {
			warnings = append(warnings,
				"empty provider or url in entry: "+maskEntry(entry))
			continue
		}

		targets = append(targets, Target{
			Provider: provider,
			URL:      url,
			APIKey:   apiKey,
		})
	}

	return targets, warnings
}

// Config — параметры скрапера.
type Config struct {
	Targets  []Target
	Interval time.Duration
	Timeout  time.Duration
	Log      *slog.Logger
}

// Scraper — фоновый скрапер метрик провайдеров +
// prometheus.Collector последнего снимка.
//
// Регистрация выполняется в New (метрики скрапера + сам
// скрапер); запуск — go Run(ctx).
type Scraper struct {
	targets  []Target
	interval time.Duration
	timeout  time.Duration
	client   *http.Client
	log      *slog.Logger

	up     *prometheus.GaugeVec
	errors *prometheus.CounterVec
	lastTS *prometheus.GaugeVec

	mu sync.Mutex
	// snapshot: provider -> families (merged по URL'ам одного
	// провайдера; коллизии имён — первый wins).
	snapshot map[string][]*dto.MetricFamily
}

// New создаёт скрапер, регистрирует его метрики и сам скрапер на
// registry.
func New(cfg Config, reg prometheus.Registerer) *Scraper {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultInterval
	}

	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}

	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}

	f := promauto.With(reg)

	s := &Scraper{
		targets:  cfg.Targets,
		interval: cfg.Interval,
		timeout:  cfg.Timeout,
		client:   &http.Client{},
		log:      cfg.Log,
		snapshot: map[string][]*dto.MetricFamily{},
		up: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "provider_metrics_up",
			Help: "Provider metrics scrape success (1) or failure (0).",
		}, []string{providerLabel, urlLabel}),
		errors: f.NewCounterVec(prometheus.CounterOpts{
			Name: "provider_metrics_scrape_errors_total",
			Help: "Provider metrics scrape errors by target.",
		}, []string{providerLabel, urlLabel}),
		lastTS: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "provider_metrics_last_scrape_timestamp_seconds",
			Help: "Unix time of the last successful provider scrape.",
		}, []string{providerLabel, urlLabel}),
	}

	reg.MustRegister(s)

	return s
}

// SetTargets горячо заменяет цели скрейпа (AUD-40): цикл
// скрейпа читает список под мьютексом, рестарт не нужен.
func (s *Scraper) SetTargets(targets []Target) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.targets = targets
}

// Targets возвращает копию списка целей под мьютексом.
func (s *Scraper) Targets() []Target {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Target, len(s.targets))
	copy(out, s.targets)

	return out
}

// Run скрейпит targets каждые interval до отмены ctx.
func (s *Scraper) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	s.scrapeOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.scrapeOnce(ctx)
		}
	}
}

// scrapeOnce выполняет один цикл скрейпа всех targets.
func (s *Scraper) scrapeOnce(ctx context.Context) {
	// AUD-37: параллельный скрейп targets — один медленный
	// endpoint больше не блокирует остальные (у каждого target'а
	// независимый таймаут, цикл не растягивается на sum timeouts).
	type result struct {
		target   Target
		families []*dto.MetricFamily
		err      error
	}

	s.mu.Lock()
	targets := make([]Target, len(s.targets))
	copy(targets, s.targets)
	s.mu.Unlock()

	results := make([]result, len(targets))

	var wg sync.WaitGroup

	for i, target := range targets {
		wg.Add(1)

		go func(i int, target Target) {
			defer wg.Done()

			families, err := s.scrapeTarget(ctx, target)

			results[i] = result{
				target:   target,
				families: families,
				err:      err,
			}
		}(i, target)
	}

	wg.Wait()

	merged := map[string][]*dto.MetricFamily{}

	for _, res := range results {
		if res.err != nil {
			s.log.Warn(
				"provider metrics scrape failed",
				"provider", res.target.Provider,
				"url", res.target.URL,
				"err", res.err,
			)
			s.recordFailure(res.target)

			continue
		}

		s.recordSuccess(res.target)

		merged[res.target.Provider] = append(
			merged[res.target.Provider], res.families...,
		)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Успешные провайдеры заменяют снимок; провайдеры с ошибками
	// сохраняют последний удачный снимок (устаревание сигнализирует
	// provider_metrics_up=0). AUD-40: цели меняются горячо
	// (SetTargets), поэтому провайдеры, удалённые из списка,
	// вычищаются из снимка и из меток gauge-векторов — иначе
	// их устаревшие метрики экспонировались бы вечно.
	current := make(map[string]bool, len(targets))

	for _, target := range targets {
		current[target.Provider] = true
	}

	for provider := range s.snapshot {
		if current[provider] {
			continue
		}

		delete(s.snapshot, provider)

		s.up.DeletePartialMatch(prometheus.Labels{providerLabel: provider})
		s.errors.DeletePartialMatch(prometheus.Labels{providerLabel: provider})
		s.lastTS.DeletePartialMatch(prometheus.Labels{providerLabel: provider})
	}

	for provider, families := range merged {
		s.snapshot[provider] = families
	}
}

// scrapeTarget получает и парсит метрики одного target.
func (s *Scraper) scrapeTarget(
	ctx context.Context,
	target Target,
) ([]*dto.MetricFamily, error) {
	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(
		reqCtx, http.MethodGet, target.URL, nil,
	)

	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	if target.APIKey != "" {
		req.Header.Set(
			"Authorization", "Bearer "+target.APIKey,
		)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return nil, fmt.Errorf("status %d: %s",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}

	// NewTextParser требует схему валидации явно (common
	// v0.70; zero-value TextParser паникует).
	parser := expfmt.NewTextParser(model.LegacyValidation)

	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("parse exposition: %w", err)
	}

	result := make([]*dto.MetricFamily, 0, len(families))

	for _, family := range families {
		if family == nil || len(family.GetMetric()) == 0 {
			continue
		}

		result = append(result, family)
	}

	return result, nil
}

// recordSuccess обновляет up/last_ts target'а.
func (s *Scraper) recordSuccess(target Target) {
	s.up.WithLabelValues(target.Provider, target.URL).Set(1)
	s.lastTS.WithLabelValues(
		target.Provider, target.URL,
	).Set(float64(time.Now().Unix()))
}

// recordFailure обновляет up и счётчик ошибок target'а.
func (s *Scraper) recordFailure(target Target) {
	s.up.WithLabelValues(target.Provider, target.URL).Set(0)
	s.errors.WithLabelValues(
		target.Provider, target.URL,
	).Inc()
}

// Describe реализует prometheus.Collector. Набор метрик
// динамический (зависит от exposition провайдеров), поэтому
// описания не отправляются; собственные метрики скрапера
// зарегистрированы отдельно в New.
func (s *Scraper) Describe(_ chan<- *prometheus.Desc) {
}

// Collect реализует prometheus.Collector: отдаёт последний
// снимок метрик провайдеров с добавленной меткой provider.
func (s *Scraper) Collect(ch chan<- prometheus.Metric) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for provider, families := range s.snapshot {
		for _, family := range families {
			collectFamily(ch, family, provider)
		}
	}
}

// collectFamily конвертирует MetricFamily в prometheus.Metric,
// добавляя метку provider каждой метрике.
func collectFamily(
	ch chan<- prometheus.Metric,
	family *dto.MetricFamily,
	provider string,
) {
	for _, metric := range family.GetMetric() {
		m := dtoMetricToProm(metric, family, provider)

		if m != nil {
			ch <- m
		}
	}
}

// dtoMetricToProm конвертирует одну dto.Metric. Неподдержимые
// или некорректные метрики пропускаются (без паники).
func dtoMetricToProm(
	metric *dto.Metric,
	family *dto.MetricFamily,
	provider string,
) prometheus.Metric {
	if metric == nil {
		return nil
	}

	labelNames, labelValues := metricLabels(metric, provider)

	desc := prometheus.NewDesc(
		family.GetName(),
		family.GetHelp(),
		labelNames,
		nil,
	)

	switch family.GetType() {
	case dto.MetricType_COUNTER:
		return constMetric(
			desc, prometheus.CounterValue,
			metric.GetCounter().GetValue(), labelValues,
		)
	case dto.MetricType_GAUGE:
		return constMetric(
			desc, prometheus.GaugeValue,
			metric.GetGauge().GetValue(), labelValues,
		)
	case dto.MetricType_UNTYPED:
		// UNTYPED: gauge предпочтительнее counter (значения
		// могут уменьшаться).
		if g := metric.GetGauge(); g != nil {
			return constMetric(
				desc, prometheus.GaugeValue,
				g.GetValue(), labelValues,
			)
		}

		return constMetric(
			desc, prometheus.CounterValue,
			metric.GetCounter().GetValue(), labelValues,
		)
	case dto.MetricType_HISTOGRAM:
		return constHistogram(metric, desc, labelValues)
	case dto.MetricType_SUMMARY:
		return constSummary(metric, desc, labelValues)
	default:
		return nil
	}
}

// constMetric — обёртка над NewConstMetric без паники.
func constMetric(
	desc *prometheus.Desc,
	t prometheus.ValueType,
	v float64,
	labelValues []string,
) prometheus.Metric {
	m, err := prometheus.NewConstMetric(
		desc, t, v, labelValues...,
	)

	if err != nil {
		return nil
	}

	return m
}

// constHistogram конвертирует dto histogram.
func constHistogram(
	metric *dto.Metric,
	desc *prometheus.Desc,
	labelValues []string,
) prometheus.Metric {
	h := metric.GetHistogram()

	if h == nil {
		return nil
	}

	// client_golang v1.12: buckets — map[upperBound]cumCount.
	buckets := make(map[float64]uint64, len(h.GetBucket()))

	for _, b := range h.GetBucket() {
		buckets[b.GetUpperBound()] = b.GetCumulativeCount()
	}

	m, err := prometheus.NewConstHistogram(
		desc,
		h.GetSampleCount(),
		h.GetSampleSum(),
		buckets,
		labelValues...,
	)

	if err != nil {
		return nil
	}

	return m
}

// constSummary конвертирует dto summary.
func constSummary(
	metric *dto.Metric,
	desc *prometheus.Desc,
	labelValues []string,
) prometheus.Metric {
	sm := metric.GetSummary()

	if sm == nil {
		return nil
	}

	qs := make(map[float64]float64, len(sm.GetQuantile()))

	for _, q := range sm.GetQuantile() {
		qs[q.GetQuantile()] = q.GetValue()
	}

	m, err := prometheus.NewConstSummary(
		desc,
		sm.GetSampleCount(),
		sm.GetSampleSum(),
		qs,
		labelValues...,
	)

	if err != nil {
		return nil
	}

	return m
}

// metricLabels собирает имена/значания labels метрики + метку
// provider (если провайдер ещё не использует такое имя label'а).
// Порядок детерминирован (сортировка по имени) — стабильные Desc
// между Collect.
func metricLabels(
	metric *dto.Metric,
	provider string,
) ([]string, []string) {
	type labelPair struct{ name, value string }

	pairs := make([]labelPair, 0, len(metric.GetLabel())+1)
	hasProvider := false

	for _, lp := range metric.GetLabel() {
		pairs = append(pairs, labelPair{lp.GetName(), lp.GetValue()})

		if lp.GetName() == providerLabel {
			hasProvider = true
		}
	}

	if !hasProvider {
		pairs = append(pairs, labelPair{providerLabel, provider})
	}

	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].name < pairs[j].name
	})

	names := make([]string, 0, len(pairs))
	values := make([]string, 0, len(pairs))

	for _, p := range pairs {
		names = append(names, p.name)
		values = append(values, p.value)
	}

	return names, values
}
