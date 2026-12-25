package kafka

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
)

// fakeLagClient — lagTopicSource-заглушка.
type fakeLagClient struct {
	partitions map[string][]int32
	offsets    map[string]int64
	err        error
	offsetErr  error
}

func (f *fakeLagClient) Partitions(topic string) ([]int32, error) {
	if f.err != nil {
		return nil, f.err
	}

	return f.partitions[topic], nil
}

func (f *fakeLagClient) GetOffset(
	topic string,
	partition int32,
	_ int64,
) (int64, error) {
	if f.err != nil {
		return 0, f.err
	}

	if f.offsetErr != nil {
		return 0, f.offsetErr
	}

	return f.offsets[topic], nil
}

// fakeLagAdmin — lagGroupSource-заглушка.
type fakeLagAdmin struct {
	resp *sarama.OffsetFetchResponse
	err  error
}

func (f *fakeLagAdmin) ListConsumerGroupOffsets(
	string, map[string][]int32,
) (*sarama.OffsetFetchResponse, error) {
	return f.resp, f.err
}

func newTestLagExporter(
	client lagTopicSource,
	admin lagGroupSource,
) (*LagExporter, *prometheus.GaugeVec) {
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "test_lag"},
		[]string{labelTopic, labelPartition},
	)

	return &LagExporter{
		client:     client,
		admin:      admin,
		group:      "test-group",
		topicsList: []string{testTopic},
		gauge:      gauge,
		log:        slog.Default(),
	}, gauge
}

// testTopic — имя топика в тестах lag-экспортера.
const testTopic = "llm.requests"

func TestComputeLag(t *testing.T) {
	resp := &sarama.OffsetFetchResponse{
		Blocks: map[string]map[int32]*sarama.OffsetFetchResponseBlock{
			testTopic: {
				0: {Offset: 42, Err: sarama.ErrNoError},
				1: {Offset: -1, Err: sarama.ErrNoError},
				2: {Offset: 10, Err: sarama.ErrUnknown},
			},
		},
	}

	cases := []struct {
		name      string
		partition int32
		newest    int64
		want      int64
	}{
		{"обычный lag", 0, 100, 58},
		{"offset -1 -> 0", 1, 100, 0},
		{"ошибка блока -> 0", 2, 100, 0},
		{"нет partition -> 0", 3, 100, 0},
		{"отрицательный lag -> 0", 0, 10, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := computeLag(resp, testTopic, tc.partition, tc.newest); got != tc.want {
				t.Errorf("computeLag = %d, want %d", got, tc.want)
			}
		})
	}

	if got := computeLag(nil, testTopic, 0, 100); got != 0 {
		t.Errorf("nil response = %d, want 0", got)
	}
}

func TestLagExporterScrapeOnce(t *testing.T) {
	client := &fakeLagClient{
		partitions: map[string][]int32{testTopic: {0, 1}},
		offsets:    map[string]int64{testTopic: 100},
	}
	admin := &fakeLagAdmin{
		resp: &sarama.OffsetFetchResponse{
			Blocks: map[string]map[int32]*sarama.OffsetFetchResponseBlock{
				testTopic: {
					0: {Offset: 95, Err: sarama.ErrNoError},
					// partition 1 отсутствует -> 0.
				},
			},
		},
	}

	exp, gauge := newTestLagExporter(client, admin)
	exp.scrapeOnce(context.Background())

	l := prometheus.NewRegistry()
	_ = l.Register(gauge)

	metrics, err := l.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}

	if len(metrics) != 1 || len(metrics[0].GetMetric()) != 2 {
		t.Fatalf("metrics = %+v", metrics)
	}

	got := map[string]float64{}

	for _, m := range metrics[0].GetMetric() {
		key := ""

		for _, lp := range m.GetLabel() {
			if lp.GetName() == labelPartition {
				key = lp.GetValue()
			}
		}

		got[key] = m.GetGauge().GetValue()
	}

	if got["0"] != 5 {
		t.Errorf("lag partition 0 = %v, want 5", got["0"])
	}

	if got["1"] != 0 {
		t.Errorf("lag partition 1 = %v, want 0", got["1"])
	}
}

func TestLagExporterAdminError(t *testing.T) {
	client := &fakeLagClient{
		partitions: map[string][]int32{testTopic: {0}},
		offsets:    map[string]int64{testTopic: 1},
	}
	admin := &fakeLagAdmin{err: errors.New("broker down")}

	exp, _ := newTestLagExporter(client, admin)

	// Ошибка admin не паникует и не пишет gauge.
	exp.scrapeOnce(context.Background())
}

func TestLagExporterCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	client := &fakeLagClient{err: errors.New("must not be called")}
	exp, _ := newTestLagExporter(client, &fakeLagAdmin{})

	// Отменённый ctx — scrapeOnce выходит сразу.
	exp.scrapeOnce(ctx)
}
