package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
)

// lagTopicSource — источник high-watermark offsets (подмножество
// sarama.Client для юнит-тестируемости, AUD-34).
type lagTopicSource interface {
	Partitions(topic string) ([]int32, error)
	GetOffset(
		topic string,
		partition int32,
		time int64,
	) (int64, error)
}

// lagGroupSource — источник committed offsets consumer group
// (подмножество sarama.ClusterAdmin).
type lagGroupSource interface {
	ListConsumerGroupOffsets(
		group string,
		topics map[string][]int32,
	) (*sarama.OffsetFetchResponse, error)
}

// LagExporter периодически вычисляет consumer lag группы и
// пишет его в gauge (AUD-34).
//
// lag = high-watermark partition − committed offset группы;
// при отсутствии committed offset (группа ещё не потребляла)
// lag считается равным 0 — группа ещё ничего не должна.
//
// Ошибки скрейпа не прерывают работу: gauge сохраняет
// последнее значение, ошибка логируется.
type LagExporter struct {
	client     lagTopicSource
	admin      lagGroupSource
	group      string
	topicsList []string
	gauge      *prometheus.GaugeVec
	log        *slog.Logger
}

// NewLagExporter builds a lag exporter over live sarama clients.
func NewLagExporter(
	brokers []string,
	rewrite string,
	tlsCfg TLSConfig,
	group string,
	topics []string,
	gauge *prometheus.GaugeVec,
	log *slog.Logger,
) (*LagExporter, error) {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_4_0_0

	if err := tlsCfg.apply(cfg); err != nil {
		return nil, fmt.Errorf("lag exporter tls: %w", err)
	}

	applyRewrite(cfg, rewrite)

	// Клиент для high-watermark offsets.
	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("lag exporter client: %w", err)
	}

	// ClusterAdmin для committed offsets consumer group
	// (закрывает клиент под собой).
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("lag exporter admin: %w", err)
	}

	return &LagExporter{
		client:     client,
		admin:      admin,
		group:      group,
		topicsList: topics,
		gauge:      gauge,
		log:        log,
	}, nil
}

// Run вычисляет lag каждые interval до отмены ctx.
func (l *LagExporter) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		l.scrapeOnce(ctx)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// scrapeOnce выполняет один цикл вычисления lag.
func (l *LagExporter) scrapeOnce(ctx context.Context) {
	if err := ctx.Err(); err != nil {
		return
	}

	committed, err := l.admin.ListConsumerGroupOffsets(
		l.group, nil,
	)

	if err != nil {
		if !errors.Is(err, context.Canceled) {
			l.log.Warn(
				"lag exporter: group offsets failed",
				"group", l.group,
				"err", err,
			)
		}

		return
	}

	for _, topic := range l.topicsList {
		l.scrapeTopic(topic, committed)
	}
}

// scrapeTopic вычисляет lag одной topic по partitions.
func (l *LagExporter) scrapeTopic(
	topic string,
	committed *sarama.OffsetFetchResponse,
) {
	partitions, err := l.client.Partitions(topic)
	if err != nil {
		l.log.Warn(
			"lag exporter: partitions failed",
			"topic", topic,
			"err", err,
		)
		return
	}

	for _, partition := range partitions {
		newest, err := l.client.GetOffset(
			topic, partition, sarama.OffsetNewest,
		)

		if err != nil {
			l.log.Warn(
				"lag exporter: watermark failed",
				"topic", topic,
				"partition", partition,
				"err", err,
			)
			continue
		}

		lag := computeLag(committed, topic, partition, newest)

		l.gauge.WithLabelValues(
			topic,
			strconv.Itoa(int(partition)),
		).Set(float64(lag))
	}
}

// computeLag извлекает committed offset и считает lag.
//
// Формат ответа: Blocks[topic][partition] (OffsetFetch v0-7;
// broker API 2.4 в проекте). При отсутствии committed offset
// lag считается равным 0.
func computeLag(
	resp *sarama.OffsetFetchResponse,
	topic string,
	partition int32,
	newest int64,
) int64 {
	if resp == nil {
		return 0
	}

	blocks, ok := resp.Blocks[topic]

	if !ok {
		return 0
	}

	block, ok := blocks[partition]

	if !ok || block == nil || block.Err != sarama.ErrNoError ||
		block.Offset < 0 {
		return 0
	}

	lag := newest - block.Offset

	if lag < 0 {
		return 0
	}

	return lag
}

// Close освобождает sarama-ресурсы: ClusterAdmin закрывает
// клиент под собой, отдельный Close клиента не требуется.
func (l *LagExporter) Close() error {
	closer, ok := l.admin.(interface{ Close() error })

	if !ok {
		return nil
	}

	return closer.Close()
}
