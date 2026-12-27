package kafka

import (
	"context"
	"fmt"
	"strconv"

	"github.com/IBM/sarama"
)

// Topics is the canonical Kafka topology.
type Topics struct {
	Requests  string
	Events    string
	Completed string
	Failed    string
	DLQ       string
}

// All returns every topic in creation order.
func (t Topics) All() []string {
	return []string{t.Requests, t.Events, t.Completed, t.Failed, t.DLQ}
}

// EnsureTopics creates the topics if they do not exist.
func EnsureTopics(ctx context.Context, brokers []string, t Topics, partitions, replication int) error {
	return EnsureTopicsWithRewrite(ctx, brokers, t, partitions, replication, "")
}

// EnsureTopicsWithRewrite creates topics with an optional rewrite spec.
//
// TLS по умолчанию выключен (обратная совместимость); для TLS
// используйте EnsureTopicsWithTLS.
func EnsureTopicsWithRewrite(ctx context.Context, brokers []string, t Topics, partitions, replication int, rewrite string) error {
	return EnsureTopicsWithTLS(ctx, brokers, t, partitions, replication, rewrite, TLSConfig{})
}

// EnsureTopicsWithTLS creates topics with an optional rewrite spec
// and TLS (AUD-25).
func EnsureTopicsWithTLS(ctx context.Context, brokers []string, t Topics, partitions, replication int, rewrite string, tlsCfg TLSConfig) error {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_4_0_0
	applyRewrite(cfg, rewrite)

	if err := tlsCfg.apply(cfg); err != nil {
		return fmt.Errorf("kafka admin tls: %w", err)
	}

	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		return fmt.Errorf("kafka admin: %w", err)
	}
	defer admin.Close()

	existing, err := admin.ListTopics()
	if err != nil {
		return fmt.Errorf("list topics: %w", err)
	}

	for _, name := range t.All() {
		if err := ctx.Err(); err != nil {
			return err
		}

		if _, ok := existing[name]; ok {
			continue
		}

		if err := admin.CreateTopic(name, &sarama.TopicDetail{
			NumPartitions:     int32(partitions),
			ReplicationFactor: int16(replication),
		}, false); err != nil && err != sarama.ErrTopicAlreadyExists {
			return fmt.Errorf("create topic %s: %w", name, err)
		}
	}

	return nil
}

// EnsureTopicMaxBytes поднимает max.message.bytes у всех топиков
// проекта, чтобы большие vision-запросы (AUD-29) могли
// публиковаться и читаться: дефолтные 1 MiB брокера rejection'ят
// base64-картинки в несколько мегабайт.
//
// Идемпотентно: топики с уже достаточным значением пропускаются.
// Broker-level message.max.bytes не меняется. Вызывать после
// EnsureTopicsWithTLS (топики должны быть созданы).
func EnsureTopicMaxBytes(
	ctx context.Context,
	brokers []string,
	t Topics,
	maxBytes int64,
	rewrite string,
	tlsCfg TLSConfig,
) error {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_4_0_0
	applyRewrite(cfg, rewrite)

	if err := tlsCfg.apply(cfg); err != nil {
		return fmt.Errorf("kafka admin tls: %w", err)
	}

	admin, err := sarama.NewClusterAdmin(brokers, cfg)
	if err != nil {
		return fmt.Errorf("kafka admin: %w", err)
	}
	defer admin.Close()

	target := strconv.FormatInt(maxBytes, 10)

	for _, name := range t.All() {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := raiseTopicMaxBytes(admin, name, target, maxBytes); err != nil {
			return err
		}
	}

	return nil
}

// maxMessageBytesKey is the topic config key for the message limit.
const maxMessageBytesKey = "max.message.bytes"

// raiseTopicMaxBytes raises max.message.bytes of one topic when the
// current value is below target. Missing or inaccessible topics are
// skipped (creation belongs to EnsureTopics).
func raiseTopicMaxBytes(
	admin sarama.ClusterAdmin,
	name string,
	target string,
	maxBytes int64,
) error {
	res, err := admin.DescribeConfigs(
		[]*sarama.ConfigResource{{
			Type:        sarama.TopicResource,
			Name:        name,
			ConfigNames: []string{maxMessageBytesKey},
		}},
		sarama.DescribeConfigsOptions{},
	)
	if err != nil {
		return fmt.Errorf("describe configs %s: %w", name, err)
	}

	if len(res) == 0 || res[0].ErrorCode != 0 {
		return nil
	}

	current := ""

	for _, e := range res[0].Configs {
		if e.Name == maxMessageBytesKey {
			current = e.Value
		}
	}

	if !needsMaxBytesUpdate(current, maxBytes) {
		return nil
	}

	if err := admin.AlterConfig(
		sarama.TopicResource,
		name,
		map[string]*string{maxMessageBytesKey: &target},
		false,
	); err != nil {
		return fmt.Errorf("alter config %s: %w", name, err)
	}

	return nil
}

// needsMaxBytesUpdate сообщает, нужно ли поднять max.message.bytes
// до maxBytes. Не распознанное текущее значение означает «ставим
// явно» (защита от ручных изменений формата).
func needsMaxBytesUpdate(current string, maxBytes int64) bool {
	n, err := strconv.ParseInt(current, 10, 64)
	if err != nil {
		return true
	}

	return n < maxBytes
}
