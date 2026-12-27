package kafka

// admin.go — зонд кластера Kafka для UI (AUD-37): статус
// брокеров, HA и список топиков.

import (
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

// BrokerStatus — состояние одного брокера кластера.
type BrokerStatus struct {
	ID        int32  `json:"id"`
	Addr      string `json:"addr"`
	Connected bool   `json:"connected"`
}

// ClusterSnapshot — результат зонда кластера.
type ClusterSnapshot struct {
	Brokers []BrokerStatus `json:"brokers"`
	Topics  []string       `json:"topics"`
}

// defaultProbeTimeout — лимит dial/metadata для UI-зонда.
const defaultProbeTimeout = 3 * time.Second

// ClusterInfo зондирует Kafka-кластер: создаёт лёгкий sarama-клиент
// (metadata-уровень, без consumer/producer-семантики), запрашивает
// брокеры и топики, закрывает клиент.
//
// Клиент — на каждый вызов: долговременного состояния нет, поэтому
// утечек в UI-потоке не возникает; таймаут ограничивает dial и
// metadata (недоступный кластер не вешает запрос надолго).
func ClusterInfo(
	brokers []string,
	tlsCfg TLSConfig,
	timeout time.Duration,
) (ClusterSnapshot, error) {
	var snap ClusterSnapshot

	if len(brokers) == 0 {
		return snap, fmt.Errorf("kafka: brokers not configured")
	}

	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}

	cfg := sarama.NewConfig()
	// Та же API-уровень-версия, что у producer/consumer.
	cfg.Version = sarama.V2_4_0_0
	cfg.Net.DialTimeout = timeout
	cfg.Metadata.Timeout = timeout

	if err := tlsCfg.apply(cfg); err != nil {
		return snap, fmt.Errorf("kafka tls: %w", err)
	}

	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		return snap, fmt.Errorf("kafka connect: %w", err)
	}

	defer client.Close()

	// Brokers() в этой версии sarama не возвращает ошибку
	// (метаданные уже получены при NewClient).
	for _, b := range client.Brokers() {
		// Активный зонд: Connected() у свежего клиента
		// ненадёжен (проверяет только уже открытое соединение и
		// не dial-ит). Open() — честный dial+handshake с
		// брокером; Close() сразу — лишних соединений не копим.
		connected := b.Open(cfg) == nil
		_ = b.Close()

		snap.Brokers = append(snap.Brokers, BrokerStatus{
			ID:        b.ID(),
			Addr:      b.Addr(),
			Connected: connected,
		})
	}

	// Топики — не критичная часть зонда: брокеры уже собраны,
	// ошибку топиков не возвращаем (пустой список — Unavailable).
	topics, err := client.Topics()
	if err == nil {
		snap.Topics = topics
	}

	return snap, nil
}
