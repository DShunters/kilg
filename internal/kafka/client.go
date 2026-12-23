package kafka

import (
	"fmt"

	"github.com/IBM/sarama"
)

// NewClient builds a sarama client for metadata/offset operations.
func NewClient(brokers []string) (sarama.Client, error) {
	return NewClientWithRewrite(brokers, "")
}

// NewClientWithRewrite builds a sarama client with an optional rewrite spec.
//
// TLS по умолчанию выключен (обратная совместимость); для TLS
// используйте NewClientWithTLS.
func NewClientWithRewrite(brokers []string, rewrite string) (sarama.Client, error) {
	return NewClientWithTLS(brokers, rewrite, TLSConfig{})
}

// NewClientWithTLS builds a sarama client with an optional rewrite
// spec and TLS (AUD-25).
func NewClientWithTLS(
	brokers []string,
	rewrite string,
	tlsCfg TLSConfig,
) (sarama.Client, error) {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_4_0_0
	applyRewrite(cfg, rewrite)

	if err := tlsCfg.apply(cfg); err != nil {
		return nil, fmt.Errorf("kafka client tls: %w", err)
	}

	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}

	return client, nil
}
