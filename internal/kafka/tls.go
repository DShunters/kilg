package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/IBM/sarama"
)

// TLSConfig описывает TLS-подключение к Kafka-брокерам (AUD-25).
//
// Zero-value полностью выключает TLS — обратная совместимость с
// конфигурациями до появления TLS-поддержки.
type TLSConfig struct {
	// Enabled включает TLS для всех соединений с брокерами.
	Enabled bool
	// InsecureSkipVerify отключает проверку сертификата
	// (self-signed брокеры без публичного CA).
	InsecureSkipVerify bool
	// CAFile — путь к PEM-файлу пользовательского CA.
	CAFile string
	// ServerName переопределяет hostname проверки сертификата
	// (полезно, когда брокер advertised по IP, а сертификат
	// выпущен на hostname).
	ServerName string
}

// apply включает TLS в sarama-конфигурацию, если Enabled.
//
// Ошибки чтения CA-файла возвращаются наверх: некорректный путь
// должен падать на старте, а не тихо работать без TLS.
func (t TLSConfig) apply(cfg *sarama.Config) error {
	if !t.Enabled {
		return nil
	}

	tc, err := t.build()
	if err != nil {
		return err
	}

	cfg.Net.TLS.Enable = true
	cfg.Net.TLS.Config = tc

	return nil
}

// build собирает *tls.Config из параметров.
func (t TLSConfig) build() (*tls.Config, error) {
	tc := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: t.InsecureSkipVerify,
		ServerName:         t.ServerName,
	}

	if t.CAFile == "" {
		return tc, nil
	}

	pem, err := os.ReadFile(t.CAFile)
	if err != nil {
		return nil, fmt.Errorf("kafka tls ca file: %w", err)
	}

	pool := x509.NewCertPool()

	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf(
			"kafka tls ca file %q: no certificates found",
			t.CAFile,
		)
	}

	tc.RootCAs = pool

	return tc, nil
}
