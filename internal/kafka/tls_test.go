package kafka

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// tls12 is the minimum TLS version constant for tests.
const tls12 = tls.VersionTLS12

// testServerName is the SNI/hostname used in TLS tests.
const testServerName = "kafka.example.net"

// writeSelfSignedCA создаёт временный self-signed сертификат и
// возвращает путь к PEM-файлу.
func writeSelfSignedCA(t *testing.T) string {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-ca"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
		KeyUsage:     x509.KeyUsageCertSign,
	}

	der, err := x509.CreateCertificate(
		rand.Reader, tmpl, tmpl, &key.PublicKey, key,
	)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}

	path := filepath.Join(t.TempDir(), "ca.pem")

	if err := os.WriteFile(path, pem.EncodeToMemory(
		&pem.Block{Type: "CERTIFICATE", Bytes: der},
	), 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}

	return path
}

func TestTLSConfigDisabledByDefault(t *testing.T) {
	// Zero-value TLSConfig не включает TLS (обратная совместимость).
	cfg := sarama.NewConfig()

	if err := (TLSConfig{}).apply(cfg); err != nil {
		t.Fatalf("apply: %v", err)
	}

	if cfg.Net.TLS.Enable {
		t.Error("TLS must stay disabled for zero-value config")
	}
}

func TestTLSConfigEnabledInsecure(t *testing.T) {
	cfg := sarama.NewConfig()

	err := TLSConfig{
		Enabled:            true,
		InsecureSkipVerify: true,
	}.apply(cfg)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}

	if !cfg.Net.TLS.Enable {
		t.Fatal("TLS must be enabled")
	}

	if cfg.Net.TLS.Config == nil ||
		!cfg.Net.TLS.Config.InsecureSkipVerify {
		t.Error("InsecureSkipVerify must be propagated")
	}

	if cfg.Net.TLS.Config.MinVersion < tls12 {
		t.Error("MinVersion must be at least TLS 1.2")
	}
}

func TestTLSConfigServerName(t *testing.T) {
	tc, err := (TLSConfig{
		Enabled:    true,
		ServerName: testServerName,
	}).build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	if tc.ServerName != testServerName {
		t.Errorf("ServerName = %q", tc.ServerName)
	}
}

func TestTLSConfigMissingCAFile(t *testing.T) {
	_, err := (TLSConfig{
		Enabled: true,
		CAFile:  filepath.Join(t.TempDir(), "nope.pem"),
	}).build()
	if err == nil {
		t.Fatal("expected error for missing CA file")
	}
}

func TestTLSConfigGarbageCAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.pem")

	if err := os.WriteFile(path, []byte("not a pem"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	_, err := (TLSConfig{Enabled: true, CAFile: path}).build()
	if err == nil {
		t.Fatal("expected error for CA file without certificates")
	}
}

func TestTLSConfigValidCAFile(t *testing.T) {
	ca := writeSelfSignedCA(t)

	tc, err := (TLSConfig{Enabled: true, CAFile: ca}).build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	if tc.RootCAs == nil {
		t.Fatal("RootCAs must be set from CA file")
	}
}

// TestProducerSaramaConfigMaxMessageBytes проверяет, что лимит
// размера сообщения поднимается над дефолтом sarama в 1 MiB
// (AUD-29, regression: 2 MiB vision-запрос не должен отваливаться).
func TestProducerSaramaConfigMaxMessageBytes(t *testing.T) {
	// 0 — дефолт sarama (BC).
	cfg, err := producerSaramaConfig("", TLSConfig{}, 0, 0)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	if cfg.Producer.MaxMessageBytes != 1048576 {
		t.Errorf("MaxMessageBytes = %d, want sarama default 1048576",
			cfg.Producer.MaxMessageBytes)
	}

	// Явный лимит применяется.
	cfg, err = producerSaramaConfig("", TLSConfig{}, 10<<20, 0)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	if cfg.Producer.MaxMessageBytes != 10<<20 {
		t.Errorf("MaxMessageBytes = %d, want 10485760",
			cfg.Producer.MaxMessageBytes)
	}
}

// TestProducerSaramaConfigTLS проверяет связку опций и TLS.
func TestProducerSaramaConfigTLS(t *testing.T) {
	cfg, err := producerSaramaConfig(
		"",
		TLSConfig{Enabled: true, ServerName: testServerName},
		0,
		0,
	)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	if !cfg.Net.TLS.Enable {
		t.Fatal("TLS must be enabled")
	}

	if cfg.Net.TLS.Config.ServerName != testServerName {
		t.Errorf("ServerName = %q", cfg.Net.TLS.Config.ServerName)
	}
}

// TestProducerSaramaConfigTLSError пробрасывает ошибку CA-файла.
func TestProducerSaramaConfigTLSError(t *testing.T) {
	_, err := producerSaramaConfig(
		"",
		TLSConfig{Enabled: true, CAFile: "/no/such/ca.pem"},
		0,
		0,
	)
	if err == nil {
		t.Fatal("expected error for missing CA file")
	}
}

// TestNeedsMaxBytesUpdate проверяет логику поднятия лимита
// размера сообщения топика (AUD-29).
func TestNeedsMaxBytesUpdate(t *testing.T) {
	const target = 10 << 20

	cases := []struct {
		current string
		want    bool
	}{
		{"", true},          // значение не задано
		{"1048576", true},   // дефолт 1 MiB
		{"999", true},       // меньше цели
		{"10485760", false}, // ровно цель
		{"20971520", false}, // уже больше
		{"garbage", true},   // не распознано — ставим явно
	}

	for _, c := range cases {
		if got := needsMaxBytesUpdate(c.current, target); got != c.want {
			t.Errorf("needsMaxBytesUpdate(%q, %d) = %v, want %v",
				c.current, target, got, c.want)
		}
	}
}

// TestProducerSaramaConfigRequestTimeout проверяет применение
// настраиваемого таймаута запросов к broker (AUD-32).
func TestProducerSaramaConfigRequestTimeout(t *testing.T) {
	// 0 — дефолт 30с (BC).
	cfg, err := producerSaramaConfig("", TLSConfig{}, 0, 0)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	if cfg.Producer.Timeout != 30*time.Second {
		t.Errorf("Producer.Timeout = %v, want 30s default",
			cfg.Producer.Timeout)
	}

	if cfg.Net.WriteTimeout != 30*time.Second {
		t.Errorf("Net.WriteTimeout = %v, want 30s default",
			cfg.Net.WriteTimeout)
	}

	// Явный таймаут применяется ко всем трём параметрам.
	cfg, err = producerSaramaConfig("", TLSConfig{}, 0, 5*time.Minute)
	if err != nil {
		t.Fatalf("config: %v", err)
	}

	if cfg.Producer.Timeout != 5*time.Minute {
		t.Errorf("Producer.Timeout = %v, want 5m", cfg.Producer.Timeout)
	}

	if cfg.Net.ReadTimeout != 5*time.Minute {
		t.Errorf("Net.ReadTimeout = %v, want 5m", cfg.Net.ReadTimeout)
	}

	if cfg.Net.WriteTimeout != 5*time.Minute {
		t.Errorf("Net.WriteTimeout = %v, want 5m",
			cfg.Net.WriteTimeout)
	}
}
