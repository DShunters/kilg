package kafka

// admin_test.go — зонд кластера (AUD-37).

import (
	"strings"
	"testing"
	"time"
)

// TestClusterInfoNoBrokers — пустой список брокеров — ошибка.
func TestClusterInfoNoBrokers(t *testing.T) {
	_, err := ClusterInfo(nil, TLSConfig{}, time.Second)
	if err == nil {
		t.Fatal("want error for empty brokers")
	}

	if !strings.Contains(err.Error(), "not configured") {
		t.Errorf("err = %v", err)
	}
}

// TestClusterInfoUnreachable — недоступный кластер не висит
// долго (таймаут соблюдается) и возвращает ошибку.
func TestClusterInfoUnreachable(t *testing.T) {
	start := time.Now()

	// 127.0.0.1:1 — гарантированный отказ соединения.
	_, err := ClusterInfo(
		[]string{"127.0.0.1:1"}, TLSConfig{}, 300*time.Millisecond,
	)

	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("want error for unreachable broker")
	}

	if elapsed > 5*time.Second {
		t.Errorf("probe took %v — timeout not respected", elapsed)
	}
}

// TestClusterInfoBadTLS — невалидный TLS-конфиг — ошибка
// конфигурации, а не паника.
func TestClusterInfoBadTLS(t *testing.T) {
	_, err := ClusterInfo(
		[]string{"127.0.0.1:1"},
		TLSConfig{Enabled: true, CAFile: "/nonexistent/ca.pem"},
		300*time.Millisecond,
	)
	if err == nil {
		t.Fatal("want error for bad CA file")
	}

	if !strings.Contains(err.Error(), "tls") {
		t.Errorf("err = %v, want tls context", err)
	}
}
