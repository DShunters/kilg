package config

import (
	"os"
	"testing"
	"time"
)

func TestDefault(t *testing.T) {
	cfg := Default()

	if cfg.HTTPAddr != ":18080" {
		t.Errorf("HTTPAddr = %q", cfg.HTTPAddr)
	}

	if cfg.HeavyWorkers != 2 {
		t.Errorf("HeavyWorkers = %d", cfg.HeavyWorkers)
	}

	if cfg.BufferSize != 1024 {
		t.Errorf("BufferSize = %d", cfg.BufferSize)
	}
}

func TestLoadFromEnv(t *testing.T) {
	// Save and restore env
	oldAddr := os.Getenv("HTTP_ADDR")
	oldKeys := os.Getenv("API_KEYS")

	defer func() {
		os.Setenv("HTTP_ADDR", oldAddr)
		os.Setenv("API_KEYS", oldKeys)
	}()

	os.Setenv("HTTP_ADDR", ":9090")
	os.Setenv("API_KEYS", "key1,key2,key3")

	cfg := Load()

	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q, want :9090", cfg.HTTPAddr)
	}

	if len(cfg.APIKeys) != 3 {
		t.Errorf("APIKeys length = %d, want 3", len(cfg.APIKeys))
	}

	if cfg.APIKeys[0] != "key1" {
		t.Errorf("APIKeys[0] = %q", cfg.APIKeys[0])
	}
}

func TestLoadDurations(t *testing.T) {
	old := os.Getenv("HEAVY_LLM_TIMEOUT")
	defer os.Setenv("HEAVY_LLM_TIMEOUT", old)

	os.Setenv("HEAVY_LLM_TIMEOUT", "30m")

	cfg := Load()

	if cfg.HeavyTimeout != 30*time.Minute {
		t.Errorf("HeavyTimeout = %v, want 30m", cfg.HeavyTimeout)
	}
}

func TestLoadIntegers(t *testing.T) {
	old := os.Getenv("HEAVY_WORKERS")
	defer os.Setenv("HEAVY_WORKERS", old)

	os.Setenv("HEAVY_WORKERS", "10")

	cfg := Load()

	if cfg.HeavyWorkers != 10 {
		t.Errorf("HeavyWorkers = %d, want 10", cfg.HeavyWorkers)
	}
}

func TestLoadBooleans(t *testing.T) {
	old := os.Getenv("KAFKA_AUTO_CREATE")
	defer os.Setenv("KAFKA_AUTO_CREATE", old)

	os.Setenv("KAFKA_AUTO_CREATE", "false")

	cfg := Load()

	if cfg.KafkaAutoCreate != false {
		t.Errorf("KafkaAutoCreate = %v, want false", cfg.KafkaAutoCreate)
	}
}

func TestLoadAuditDefaults(t *testing.T) {
	// AUD-17: OPENAI_KEY по умолчанию пуст (без бессмысленного
	// Bearer-заголовка «REDACTED»).
	oldKey := os.Getenv("OPENAI_KEY")
	defer os.Setenv("OPENAI_KEY", oldKey)

	os.Unsetenv("OPENAI_KEY")

	cfg := Load()

	if cfg.HeavyAPIKey != "" {
		t.Errorf("HeavyAPIKey = %q, want empty default", cfg.HeavyAPIKey)
	}
	// AUD-06/AUD-09: дефолты лимитов.
	if cfg.MaxRequestBytes != 10<<20 {
		t.Errorf("MaxRequestBytes = %d, want %d",
			cfg.MaxRequestBytes, 10<<20)
	}

	if cfg.IdempotencyTTL != 24*time.Hour {
		t.Errorf("IdempotencyTTL = %v, want 24h", cfg.IdempotencyTTL)
	}
}

func TestLoadBytesEnv(t *testing.T) {
	oldBytes := os.Getenv("MAX_REQUEST_BYTES")
	oldTTL := os.Getenv("IDEMPOTENCY_TTL")

	defer func() {
		os.Setenv("MAX_REQUEST_BYTES", oldBytes)
		os.Setenv("IDEMPOTENCY_TTL", oldTTL)
	}()

	// Валидное значение.
	os.Setenv("MAX_REQUEST_BYTES", "2048")
	os.Setenv("IDEMPOTENCY_TTL", "90m")

	cfg := Load()
	if cfg.MaxRequestBytes != 2048 {
		t.Errorf("MaxRequestBytes = %d, want 2048", cfg.MaxRequestBytes)
	}

	if cfg.IdempotencyTTL != 90*time.Minute {
		t.Errorf("IdempotencyTTL = %v, want 90m", cfg.IdempotencyTTL)
	}

	// Невалидное значение — дефолт без паники (AUD-18).
	os.Setenv("MAX_REQUEST_BYTES", "abc")

	cfg = Load()
	if cfg.MaxRequestBytes != 10<<20 {
		t.Errorf("MaxRequestBytes = %d, want default on bad value",
			cfg.MaxRequestBytes)
	}

	// Нуль/отрицательное — дефолт.
	os.Setenv("MAX_REQUEST_BYTES", "0")

	cfg = Load()
	if cfg.MaxRequestBytes != 10<<20 {
		t.Errorf("MaxRequestBytes = %d, want default on zero",
			cfg.MaxRequestBytes)
	}
}

func TestLoadMaxTokensCapacity(t *testing.T) {
	// AUD-28: дефолтная ёмкость провайдеров.
	cfg := Default()
	if cfg.OllamaMaxTokens != 2000 || cfg.LiteLLMMaxTokens != 20000 ||
		cfg.HeavyMaxTokens != 32000 {
		t.Errorf("defaults = %d/%d/%d, want 2000/20000/32000",
			cfg.OllamaMaxTokens, cfg.LiteLLMMaxTokens,
			cfg.HeavyMaxTokens)
	}

	oldOllama := os.Getenv("OLLAMA_MAX_TOKENS")
	oldLitellm := os.Getenv("LITELLM_MAX_TOKENS")
	oldHeavy := os.Getenv("HEAVY_MAX_TOKENS")

	defer func() {
		os.Setenv("OLLAMA_MAX_TOKENS", oldOllama)
		os.Setenv("LITELLM_MAX_TOKENS", oldLitellm)
		os.Setenv("HEAVY_MAX_TOKENS", oldHeavy)
	}()

	os.Setenv("OLLAMA_MAX_TOKENS", "4096")
	os.Setenv("LITELLM_MAX_TOKENS", "65536")
	os.Setenv("HEAVY_MAX_TOKENS", "131072")

	cfg = Load()

	if cfg.OllamaMaxTokens != 4096 {
		t.Errorf("OllamaMaxTokens = %d, want 4096",
			cfg.OllamaMaxTokens)
	}

	if cfg.LiteLLMMaxTokens != 65536 {
		t.Errorf("LiteLLMMaxTokens = %d, want 65536",
			cfg.LiteLLMMaxTokens)
	}

	if cfg.HeavyMaxTokens != 131072 {
		t.Errorf("HeavyMaxTokens = %d, want 131072",
			cfg.HeavyMaxTokens)
	}
}

func TestLoadVisionLimit(t *testing.T) {
	// AUD-29: дефолт 768 KiB.
	if cfg := Default(); cfg.VisionDirectMaxBytes != 786432 {
		t.Errorf("default VisionDirectMaxBytes = %d, want 786432",
			cfg.VisionDirectMaxBytes)
	}

	old := os.Getenv("VISION_DIRECT_MAX_BYTES")

	defer os.Setenv("VISION_DIRECT_MAX_BYTES", old)

	os.Setenv("VISION_DIRECT_MAX_BYTES", "4096")

	if cfg := Load(); cfg.VisionDirectMaxBytes != 4096 {
		t.Errorf("VisionDirectMaxBytes = %d, want 4096",
			cfg.VisionDirectMaxBytes)
	}

	// 0 — валидное значение (фича выключена), не дефолт.
	os.Setenv("VISION_DIRECT_MAX_BYTES", "0")

	if cfg := Load(); cfg.VisionDirectMaxBytes != 0 {
		t.Errorf("VisionDirectMaxBytes = %d, want 0",
			cfg.VisionDirectMaxBytes)
	}
}

func TestLoadKafkaTLS(t *testing.T) {
	// AUD-25: по умолчанию TLS выключен (обратная совместимость).
	if cfg := Default(); cfg.KafkaTLS {
		t.Error("KafkaTLS must default to false")
	}

	if cfg := Default(); cfg.KafkaTLSInsecure {
		t.Error("KafkaTLSInsecure must default to false")
	}

	envs := []string{
		"KAFKA_TLS", "KAFKA_TLS_INSECURE", "KAFKA_TLS_CA_FILE",
		"KAFKA_TLS_SERVER_NAME",
	}
	olds := make(map[string]string, len(envs))

	for _, e := range envs {
		olds[e] = os.Getenv(e)
		defer os.Setenv(e, olds[e])
	}

	os.Setenv("KAFKA_TLS", "true")
	os.Setenv("KAFKA_TLS_INSECURE", "true")
	os.Setenv("KAFKA_TLS_CA_FILE", "/tmp/ca.pem")
	os.Setenv("KAFKA_TLS_SERVER_NAME", "kafka.example.net")

	cfg := Load()

	if !cfg.KafkaTLS || !cfg.KafkaTLSInsecure {
		t.Errorf("TLS flags = %v/%v, want true/true",
			cfg.KafkaTLS, cfg.KafkaTLSInsecure)
	}

	if cfg.KafkaTLSCAFile != "/tmp/ca.pem" {
		t.Errorf("CAFile = %q", cfg.KafkaTLSCAFile)
	}

	if cfg.KafkaTLSServerName != "kafka.example.net" {
		t.Errorf("ServerName = %q", cfg.KafkaTLSServerName)
	}
}

func TestLoadKafkaMaxMessageBytes(t *testing.T) {
	// Дефолт 10 MiB — согласован с MaxRequestBytes.
	if cfg := Default(); cfg.KafkaMaxMessageBytes != 10<<20 {
		t.Errorf("default = %d, want %d",
			cfg.KafkaMaxMessageBytes, 10<<20)
	}

	old := os.Getenv("KAFKA_MAX_MESSAGE_BYTES")

	defer os.Setenv("KAFKA_MAX_MESSAGE_BYTES", old)

	os.Setenv("KAFKA_MAX_MESSAGE_BYTES", "2097152")

	if cfg := Load(); cfg.KafkaMaxMessageBytes != 2097152 {
		t.Errorf("MaxMessageBytes = %d, want 2097152",
			cfg.KafkaMaxMessageBytes)
	}

	// Некорректное значение -> дефолт (семантика getBytes).
	os.Setenv("KAFKA_MAX_MESSAGE_BYTES", "-1")

	if cfg := Load(); cfg.KafkaMaxMessageBytes != 10<<20 {
		t.Errorf("MaxMessageBytes = %d, want default 10485760",
			cfg.KafkaMaxMessageBytes)
	}
}

func TestLoadVideoLimit(t *testing.T) {
	// AUD-31: дефолт 30 секунд.
	if cfg := Default(); cfg.VideoDirectMaxSeconds != 30 {
		t.Errorf("default VideoDirectMaxSeconds = %v, want 30",
			cfg.VideoDirectMaxSeconds)
	}

	old := os.Getenv("VIDEO_DIRECT_MAX_SECONDS")

	defer os.Setenv("VIDEO_DIRECT_MAX_SECONDS", old)

	os.Setenv("VIDEO_DIRECT_MAX_SECONDS", "60.5")

	if cfg := Load(); cfg.VideoDirectMaxSeconds != 60.5 {
		t.Errorf("VideoDirectMaxSeconds = %v, want 60.5",
			cfg.VideoDirectMaxSeconds)
	}

	// Некорректное значение -> дефолт.
	os.Setenv("VIDEO_DIRECT_MAX_SECONDS", "abc")

	if cfg := Load(); cfg.VideoDirectMaxSeconds != 30 {
		t.Errorf("VideoDirectMaxSeconds = %v, want default 30",
			cfg.VideoDirectMaxSeconds)
	}

	// Отрицательное значение -> дефолт.
	os.Setenv("VIDEO_DIRECT_MAX_SECONDS", "-5")

	if cfg := Load(); cfg.VideoDirectMaxSeconds != 30 {
		t.Errorf("VideoDirectMaxSeconds = %v, want default 30",
			cfg.VideoDirectMaxSeconds)
	}
}

func TestLoadKafkaRequestTimeout(t *testing.T) {
	// AUD-32: дефолт 30 секунд (BC).
	if cfg := Default(); cfg.KafkaRequestTimeout != 30*time.Second {
		t.Errorf("default KafkaRequestTimeout = %v, want 30s",
			cfg.KafkaRequestTimeout)
	}

	old := os.Getenv("KAFKA_REQUEST_TIMEOUT")

	defer os.Setenv("KAFKA_REQUEST_TIMEOUT", old)

	os.Setenv("KAFKA_REQUEST_TIMEOUT", "300s")

	if cfg := Load(); cfg.KafkaRequestTimeout != 300*time.Second {
		t.Errorf("KafkaRequestTimeout = %v, want 300s",
			cfg.KafkaRequestTimeout)
	}

	// Некорректное значение -> дефолт.
	os.Setenv("KAFKA_REQUEST_TIMEOUT", "abc")

	if cfg := Load(); cfg.KafkaRequestTimeout != 30*time.Second {
		t.Errorf("KafkaRequestTimeout = %v, want default 30s",
			cfg.KafkaRequestTimeout)
	}
}

func TestProviderMetricsDefaults(t *testing.T) {
	// AUD-34: дефолты.
	cfg := Default()

	if !cfg.ProviderMetricsEnabled ||
		cfg.ProviderMetricsInterval != 30*time.Second ||
		cfg.ProviderMetricsTimeout != 10*time.Second ||
		cfg.KafkaLagInterval != 15*time.Second {
		t.Errorf("defaults wrong: %+v", cfg)
	}
}

func TestLoadProviderMetrics(t *testing.T) {
	keys := []string{
		"PROVIDER_METRICS_ENABLED",
		"PROVIDER_METRICS_INTERVAL",
		"PROVIDER_METRICS_TIMEOUT",
		"PROVIDER_METRICS_TARGETS",
		"KAFKA_LAG_INTERVAL",
	}

	old := map[string]string{}

	for _, k := range keys {
		old[k] = os.Getenv(k)
		defer os.Setenv(k, old[k])
	}

	os.Setenv("PROVIDER_METRICS_ENABLED", "false")
	os.Setenv("PROVIDER_METRICS_INTERVAL", "60s")
	os.Setenv("KAFKA_LAG_INTERVAL", "0")
	os.Setenv("PROVIDER_METRICS_TARGETS",
		"heavy|https://ex/metrics|key1;litellm|http://10.0.0.1:9400/metrics")

	cfg := Load()

	if cfg.ProviderMetricsEnabled {
		t.Error("enabled must be false")
	}

	if cfg.ProviderMetricsInterval != 60*time.Second {
		t.Errorf("interval = %v", cfg.ProviderMetricsInterval)
	}

	if cfg.KafkaLagInterval != 0 {
		t.Errorf("lag interval = %v, want 0", cfg.KafkaLagInterval)
	}

	if len(cfg.ProviderMetricsTargets) != 2 {
		t.Fatalf("targets = %+v", cfg.ProviderMetricsTargets)
	}

	if cfg.ProviderMetricsTargets[0].APIKey != "key1" ||
		cfg.ProviderMetricsTargets[1].Provider != "litellm" {
		t.Errorf("targets wrong: %+v", cfg.ProviderMetricsTargets)
	}
}

func TestUIConfigDefaults(t *testing.T) {
	// AUD-37: дефолты.
	cfg := Default()

	if !cfg.UIEnabled ||
		cfg.UIAdminUser != "admin" ||
		cfg.UIAdminPassword != "admin" ||
		cfg.UISessionTTL != 12*time.Hour {
		t.Errorf("UI defaults wrong: %+v", cfg)
	}
}

func TestLoadUIConfig(t *testing.T) {
	keys := []string{
		"UI_ENABLED",
		"UI_ADMIN_USER",
		"UI_ADMIN_PASSWORD",
		"UI_SESSION_SECRET",
		"UI_SESSION_TTL",
	}

	old := map[string]string{}

	for _, k := range keys {
		old[k] = os.Getenv(k)
		defer os.Setenv(k, old[k])
	}

	os.Setenv("UI_ENABLED", "false")
	os.Setenv("UI_ADMIN_USER", "ops")
	os.Setenv("UI_ADMIN_PASSWORD", "pw")
	os.Setenv("UI_SESSION_SECRET", "s3cr3t")
	os.Setenv("UI_SESSION_TTL", "2h")

	cfg := Load()

	if cfg.UIEnabled {
		t.Error("UI_ENABLED must be false")
	}

	if cfg.UIAdminUser != "ops" ||
		cfg.UIAdminPassword != "pw" ||
		cfg.UISessionSecret != "s3cr3t" ||
		cfg.UISessionTTL != 2*time.Hour {
		t.Errorf("UI env parse wrong: %+v", cfg)
	}
}

// TestLoadContextConfig — AUD-37: размеры контекстных окон и
// worker URL метрик.
func TestLoadContextConfig(t *testing.T) {
	keys := []string{
		"JOBS_MAX_STORED",
		"HEAVY_CONTEXT_SIZE",
		"LITELLM_CONTEXT_SIZE",
		"OLLAMA_CONTEXT_SIZE",
		"UI_WORKER_METRICS_URL",
	}

	old := map[string]string{}

	for _, k := range keys {
		old[k] = os.Getenv(k)
		defer os.Setenv(k, old[k])
	}

	os.Setenv("JOBS_MAX_STORED", "250")
	os.Setenv("HEAVY_CONTEXT_SIZE", "32768")
	os.Setenv("LITELLM_CONTEXT_SIZE", "16384")
	os.Setenv("OLLAMA_CONTEXT_SIZE", "131072")
	os.Setenv("UI_WORKER_METRICS_URL", "http://worker:18081/metrics")

	cfg := Load()

	if cfg.JobsMaxStored != 250 ||
		cfg.HeavyContextSize != 32768 ||
		cfg.LiteLLMContextSize != 16384 ||
		cfg.OllamaContextSize != 131072 ||
		cfg.UIWorkerMetricsURL != "http://worker:18081/metrics" {
		t.Errorf("context/worker config wrong: %+v", cfg)
	}
}
