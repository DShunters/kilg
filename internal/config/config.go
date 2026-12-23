// Package config loads gateway/worker configuration from environment
// variables with sensible defaults.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/providermetrics"
)

// Config holds all configuration for the gateway and worker processes.
type Config struct {
	// Gateway
	HTTPAddr       string
	WorkerHTTPAddr string
	APIKeys        []string // empty means auth disabled
	DefaultModel   string   // default logical route, for example "heavy" (litellm or ollama)

	// Kafka
	KafkaBrokers        []string
	KafkaRequestTopic   string
	KafkaEventsTopic    string
	KafkaCompletedTopic string
	KafkaFailedTopic    string
	KafkaDLQTopic       string
	KafkaConsumerGroup  string
	KafkaWorkerGroup    string
	KafkaAutoCreate     bool
	KafkaPartitions     int
	KafkaReplication    int
	KafkaConsumerStart  string // "latest" or "earliest"
	KafkaAddressRewrite string // comma-separated "advertised=actual" pairs

	// KafkaMaxMessageBytes — максимальный размер сообщения Kafka
	// (producer + consumer fetch). Дефолт согласован с
	// MaxRequestBytes: vision-запросы с base64-картинками могут
	// быть в несколько мегабайт (AUD-29).
	KafkaMaxMessageBytes int64
	// KafkaRequestTimeout — таймауты запросов producer/consumer к broker
	// (AUD-32); дефолта 30с не хватает на запись больших видео-
	// сообщений (45 МБ > 1.5 МБ/с uplink).
	KafkaRequestTimeout time.Duration
	// KafkaLagInterval — интервал экспорта consumer lag
	// (AUD-34); 0 = выключено.
	KafkaLagInterval time.Duration
	// ProviderMetrics* — скрейпер метрик провайдеров (AUD-34).
	ProviderMetricsEnabled  bool
	ProviderMetricsInterval time.Duration
	ProviderMetricsTimeout  time.Duration
	ProviderMetricsTargets  []providermetrics.Target
	// UI* — административный веб-интерфейс (AUD-37).
	UIEnabled       bool
	UIAdminUser     string
	UIAdminPassword string
	UISessionSecret string
	UISessionTTL    time.Duration

	// Context window sizes per provider (AUD-37 UI):
	// 0 = unknown, UI shows "—".
	HeavyContextSize   int
	LiteLLMContextSize int
	OllamaContextSize  int

	// UIWorkerMetricsURL — worker /metrics for the UI Kafka
	// dashboard (kafka_consumer_lag exported only by worker).
	UIWorkerMetricsURL string

	// JobsMaxStored — предельное число задач в in-memory store
	// gateway (защита от роста памяти; 0 = без лимита).
	JobsMaxStored int

	// EnvFile — путь .env файла для UI-настроек (AUD-37).
	// UI читает/редактирует этот файл; сам gateway по-прежнему
	// получает конфигурацию из переменных окружения.
	EnvFile string

	// Kafka TLS (AUD-25).
	KafkaTLS           bool   // включить TLS к брокерам
	KafkaTLSInsecure   bool   // не проверять сертификат (self-signed)
	KafkaTLSCAFile     string // путь к пользовательскому CA
	KafkaTLSServerName string // override SNI/hostname проверки

	// Heavy LLM
	HeavyBaseURL   string
	HeavyModel     string
	HeavyAPIKey    string
	HeavyTimeout   time.Duration // overall generation timeout
	HeavyIdle      time.Duration // idle (no chunk) timeout
	HeavyWorkers   int           // max concurrent heavy generations
	HeavyMaxRetry  int
	HeavyHeartbeat time.Duration
	HeavyMaxTokens int // ёмкость max_tokens heavy (AUD-28)

	// LiteLLM
	LiteLLMURL       string
	LiteLLMModel     string
	LiteLLMAPIKey    string
	LiteLLMTimeout   time.Duration
	LiteLLMMaxTokens int // ёмкость max_tokens litellm (AUD-28)

	// Ollama
	OllamaURL        string
	OllamaModel      string
	OllamaEmbedModel string
	OllamaAPIKey     string
	OllamaTimeout    time.Duration
	OllamaMaxTokens  int // ёмкость max_tokens ollama (AUD-28)

	// Embeddings HA (AUD-39): кластер провайдеров
	// эмбеддингов поверх/вместо одиночного ollama.
	EmbeddingMode      string // reliability|parallel|quality
	EmbeddingProviders string // raw JSON массив провайдеров
	EmbeddingTimeout   time.Duration

	// Misc
	ContextWindow         int
	BufferSize            int // per-request in-memory SSE buffer
	LogLevel              string
	MaxRequestBytes       int64         // лимит тела HTTP-запроса (AUD-06/H3)
	IdempotencyTTL        time.Duration // время жизни Idempotency-Key (AUD-09)
	VisionDirectMaxBytes  int           // максимум image-данных для direct-маршрута (AUD-29); 0 = не ограничивать
	VideoDirectMaxSeconds float64       // максимум длительности видео для direct-маршрута (AUD-31)
}

// Default returns a Config populated with defaults.
func Default() Config {
	return Config{
		HTTPAddr:            ":18080",
		EnvFile:             ".env",
		WorkerHTTPAddr:      ":18081",
		DefaultModel:        "heavy",
		KafkaBrokers:        []string{"kafka.llm.net:9092"},
		KafkaRequestTopic:   "llm.requests",
		KafkaEventsTopic:    "llm.events",
		KafkaCompletedTopic: "llm.completed",
		KafkaFailedTopic:    "llm.failed",
		KafkaDLQTopic:       "llm.dlq",
		KafkaConsumerGroup:  "gateway",
		KafkaWorkerGroup:    "heavy-llm-worker",
		KafkaAutoCreate:     true,
		KafkaPartitions:     3,
		KafkaReplication:    1,
		KafkaConsumerStart:  "latest",
		KafkaAddressRewrite: "",

		KafkaMaxMessageBytes:    10 << 20, // 10 MiB, как MaxRequestBytes
		KafkaRequestTimeout:     30 * time.Second,
		KafkaLagInterval:        15 * time.Second,
		ProviderMetricsEnabled:  true,
		ProviderMetricsInterval: 30 * time.Second,
		ProviderMetricsTimeout:  10 * time.Second,

		UIEnabled:       true,
		UIAdminUser:     "admin",
		UIAdminPassword: "admin",
		UISessionSecret: "",
		UISessionTTL:    12 * time.Hour,

		HeavyContextSize:   0,
		LiteLLMContextSize: 0,
		OllamaContextSize:  0,
		UIWorkerMetricsURL: "http://127.0.0.1:18081/metrics",

		JobsMaxStored: 1000,

		HeavyBaseURL:   "https://deep.llm.net/v1",
		HeavyModel:     "HauhauCS/Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF:Q6_K_P",
		HeavyTimeout:   2 * time.Hour,
		HeavyIdle:      10 * time.Minute,
		HeavyWorkers:   2,
		HeavyMaxRetry:  3,
		HeavyHeartbeat: 30 * time.Second,
		HeavyMaxTokens: 32000,

		LiteLLMURL:       "http://fast.llm.net:8081/v1",
		LiteLLMModel:     "/models/models/gemma-4-E4B/gemma-4-E4B-it-ultra-uncensored-heretic-Q2_K_XL.gguf",
		LiteLLMTimeout:   5 * time.Minute,
		LiteLLMMaxTokens: 20000,

		OllamaURL:        "http://ollama.llm.net:11434",
		OllamaModel:      "llama3.2:3b-instruct-q4_K_M",
		OllamaEmbedModel: "nomic-embed-text:latest",
		OllamaTimeout:    5 * time.Minute,
		OllamaMaxTokens:  2000,

		EmbeddingMode:    EmbeddingModeReliability,
		EmbeddingTimeout: time.Duration(DefaultEmbeddingTimeout) * time.Second,

		ContextWindow:         8192,
		BufferSize:            1024,
		LogLevel:              "info",
		MaxRequestBytes:       10 << 20, // 10 MiB
		IdempotencyTTL:        24 * time.Hour,
		VisionDirectMaxBytes:  786432, // 768 KiB base64 ≈ 576 KiB картинки
		VideoDirectMaxSeconds: 30,     // видео до 30с — direct (AUD-31)
	}
}

// Load reads configuration from the environment.
func Load() Config {
	c := Default()
	c.HTTPAddr = getEnv("HTTP_ADDR", c.HTTPAddr)
	c.DefaultModel = getEnv("DEFAULT_MODEL", c.DefaultModel)

	c.WorkerHTTPAddr = getEnv("WORKER_HTTP_ADDR", c.WorkerHTTPAddr)
	if keys := getEnv("API_KEYS", ""); keys != "" {
		for _, k := range strings.Split(keys, ",") {
			if k = strings.TrimSpace(k); k != "" {
				c.APIKeys = append(c.APIKeys, k)
			}
		}
	}

	c.KafkaBrokers = splitList(getEnv("KAFKA_BROKERS", strings.Join(c.KafkaBrokers, ",")))
	c.KafkaRequestTopic = getEnv("KAFKA_REQUEST_TOPIC", c.KafkaRequestTopic)
	c.KafkaEventsTopic = getEnv("KAFKA_EVENTS_TOPIC", c.KafkaEventsTopic)
	c.KafkaCompletedTopic = getEnv("KAFKA_COMPLETED_TOPIC", c.KafkaCompletedTopic)
	c.KafkaFailedTopic = getEnv("KAFKA_FAILED_TOPIC", c.KafkaFailedTopic)
	c.KafkaDLQTopic = getEnv("KAFKA_DLQ_TOPIC", c.KafkaDLQTopic)
	c.KafkaConsumerGroup = getEnv("KAFKA_CONSUMER_GROUP", c.KafkaConsumerGroup)
	c.KafkaWorkerGroup = getEnv("KAFKA_WORKER_GROUP", c.KafkaWorkerGroup)
	c.KafkaAutoCreate = getBool("KAFKA_AUTO_CREATE", c.KafkaAutoCreate)
	c.KafkaPartitions = getInt("KAFKA_PARTITIONS", c.KafkaPartitions)
	c.KafkaReplication = getInt("KAFKA_REPLICATION", c.KafkaReplication)
	c.KafkaConsumerStart = getEnv("KAFKA_CONSUMER_START", c.KafkaConsumerStart)
	c.KafkaAddressRewrite = getEnv("KAFKA_ADDRESS_REWRITE", c.KafkaAddressRewrite)
	c.KafkaMaxMessageBytes = getBytes("KAFKA_MAX_MESSAGE_BYTES", c.KafkaMaxMessageBytes)
	c.KafkaRequestTimeout = getDuration("KAFKA_REQUEST_TIMEOUT", c.KafkaRequestTimeout)
	c.KafkaLagInterval = getDuration("KAFKA_LAG_INTERVAL", c.KafkaLagInterval)
	c.UIEnabled = getBool("UI_ENABLED", c.UIEnabled)
	c.UIAdminUser = getEnv("UI_ADMIN_USER", c.UIAdminUser)
	c.UIAdminPassword = getEnv("UI_ADMIN_PASSWORD", c.UIAdminPassword)
	c.UISessionSecret = getEnv("UI_SESSION_SECRET", c.UISessionSecret)
	c.UISessionTTL = getDuration("UI_SESSION_TTL", c.UISessionTTL)
	c.HeavyContextSize = getInt("HEAVY_CONTEXT_SIZE", c.HeavyContextSize)
	c.LiteLLMContextSize = getInt("LITELLM_CONTEXT_SIZE", c.LiteLLMContextSize)
	c.OllamaContextSize = getInt("OLLAMA_CONTEXT_SIZE", c.OllamaContextSize)
	c.UIWorkerMetricsURL = getEnv("UI_WORKER_METRICS_URL", c.UIWorkerMetricsURL)
	c.JobsMaxStored = getInt("JOBS_MAX_STORED", c.JobsMaxStored)
	c.ProviderMetricsEnabled = getBool("PROVIDER_METRICS_ENABLED", c.ProviderMetricsEnabled)
	c.ProviderMetricsInterval = getDuration("PROVIDER_METRICS_INTERVAL", c.ProviderMetricsInterval)
	c.ProviderMetricsTimeout = getDuration("PROVIDER_METRICS_TIMEOUT", c.ProviderMetricsTimeout)

	targets, targetWarnings := providermetrics.ParseTargets(
		os.Getenv("PROVIDER_METRICS_TARGETS"),
	)

	for _, w := range targetWarnings {
		warnBadEnv(
			"PROVIDER_METRICS_TARGETS",
			os.Getenv("PROVIDER_METRICS_TARGETS"),
			errors.New(w),
		)
	}

	c.ProviderMetricsTargets = targets
	c.KafkaTLS = getBool("KAFKA_TLS", c.KafkaTLS)
	c.KafkaTLSInsecure = getBool("KAFKA_TLS_INSECURE", c.KafkaTLSInsecure)
	c.KafkaTLSCAFile = getEnv("KAFKA_TLS_CA_FILE", c.KafkaTLSCAFile)
	c.KafkaTLSServerName = getEnv("KAFKA_TLS_SERVER_NAME", c.KafkaTLSServerName)

	c.HeavyBaseURL = getEnv("OPENAI_BASE_URL", c.HeavyBaseURL)
	c.HeavyModel = getEnv("OPENAI_MODEL", c.HeavyModel)
	// Пустой ключ означает «без Authorization-заголовка»: клиенты
	// provider'ов проверяют APIKey != "" (AUD-17).
	c.HeavyAPIKey = getEnv("OPENAI_KEY", "")
	c.HeavyTimeout = getDuration("HEAVY_LLM_TIMEOUT", c.HeavyTimeout)
	c.HeavyIdle = getDuration("HEAVY_LLM_IDLE_TIMEOUT", c.HeavyIdle)
	c.HeavyWorkers = getInt("HEAVY_WORKERS", c.HeavyWorkers)
	c.HeavyMaxRetry = getInt("HEAVY_MAX_RETRY", c.HeavyMaxRetry)
	c.HeavyHeartbeat = getDuration("HEAVY_HEARTBEAT", c.HeavyHeartbeat)
	c.HeavyMaxTokens = getInt("HEAVY_MAX_TOKENS", c.HeavyMaxTokens)

	c.LiteLLMURL = getEnv("LITELLM_URL", c.LiteLLMURL)
	c.LiteLLMModel = getEnv("LITELLM_MODEL", c.LiteLLMModel)
	c.LiteLLMAPIKey = getEnv("LITELLM_API_KEY", "")
	c.LiteLLMTimeout = getDuration("LITELLM_TIMEOUT", c.LiteLLMTimeout)
	c.LiteLLMMaxTokens = getInt("LITELLM_MAX_TOKENS", c.LiteLLMMaxTokens)

	c.OllamaURL = getEnv("OLLAMA_URL", c.OllamaURL)
	c.OllamaModel = getEnv("OLLAMA_MODEL", c.OllamaModel)
	c.OllamaEmbedModel = getEnv("OLLAMA_EMBED_MODEL", c.OllamaEmbedModel)
	c.OllamaAPIKey = getEnv("OLLAMA_API_KEY", "")
	c.OllamaTimeout = getDuration("OLLAMA_TIMEOUT", c.OllamaTimeout)
	c.OllamaMaxTokens = getInt("OLLAMA_MAX_TOKENS", c.OllamaMaxTokens)

	c.EmbeddingMode = getEnv("EMBEDDING_MODE", c.EmbeddingMode)
	c.EmbeddingProviders = getEnv(
		"EMBEDDING_PROVIDERS", c.EmbeddingProviders,
	)
	c.EmbeddingTimeout = getDuration(
		"EMBEDDING_TIMEOUT", c.EmbeddingTimeout,
	)

	c.ContextWindow = getInt("CONTEXT_WINDOW", c.ContextWindow)
	c.BufferSize = getInt("SSE_BUFFER_SIZE", c.BufferSize)
	c.LogLevel = getEnv("LOG_LEVEL", c.LogLevel)
	c.EnvFile = getEnv("ENV_FILE", c.EnvFile)
	c.MaxRequestBytes = getBytes("MAX_REQUEST_BYTES", c.MaxRequestBytes)
	c.IdempotencyTTL = getDuration("IDEMPOTENCY_TTL", c.IdempotencyTTL)
	c.VisionDirectMaxBytes = getInt("VISION_DIRECT_MAX_BYTES", c.VisionDirectMaxBytes)
	c.VideoDirectMaxSeconds = getFloat("VIDEO_DIRECT_MAX_SECONDS", c.VideoDirectMaxSeconds)

	return c
}

func getEnv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}

	return def
}

func splitList(s string) []string {
	var out []string

	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}

	return out
}

func getInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err == nil {
			return n
		}

		warnBadEnv(key, v, err)
	}

	return def
}

func getBool(key string, def bool) bool {
	if v, ok := os.LookupEnv(key); ok {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err == nil {
			return b
		}

		warnBadEnv(key, v, err)
	}

	return def
}

// getFloat читает float-переменные окружения; некорректные и
// отрицательные значения отклоняются с warning (AUD-31).
func getFloat(key string, def float64) float64 {
	if v, ok := os.LookupEnv(key); ok {
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err == nil {
			if f < 0 {
				warnBadEnv(key, v, errNegativeValue)
			} else {
				return f
			}
		} else {
			warnBadEnv(key, v, err)
		}
	}

	return def
}

func getDuration(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err == nil {
			return d
		}

		warnBadEnv(key, v, err)
	}

	return def
}

// getBytes читает байтовый лимит (AUD-06). Отрицательные и нулевые
// значения трактуются как «лимит не задан» и заменяются дефолтом.
func getBytes(key string, def int64) int64 {
	if v, ok := os.LookupEnv(key); ok {
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			warnBadEnv(key, v, err)
			return def
		}

		if n <= 0 {
			warnBadEnv(key, v, fmt.Errorf("must be positive"))
			return def
		}

		return n
	}

	return def
}

// warnBadEnv сообщает о некорректном значении env-переменной.
//
// До инициализации slog в main конфигурация используется на самой
// ранней стадии, поэтому предупреждение уходит в slog.Default()
// (stderr) — значение не «проглатывается» молча (AUD-18).
// errNegativeValue — значение не может быть отрицательным.
var errNegativeValue = errors.New("negative value")

func warnBadEnv(key, value string, err error) {
	// AUD-40: составные секреты (api_key внутри JSON/строки
	// целей) не светятся в логах ни на каком уровне.
	slog.Warn(
		"config: invalid environment value, using default",
		"env", key,
		"value", MaskCompositeSecret(key, value),
		"error", err.Error(),
	)
}
