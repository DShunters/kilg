// fields.go — реестр настроек конфигурации для UI (AUD-37
// Settings). Описание полей (метки, группы, типы, секретность,
// требование рестарта) + валидация значений.
//
// Реестр — единственный источник правды для страницы Settings:
// порядок полей, группировка и плейсхолдеры берутся отсюда.
// Дефолты должны совпадать с config.Default() (проверяется
// тестом TestFieldRegistryDefaultsValid).

package config

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/kafka-llm-gateway/gateway/internal/providermetrics"
)

// FieldType — тип поля настройки (контрол ввода в UI + правило
// валидации).
type FieldType string

const (
	FieldString   FieldType = "string"
	FieldPassword FieldType = "password" // секрет: значение не отдаётся в GET
	FieldInt      FieldType = "int"
	FieldBool     FieldType = "bool"
	FieldDuration FieldType = "duration"
	FieldEnum     FieldType = "enum"
	FieldList     FieldType = "list" // через запятую
	FieldURL      FieldType = "url"
	FieldTargets  FieldType = "targets" // PROVIDER_METRICS_TARGETS
)

// FieldMeta — описание поля настройки.
type FieldMeta struct {
	Key      string    `json:"key"`
	Label    string    `json:"label"`
	Group    string    `json:"group"`
	Type     FieldType `json:"type"`
	Default  string    `json:"default"`
	Enum     []string  `json:"enum,omitempty"`
	Secret   bool      `json:"secret"`
	Editable bool      `json:"editable"`
	Restart  bool      `json:"restart"` // изменение требует рестарта
	Hot      bool      `json:"hot"`     // применяется без рестарта
	Help     string    `json:"help,omitempty"`
}

// Дефолты реестра — константы (goconst).
const (
	regTrue   = "true"
	regFalse  = "false"
	regInfo   = "info"
	regLatest = "latest"
	regZero   = "0"
	reg30s    = "30s"
	regAdmin  = "admin"
)

// Group names (порядок групп — порядок в FieldRegistry).
const (
	groupHTTP       = "HTTP / gateway"
	groupKafka      = "Kafka"
	groupHeavy      = "Heavy LLM"
	groupLitellm    = "LiteLLM"
	groupOllama     = "Ollama"
	groupMisc       = "Маршрутизация / Misc"
	groupMetrics    = "Метрики провайдеров (AUD-34)"
	groupUI         = "Административный UI (AUD-37)"
	groupContext    = "Контекстные окна (AUD-37)"
	groupJobs       = "Задачи (AUD-37)"
	groupEmbeddings = "Embeddings (HA) (AUD-39)"
)

// FieldRegistry — все поля настроек, доступные в UI.
func FieldRegistry() []FieldMeta {
	return []FieldMeta{
		// ---- HTTP / gateway ----
		{Key: "HTTP_ADDR", Label: "HTTP-адрес gateway", Group: groupHTTP,
			Type: FieldString, Default: ":18080", Editable: true, Restart: true,
			Help: "Адрес прослушивания gateway (host:port; пустой host — все интерфейсы)"},
		{Key: "MAX_REQUEST_BYTES", Group: groupHTTP,
			Label: "Лимит тела HTTP-запроса (байт)",
			Type:  FieldInt, Default: "10485760",
			Editable: true, Hot: true, Restart: false,
			Help: "Лимит JSON-тела gateway (AUD-06). Base64: видео 60 MiB " +
				"в теле занимает ~80 MiB. Отдельно от KAFKA_MAX_MESSAGE_BYTES."},
		{Key: "WORKER_HTTP_ADDR", Label: "HTTP-адрес worker", Group: groupHTTP,
			Type: FieldString, Default: ":18081", Editable: true, Restart: true,
			Help: "Адрес прослушивания worker (health/metrics)"},
		{Key: "API_KEYS", Label: "API-ключи клиентов", Group: groupHTTP,
			Type: FieldList, Default: "", Secret: true, Editable: true, Restart: true,
			Help: "Через запятую; пусто = auth выключен. /metrics и /v1/* требуют Bearer-токен"},
		{Key: "LOG_LEVEL", Label: "Уровень логирования", Group: groupHTTP,
			Type: FieldEnum, Default: regInfo, Enum: []string{"debug", regInfo, "warn", "error"},
			Editable: true, Hot: true, Restart: false,
			Help: "Применяется к gateway без рестарта; worker — после перезапуска"},

		// ---- Kafka ----
		{Key: "KAFKA_BROKERS", Label: "Брокеры Kafka", Group: groupKafka,
			Type: FieldList, Default: "kafka.llm.net:9092", Editable: true, Restart: true,
			Help: "Список брокеров через запятую"},
		{Key: "KAFKA_REQUEST_TOPIC", Label: "Топик запросов", Group: groupKafka,
			Type: FieldString, Default: "llm.requests", Editable: true, Restart: true},
		{Key: "KAFKA_EVENTS_TOPIC", Label: "Топик событий", Group: groupKafka,
			Type: FieldString, Default: "llm.events", Editable: true, Restart: true},
		{Key: "KAFKA_COMPLETED_TOPIC", Label: "Топик completed", Group: groupKafka,
			Type: FieldString, Default: "llm.completed", Editable: true, Restart: true},
		{Key: "KAFKA_FAILED_TOPIC", Label: "Топик failed", Group: groupKafka,
			Type: FieldString, Default: "llm.failed", Editable: true, Restart: true},
		{Key: "KAFKA_DLQ_TOPIC", Label: "Топик DLQ", Group: groupKafka,
			Type: FieldString, Default: "llm.dlq", Editable: true, Restart: true},
		{Key: "KAFKA_CONSUMER_GROUP", Label: "Consumer group (gateway)", Group: groupKafka,
			Type: FieldString, Default: "gateway", Editable: true, Restart: true},
		{Key: "KAFKA_WORKER_GROUP", Label: "Consumer group (worker)", Group: groupKafka,
			Type: FieldString, Default: "heavy-llm-worker", Editable: true, Restart: true},
		{Key: "KAFKA_AUTO_CREATE", Label: "Авто-создание топиков", Group: groupKafka,
			Type: FieldBool, Default: regTrue, Editable: true, Restart: true},
		{Key: "KAFKA_PARTITIONS", Label: "Партиций", Group: groupKafka,
			Type: FieldInt, Default: "3", Editable: true, Restart: true},
		{Key: "KAFKA_REPLICATION", Label: "Репликация", Group: groupKafka,
			Type: FieldInt, Default: "1", Editable: true, Restart: true},
		{Key: "KAFKA_CONSUMER_START", Label: "Старт consumer'а", Group: groupKafka,
			Type: FieldEnum, Default: regLatest, Enum: []string{regLatest, "earliest"},
			Editable: true, Restart: true},
		{Key: "KAFKA_ADDRESS_REWRITE", Label: "Address rewrite", Group: groupKafka,
			Type: FieldString, Default: "", Editable: true, Restart: true,
			Help: "Пары advertised=actual через запятую (Docker/удалённые брокеры)"},
		{Key: "KAFKA_TLS", Label: "TLS к брокерам", Group: groupKafka,
			Type: FieldBool, Default: regFalse, Editable: true, Restart: true},
		{Key: "KAFKA_TLS_INSECURE", Label: "TLS: не проверять сертификат", Group: groupKafka,
			Type: FieldBool, Default: regFalse, Editable: true, Restart: true,
			Help: "Self-signed брокеры без публичного CA"},
		{Key: "KAFKA_TLS_CA_FILE", Label: "TLS: путь к CA-файлу", Group: groupKafka,
			Type: FieldString, Default: "", Editable: true, Restart: true},
		{Key: "KAFKA_TLS_SERVER_NAME", Label: "TLS: server name (SNI)", Group: groupKafka,
			Type: FieldString, Default: "", Editable: true, Restart: true},
		{Key: "KAFKA_MAX_MESSAGE_BYTES", Label: "Max message bytes", Group: groupKafka,
			Type: FieldInt, Default: "10485760", Editable: true, Restart: true},
		{Key: "KAFKA_REQUEST_TIMEOUT", Label: "Kafka request timeout", Group: groupKafka,
			Type: FieldDuration, Default: reg30s, Editable: true, Restart: true},
		{Key: "KAFKA_LAG_INTERVAL", Label: "Lag export interval", Group: groupKafka,
			Type: FieldDuration, Default: "15s", Editable: true, Restart: true},

		// ---- Heavy LLM ----
		{Key: "OPENAI_BASE_URL", Label: "Base URL (heavy)", Group: groupHeavy,
			Type: FieldURL, Default: "https://deep.llm.net/v1", Editable: true, Restart: true},
		{Key: "OPENAI_MODEL", Label: "Модель (heavy)", Group: groupHeavy,
			Type:     FieldString,
			Default:  "HauhauCS/Qwen3.8-27B-Uncensored-HauhauCS-Aggressive-MTP-GGUF:Q6_K_P",
			Editable: true, Restart: true},
		{Key: "OPENAI_KEY", Label: "API-ключ (heavy)", Group: groupHeavy,
			Type: FieldPassword, Default: "", Secret: true, Editable: true, Restart: true,
			Help: "Пусто = ключ не отправляется. Пустое поле при сохранении = без изменений"},
		{Key: "HEAVY_LLM_TIMEOUT", Label: "Timeout (heavy)", Group: groupHeavy,
			Type: FieldDuration, Default: "2h", Editable: true, Restart: true},
		{Key: "HEAVY_LLM_IDLE_TIMEOUT", Label: "Idle timeout (heavy)", Group: groupHeavy,
			Type: FieldDuration, Default: "10m", Editable: true, Restart: true,
			Help: "Максимум времени без чанка до признания стрима мёртвым"},
		{Key: "HEAVY_WORKERS", Label: "Параллельных генераций (heavy)", Group: groupHeavy,
			Type: FieldInt, Default: "2", Editable: true, Restart: true},
		{Key: "HEAVY_MAX_RETRY", Label: "Ретраи (heavy)", Group: groupHeavy,
			Type: FieldInt, Default: "3", Editable: true, Restart: true},
		{Key: "HEAVY_HEARTBEAT", Label: "Heartbeat (heavy)", Group: groupHeavy,
			Type: FieldDuration, Default: reg30s, Editable: true, Restart: true},
		{Key: "HEAVY_MAX_TOKENS", Label: "Max tokens (heavy)", Group: groupHeavy,
			Type: FieldInt, Default: "32000", Editable: true, Restart: true},

		// ---- LiteLLM ----
		{Key: "LITELLM_URL", Label: "URL (litellm)", Group: groupLitellm,
			Type: FieldURL, Default: "http://fast.llm.net:8081/v1", Editable: true, Restart: true},
		{Key: "LITELLM_MODEL", Label: "Модель (litellm)", Group: groupLitellm,
			Type:     FieldString,
			Default:  "/models/models/gemma-4-E4B/gemma-4-E4B-it-ultra-uncensored-heretic-Q2_K_XL.gguf",
			Editable: true, Restart: true},
		{Key: "LITELLM_API_KEY", Label: "API-ключ (litellm)", Group: groupLitellm,
			Type: FieldPassword, Default: "", Secret: true, Editable: true, Restart: true},
		{Key: "LITELLM_TIMEOUT", Label: "Timeout (litellm)", Group: groupLitellm,
			Type: FieldDuration, Default: "5m", Editable: true, Restart: true},
		{Key: "LITELLM_MAX_TOKENS", Label: "Max tokens (litellm)", Group: groupLitellm,
			Type: FieldInt, Default: "20000", Editable: true, Restart: true},

		// ---- Ollama ----
		{Key: "OLLAMA_URL", Label: "URL (ollama)", Group: groupOllama,
			Type: FieldURL, Default: "http://ollama.llm.net:11434", Editable: true, Restart: true},
		{Key: "OLLAMA_MODEL", Label: "Модель (ollama)", Group: groupOllama,
			Type: FieldString, Default: "llama3.2:3b-instruct-q4_K_M", Editable: true, Restart: true},
		{Key: "OLLAMA_EMBED_MODEL", Label: "Embedding-модель (ollama)", Group: groupOllama,
			Type: FieldString, Default: "nomic-embed-text:latest", Editable: true, Restart: true},
		{Key: "OLLAMA_API_KEY", Label: "API-ключ (ollama)", Group: groupOllama,
			Type: FieldPassword, Default: "ollama", Secret: true, Editable: true, Restart: true},
		{Key: "OLLAMA_TIMEOUT", Label: "Timeout (ollama)", Group: groupOllama,
			Type: FieldDuration, Default: "5m", Editable: true, Restart: true},
		{Key: "OLLAMA_MAX_TOKENS", Label: "Max tokens (ollama)", Group: groupOllama,
			Type: FieldInt, Default: "2000", Editable: true, Restart: true},

		// ---- Embeddings (HA) ----
		{Key: "EMBEDDING_MODE", Label: "Режим HA (embeddings)", Group: groupEmbeddings,
			Type: FieldEnum, Default: "reliability",
			Enum:     []string{"reliability", "parallel", "quality"},
			Editable: true, Hot: true, Restart: false,
			Help: "reliability — failover-цепочка; parallel — шардинг input по совместимым провайдерам; quality — строгий одиночный primary"},
		{Key: "EMBEDDING_PROVIDERS", Label: "Провайдеры embeddings (JSON)", Group: groupEmbeddings,
			Type: FieldString, Default: "", Editable: true, Hot: true, Restart: false,
			Help: `JSON-массив: [{"name","url","type":"ollama|openai","models":["..."],"api_key","timeout_sec"}]; пусто = legacy-поведение (только ollama)`},
		{Key: "EMBEDDING_TIMEOUT", Label: "Timeout попытки (embeddings)", Group: groupEmbeddings,
			Type: FieldDuration, Default: "120s", Editable: true, Hot: true, Restart: false,
			Help: "Таймаут одной попытки embedding-запроса к провайдеру кластера"},

		// ---- Маршрутизация / Misc ----
		{Key: "DEFAULT_MODEL", Label: "Модель по умолчанию", Group: groupMisc,
			Type: FieldString, Default: "heavy", Editable: true, Restart: true,
			Help: "Логическое имя маршрута по умолчанию"},
		{Key: "CONTEXT_WINDOW", Label: "Контекст (legacy)", Group: groupMisc,
			Type: FieldInt, Default: "8192", Editable: false,
			Help: "Не используется кодом — заменён per-провайдерными контекст-окнами (AUD-37)"},
		{Key: "SSE_BUFFER_SIZE", Label: "SSE-буфер (KB)", Group: groupMisc,
			Type: FieldInt, Default: "1024", Editable: true, Restart: true,
			Help: "In-memory буфер SSE на запрос"},

		// ---- Метрики провайдеров ----
		{Key: "PROVIDER_METRICS_ENABLED", Label: "Метрики провайдеров", Group: groupMetrics,
			Type: FieldBool, Default: regTrue, Editable: true, Restart: true},
		{Key: "PROVIDER_METRICS_INTERVAL", Label: "Интервал скрапа", Group: groupMetrics,
			Type: FieldDuration, Default: reg30s, Editable: true, Restart: true},
		{Key: "PROVIDER_METRICS_TIMEOUT", Label: "Таймаут скрапа", Group: groupMetrics,
			Type: FieldDuration, Default: "10s", Editable: true, Restart: true},
		{Key: "PROVIDER_METRICS_TARGETS", Label: "Цели скрапа", Group: groupMetrics,
			Type: FieldTargets, Default: "", Editable: true, Hot: true, Restart: false,
			Help: "provider|url|api_key;provider|url — несколько целей через ';'"},

		// ---- Административный UI ----
		{Key: "UI_ENABLED", Label: "Включить UI", Group: groupUI,
			Type: FieldBool, Default: regTrue, Editable: true, Restart: true},
		{Key: "UI_ADMIN_USER", Label: "Логин UI", Group: groupUI,
			Type: FieldString, Default: regAdmin, Editable: true, Hot: true, Restart: false},
		{Key: "UI_ADMIN_PASSWORD", Label: "Пароль UI", Group: groupUI,
			Type: FieldPassword, Default: regAdmin, Secret: true, Editable: true, Hot: true, Restart: false},
		{Key: "UI_SESSION_SECRET", Label: "Секрет сессий", Group: groupUI,
			Type: FieldPassword, Default: "", Secret: true, Editable: true, Restart: true,
			Help: "Пусто — случайный ключ на старте (сессии инвалидируются рестартом)"},
		{Key: "UI_SESSION_TTL", Label: "TTL сессии", Group: groupUI,
			Type: FieldDuration, Default: "12h", Editable: true, Hot: true, Restart: false},
		{Key: "UI_WORKER_METRICS_URL", Label: "Worker /metrics URL", Group: groupUI,
			Type: FieldURL, Default: "http://127.0.0.1:18081/metrics", Editable: true, Restart: true,
			Help: "Для Kafka-дашборда UI (consumer lag экспортирует worker)"},

		// ---- Контекстные окна ----
		{Key: "HEAVY_CONTEXT_SIZE", Label: "Контекст (heavy)", Group: groupContext,
			Type: FieldInt, Default: regZero, Editable: true, Restart: true,
			Help: "Токены; 0/пусто — неизвестен, UI покажет «—»"},
		{Key: "LITELLM_CONTEXT_SIZE", Label: "Контекст (litellm)", Group: groupContext,
			Type: FieldInt, Default: regZero, Editable: true, Restart: true},
		{Key: "OLLAMA_CONTEXT_SIZE", Label: "Контекст (ollama)", Group: groupContext,
			Type: FieldInt, Default: regZero, Editable: true, Restart: true},

		// ---- Задачи ----
		{Key: "JOBS_MAX_STORED", Label: "Задач в памяти", Group: groupJobs,
			Type: FieldInt, Default: "1000", Editable: true, Restart: true,
			Help: "Лимит in-memory store; вытесняются старейшие ЗАВЕРШЁННЫЕ. 0 = без лимита"},
	}
}

// FieldMetaByKey — описание поля по ключу env-переменной.
func FieldMetaByKey(key string) (FieldMeta, bool) {
	for _, m := range FieldRegistry() {
		if m.Key == key {
			return m, true
		}
	}

	return FieldMeta{}, false
}

// ValidateValue проверяет значение по типу поля (+ per-key
// правила). Пустое значение допустимо для string/password/list
// (осмысленные дефолты: auth выключен, ключ не отправляется и
// т.п.); остальные типы требуют корректное непустое значение.
func ValidateValue(m FieldMeta, value string) error {
	validator, ok := typeValidators[m.Type]
	if !ok {
		return fmt.Errorf("неизвестный тип поля %q", m.Type)
	}

	return validator(m, value)
}

// typeValidators — валидаторы по типам полей (cyclop: диспетчер
// через map вместо switch).
var typeValidators = map[FieldType]func(FieldMeta, string) error{
	FieldString:   func(m FieldMeta, v string) error { return validateStringKey(m.Key, v) },
	FieldPassword: func(m FieldMeta, v string) error { return validateStringKey(m.Key, v) },
	FieldBool:     validateBool,
	FieldInt:      func(m FieldMeta, v string) error { return validateInt(m.Key, v) },
	FieldDuration: func(m FieldMeta, v string) error { return validateDuration(v) },
	FieldEnum:     validateEnum,
	FieldList:     func(m FieldMeta, v string) error { return validateList(v) },
	FieldURL:      func(m FieldMeta, v string) error { return validateURL(v) },
	FieldTargets:  func(m FieldMeta, v string) error { return validateTargets(v) },
}

func validateBool(_ FieldMeta, value string) error {
	if value != regTrue && value != regFalse {
		return fmt.Errorf("ожидается true или false")
	}

	return nil
}

func validateEnum(m FieldMeta, value string) error {
	for _, e := range m.Enum {
		if value == e {
			return nil
		}
	}

	return fmt.Errorf("допустимые значения: %s", strings.Join(m.Enum, ", "))
}

// validateStringKey — per-key правила для строковых полей.
func validateStringKey(key string, value string) error {
	switch key {
	case "KAFKA_ADDRESS_REWRITE":
		return validateRewrite(value)
	case "HTTP_ADDR", "WORKER_HTTP_ADDR":
		return validateListenAddr(value)
	}

	return nil
}

// validateRewrite — пары advertised=actual через запятую.
func validateRewrite(value string) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}

	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return fmt.Errorf("пустая пара в address rewrite")
		}

		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 || strings.TrimSpace(kv[0]) == "" || strings.TrimSpace(kv[1]) == "" {
			return fmt.Errorf("пара %q должна быть формата advertised=actual", part)
		}
	}

	return nil
}

// validateListenAddr — host:port (host может быть пустым).
func validateListenAddr(value string) error {
	if strings.TrimSpace(value) == "" || strings.ContainsAny(value, " \t") {
		return fmt.Errorf("некорректный адрес %q", value)
	}

	idx := strings.LastIndex(value, ":")
	if idx < 0 {
		return fmt.Errorf("адрес %q должен заканчиваться на :порт", value)
	}

	port := value[idx+1:]
	if port == "" {
		return fmt.Errorf("пустой порт в адресе %q", value)
	}

	if _, err := strconv.Atoi(port); err != nil {
		return fmt.Errorf("порт %q не число", port)
	}

	return nil
}

// intMin — минимумы для per-key числовых правил.
var intMin = map[string]int{
	"HEAVY_WORKERS":           1,
	"KAFKA_PARTITIONS":        1,
	"KAFKA_REPLICATION":       1,
	"SSE_BUFFER_SIZE":         1,
	"KAFKA_MAX_MESSAGE_BYTES": 1,
	"MAX_REQUEST_BYTES":       1,
	"HEAVY_MAX_TOKENS":        1,
	"LITELLM_MAX_TOKENS":      1,
	"OLLAMA_MAX_TOKENS":       1,
	"HEAVY_MAX_RETRY":         0,
	"JOBS_MAX_STORED":         0,
	"HEAVY_CONTEXT_SIZE":      0,
	"LITELLM_CONTEXT_SIZE":    0,
	"OLLAMA_CONTEXT_SIZE":     0,
}

func validateInt(key string, value string) error {
	n, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return fmt.Errorf("ожидается целое число, получено %q", value)
	}

	if min, ok := intMin[key]; ok && n < min {
		return fmt.Errorf("значение %d меньше минимума %d", n, min)
	}

	return nil
}

func validateDuration(value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("пустая длительность")
	}

	d, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil {
		return fmt.Errorf("некорректная длительность %q (примеры: 30s, 10m, 2h)", value)
	}

	if d < 0 {
		return fmt.Errorf("отрицательная длительность %q", value)
	}

	return nil
}

func validateList(value string) error {
	if strings.TrimSpace(value) == "" {
		return nil // пустой список осмыслен (auth выключен)
	}

	for _, part := range strings.Split(value, ",") {
		if strings.TrimSpace(part) == "" {
			return fmt.Errorf("пустой элемент списка в %q", value)
		}
	}

	return nil
}

func validateURL(value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("пустой URL")
	}

	u, err := url.Parse(strings.TrimSpace(value))
	if err != nil {
		return fmt.Errorf("некорректный URL %q: %v", value, err)
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("схема %q — ожидается http или https", u.Scheme)
	}

	if u.Host == "" {
		return fmt.Errorf("пустой host в URL %q", value)
	}

	return nil
}

// validateTargets — формат PROVIDER_METRICS_TARGETS:
// provider|url[|api_key] через ';'.
func validateTargets(value string) error {
	if strings.TrimSpace(value) == "" {
		return nil // цели не заданы — скрапер выключен
	}

	for _, seg := range strings.Split(value, ";") {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			return fmt.Errorf("пустая цель в targets")
		}

		// AUD-40: в сообщениях не эхоим api_key.
		masked := providermetrics.MaskTargetSeg(seg)

		parts := strings.Split(seg, "|")
		if len(parts) < 2 || len(parts) > 3 {
			return fmt.Errorf(
				"цель %q: ожидается provider|url[|api_key]",
				masked,
			)
		}

		if strings.TrimSpace(parts[0]) == "" {
			return fmt.Errorf("цель %q: пустой provider", masked)
		}

		if strings.TrimSpace(parts[1]) == "" {
			return fmt.Errorf("цель %q: пустой url", masked)
		}
	}

	return nil
}
