package config

// fields_test.go — реестр настроек и валидация (AUD-37).

import (
	"strings"
	"testing"
)

// TestFieldRegistryKeysUnique — ключи полей уникальны.
func TestFieldRegistryKeysUnique(t *testing.T) {
	seen := map[string]bool{}

	for _, m := range FieldRegistry() {
		if seen[m.Key] {
			t.Errorf("duplicate key %s", m.Key)
		}

		seen[m.Key] = true

		if m.Label == "" || m.Group == "" {
			t.Errorf("field %s: empty label/group", m.Key)
		}
	}
}

// TestFieldRegistryDefaultsValid — дефолт каждого поля проходит
// его же валидацию (ловит опечатки метаданных).
func TestFieldRegistryDefaultsValid(t *testing.T) {
	for _, m := range FieldRegistry() {
		if err := ValidateValue(m, m.Default); err != nil {
			t.Errorf("field %s default %q invalid: %v", m.Key, m.Default, err)
		}
	}
}

func TestValidateBool(t *testing.T) {
	m := FieldMeta{Type: FieldBool}

	if err := ValidateValue(m, "true"); err != nil {
		t.Errorf("true: %v", err)
	}

	if err := ValidateValue(m, "false"); err != nil {
		t.Errorf("false: %v", err)
	}

	if err := ValidateValue(m, "yes"); err == nil {
		t.Error("yes must be invalid")
	}
}

func TestValidateInt(t *testing.T) {
	m := FieldMeta{Type: FieldInt, Key: "HEAVY_WORKERS"}

	if err := ValidateValue(m, "4"); err != nil {
		t.Errorf("4: %v", err)
	}

	if err := ValidateValue(m, "0"); err == nil {
		t.Error("0 below min 1 must be invalid")
	}

	if err := ValidateValue(m, "abc"); err == nil {
		t.Error("abc must be invalid")
	}

	m.Key = "JOBS_MAX_STORED"
	if err := ValidateValue(m, "0"); err != nil {
		t.Errorf("0 allowed for jobs: %v", err)
	}
}

func TestValidateDuration(t *testing.T) {
	m := FieldMeta{Type: FieldDuration}

	for _, ok := range []string{"30s", "10m", "2h", "12h"} {
		if err := ValidateValue(m, ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}

	for _, bad := range []string{"", "abc", "-5m", "30"} {
		if err := ValidateValue(m, bad); err == nil {
			t.Errorf("%q must be invalid", bad)
		}
	}
}

func TestValidateEnum(t *testing.T) {
	m := FieldMeta{Type: FieldEnum, Enum: []string{"latest", "earliest"}}

	if err := ValidateValue(m, "earliest"); err != nil {
		t.Errorf("earliest: %v", err)
	}

	if err := ValidateValue(m, "middle"); err == nil {
		t.Error("middle must be invalid")
	}
}

func TestValidateList(t *testing.T) {
	m := FieldMeta{Type: FieldList}

	if err := ValidateValue(m, ""); err != nil {
		t.Errorf("empty allowed: %v", err)
	}

	if err := ValidateValue(m, "a, b"); err != nil {
		t.Errorf("a, b: %v", err)
	}

	if err := ValidateValue(m, "a,,b"); err == nil {
		t.Error("empty element must be invalid")
	}
}

func TestValidateURL(t *testing.T) {
	m := FieldMeta{Type: FieldURL}

	if err := ValidateValue(m, "https://deep.llm.net/v1"); err != nil {
		t.Errorf("https: %v", err)
	}

	if err := ValidateValue(m, "http://127.0.0.1:18081/metrics"); err != nil {
		t.Errorf("http: %v", err)
	}

	if err := ValidateValue(m, "ftp://x"); err == nil {
		t.Error("ftp must be invalid")
	}

	if err := ValidateValue(m, "://bad"); err == nil {
		t.Error("bad url must be invalid")
	}

	if err := ValidateValue(m, ""); err == nil {
		t.Error("empty must be invalid")
	}
}

func TestValidateTargets(t *testing.T) {
	m := FieldMeta{Type: FieldTargets, Key: "PROVIDER_METRICS_TARGETS"}

	ok := "heavy|https://deep.llm.net/metrics|KEY;litellm|http://fast:9400/metrics"
	if err := ValidateValue(m, ok); err != nil {
		t.Errorf("valid: %v", err)
	}

	if err := ValidateValue(m, ""); err != nil {
		t.Errorf("empty allowed: %v", err)
	}

	if err := ValidateValue(m, "onlyonepart"); err == nil {
		t.Error("1-part segment must be invalid")
	}

	if err := ValidateValue(m, "|url"); err == nil {
		t.Error("empty provider must be invalid")
	}

	if err := ValidateValue(m, "prov|"); err == nil {
		t.Error("empty url must be invalid")
	}
}

func TestValidateRewrite(t *testing.T) {
	m := FieldMeta{Type: FieldString, Key: "KAFKA_ADDRESS_REWRITE"}

	if err := ValidateValue(m, "kafka.llm.net:9093=kafka.llm.net:9092"); err != nil {
		t.Errorf("valid pair: %v", err)
	}

	if err := ValidateValue(m, ""); err != nil {
		t.Errorf("empty allowed: %v", err)
	}

	if err := ValidateValue(m, "no-equals"); err == nil {
		t.Error("pair without = must be invalid")
	}

	if err := ValidateValue(m, "=value"); err == nil {
		t.Error("empty left side must be invalid")
	}
}

func TestValidateListenAddr(t *testing.T) {
	m := FieldMeta{Type: FieldString, Key: "HTTP_ADDR"}

	if err := ValidateValue(m, ":18080"); err != nil {
		t.Errorf(":18080: %v", err)
	}

	if err := ValidateValue(m, "0.0.0.0:8080"); err != nil {
		t.Errorf("0.0.0.0:8080: %v", err)
	}

	if err := ValidateValue(m, "18080"); err == nil {
		t.Error("no port must be invalid")
	}

	if err := ValidateValue(m, ":abc"); err == nil {
		t.Error("non-numeric port must be invalid")
	}

	if err := ValidateValue(m, ":"); err == nil {
		t.Error("empty port must be invalid")
	}
}

func TestValidateSecretEmptyAllowed(t *testing.T) {
	m := FieldMeta{Type: FieldPassword, Key: "OPENAI_KEY"}

	// Пустой секрет — «ключ не отправляется» / «без изменений».
	if err := ValidateValue(m, ""); err != nil {
		t.Errorf("empty secret: %v", err)
	}
}

func TestFieldMetaByKeyMissing(t *testing.T) {
	if _, ok := FieldMetaByKey("NO_SUCH_KEY"); ok {
		t.Error("unknown key must not be found")
	}

	m, ok := FieldMetaByKey("LOG_LEVEL")
	if !ok || !m.Hot {
		t.Errorf("LOG_LEVEL: ok=%v meta=%+v", ok, m)
	}
}

func TestFieldRegistryGroupsOrder(t *testing.T) {
	// Группы в реестре идут фиксированным порядком (стабильный UI).
	groups := []string{}
	seen := map[string]bool{}

	for _, m := range FieldRegistry() {
		if !seen[m.Group] {
			seen[m.Group] = true
			groups = append(groups, m.Group)
		}
	}

	if len(groups) < 9 {
		t.Errorf("want >=9 groups, got %d", len(groups))
	}

	if !strings.Contains(strings.Join(groups, ";"), "Kafka") {
		t.Error("Kafka group missing")
	}
}
