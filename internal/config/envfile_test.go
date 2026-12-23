package config

// envfile_test.go — парсер и апдейтер .env (AUD-37 Settings).

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const sampleEnv = `# Header comment
HTTP_ADDR=:18080
# Kafka section
KAFKA_BROKERS=kafka.llm.net:9092
QUOTED="value with spaces"
SINGLE='single quoted'
INLINE=value # trailing comment
EMPTY=
export EXPORTED=yes
JUNK LINE WITHOUT EQUALS
API_KEYS=mp123
API_KEYS=second
`

func TestParseEnvFileSample(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")

	if err := os.WriteFile(path, []byte(sampleEnv), 0o644); err != nil {
		t.Fatal(err)
	}

	got, err := ParseEnvFile(path)
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]string{
		"HTTP_ADDR":     ":18080",
		"KAFKA_BROKERS": "kafka.llm.net:9092",
		"QUOTED":        "value with spaces",
		"SINGLE":        "single quoted",
		"INLINE":        "value",
		"EMPTY":         "",
		"EXPORTED":      "yes",
		"API_KEYS":      "second", // последнее вхождение побеждает
	}

	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}

	if _, ok := got["JUNK LINE WITHOUT EQUALS"]; ok {
		t.Error("junk line should be skipped")
	}
}

func TestParseEnvFileMissing(t *testing.T) {
	got, err := ParseEnvFile(filepath.Join(t.TempDir(), "nope.env"))
	if err != nil {
		t.Fatalf("missing file: %v", err)
	}

	if len(got) != 0 {
		t.Errorf("want empty map, got %v", got)
	}
}

func TestUpdateEnvFilePreservesStructure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")

	original := strings.Join([]string{
		"# Header comment",
		"HTTP_ADDR=:18080",
		"# Kafka section",
		"KAFKA_BROKERS=kafka.llm.net:9092 # inline note",
		"QUOTED=\"value with spaces\"",
		"EMPTY=",
		"",
	}, "\n")

	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	err := UpdateEnvFile(path, map[string]string{
		"KAFKA_BROKERS": "broker2:9092",
		"QUOTED":        "new value",
	})
	if err != nil {
		t.Fatal(err)
	}

	data, _ := os.ReadFile(path)
	got := string(data)

	// Структура: комментарии и незаменённые строки на месте.
	for _, want := range []string{
		"# Header comment",
		"HTTP_ADDR=:18080",
		"# Kafka section",
		"EMPTY=",
		"# inline note",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("lost %q in:\n%s", want, got)
		}
	}

	// Значения заменены.
	if !strings.Contains(got, "KAFKA_BROKERS=broker2:9092") {
		t.Errorf("KAFKA_BROKERS not replaced:\n%s", got)
	}

	if !strings.Contains(got, `QUOTED="new value"`) {
		t.Errorf("quoted value not replaced in style:\n%s", got)
	}

	// Round-trip: парсер видит новые значения.
	parsed, err := ParseEnvFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if parsed["KAFKA_BROKERS"] != "broker2:9092" || parsed["QUOTED"] != "new value" {
		t.Errorf("round-trip mismatch: %v", parsed)
	}
}

func TestUpdateEnvFileSpecialChars(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")

	if err := os.WriteFile(path, []byte("TARGETS=old\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Значение со спецсимволами — должно быть закавычено.
	err := UpdateEnvFile(path, map[string]string{
		"TARGETS": `heavy|https://x/metrics|KEY;litellm|http://y/metrics`,
	})
	if err != nil {
		t.Fatal(err)
	}

	parsed, _ := ParseEnvFile(path)
	if parsed["TARGETS"] != `heavy|https://x/metrics|KEY;litellm|http://y/metrics` {
		t.Errorf("special chars round-trip failed: %q", parsed["TARGETS"])
	}

	data, _ := os.ReadFile(path)
	if !strings.Contains(string(data), `"heavy|`) {
		t.Errorf("value with special chars should be quoted:\n%s", data)
	}
}

func TestUpdateEnvFileAppendsMissingKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")

	if err := os.WriteFile(path, []byte("A=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	err := UpdateEnvFile(path, map[string]string{"NEW_KEY": "new"})
	if err != nil {
		t.Fatal(err)
	}

	parsed, _ := ParseEnvFile(path)
	if parsed["NEW_KEY"] != "new" || parsed["A"] != "1" {
		t.Errorf("append failed: %v", parsed)
	}
}

func TestUpdateEnvFileCreatesNew(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")

	err := UpdateEnvFile(path, map[string]string{"A": "1"})
	if err != nil {
		t.Fatal(err)
	}

	parsed, _ := ParseEnvFile(path)
	if parsed["A"] != "1" {
		t.Errorf("create failed: %v", parsed)
	}

	data, _ := os.ReadFile(path)
	if !strings.Contains(string(data), "KILG environment file") {
		t.Error("new file should have header comment")
	}
}

func TestUpdateEnvFileReplacesAllDuplicates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")

	// Сценарий владельца: API_KEYS встречается дважды.
	if err := os.WriteFile(path, []byte("API_KEYS=first\nX=1\nAPI_KEYS=second\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	err := UpdateEnvFile(path, map[string]string{"API_KEYS": "updated"})
	if err != nil {
		t.Fatal(err)
	}

	parsed, _ := ParseEnvFile(path)
	if parsed["API_KEYS"] != "updated" {
		t.Errorf("last-wins after replace: %q", parsed["API_KEYS"])
	}

	data, _ := os.ReadFile(path)
	if strings.Count(string(data), "first") > 0 || strings.Count(string(data), "second") > 0 {
		t.Errorf("old duplicate values remain:\n%s", data)
	}
}

func TestUpdateEnvFileAtomicNoTempLeft(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")

	if err := os.WriteFile(path, []byte("A=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := UpdateEnvFile(path, map[string]string{"A": "2"}); err != nil {
		t.Fatal(err)
	}

	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.Contains(e.Name(), ".tmp.") {
			t.Errorf("temp file left behind: %s", e.Name())
		}
	}
}
