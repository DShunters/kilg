package config

// coverage_test.go — ветки валидации embeddings-конфига,
// маскирования секретов и файловых ошибок .env.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ---- embedding.go: режимы и парсер EMBEDDING_PROVIDERS ----

// covListenAddrKey — ключ адреса прослушивания (goconst).
const covListenAddrKey = "HTTP_ADDR"

func TestValidEmbeddingModeBranches(t *testing.T) {
	for _, mode := range []string{
		EmbeddingModeReliability,
		EmbeddingModeParallel,
		EmbeddingModeQuality,
	} {
		if !ValidEmbeddingMode(mode) {
			t.Errorf("ValidEmbeddingMode(%q) = false", mode)
		}
	}

	for _, mode := range []string{"", "nope", "RELIABILITY"} {
		if ValidEmbeddingMode(mode) {
			t.Errorf("ValidEmbeddingMode(%q) = true", mode)
		}
	}
}

func TestParseEmbeddingProvidersEmptyAndBroken(t *testing.T) {
	specs, err := ParseEmbeddingProviders("   ")
	if err != nil || specs != nil {
		t.Errorf("пустая строка: specs=%v err=%v", specs, err)
	}

	if _, err := ParseEmbeddingProviders("{oops"); err == nil {
		t.Error("битый JSON: ошибка не возвращена")
	}

	if _, err := ParseEmbeddingProviders("[]"); err == nil {
		t.Error("пустой массив: ошибка не возвращена")
	}
}

func TestParseEmbeddingProvidersValid(t *testing.T) {
	raw := `[{"name":" e1 ","url":" http://ollama.llm.net",` +
		`"type":" OLLAMA ","models":[" m1 ","m2"],"timeout_sec":30}]`

	specs, err := ParseEmbeddingProviders(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	if len(specs) != 1 {
		t.Fatalf("specs = %+v", specs)
	}

	spec := specs[0]
	if spec.Name != "e1" || spec.URL != "http://ollama.llm.net" {
		t.Errorf("trim не применён: %+v", spec)
	}

	if spec.Type != EmbeddingTypeOllama {
		t.Errorf("type не нормализован: %q", spec.Type)
	}

	if len(spec.Models) != 2 || spec.Models[0] != "m1" {
		t.Errorf("models не нормализованы: %v", spec.Models)
	}
}

func TestParseEmbeddingProvidersInvalidSpecs(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{
			"пустое имя",
			`[{"name":"","url":"http://h","type":"openai","models":["m"]}]`,
		},
		{
			"дубликат имени",
			`[{"name":"a","url":"http://h","type":"openai","models":["m"]},` +
				`{"name":"a","url":"http://h2","type":"openai","models":["m"]}]`,
		},
		{
			"битый url",
			`[{"name":"a","url":"ftp://h","type":"openai","models":["m"]}]`,
		},
		{
			"пустой url",
			`[{"name":"a","url":"","type":"openai","models":["m"]}]`,
		},
		{
			"неизвестный type",
			`[{"name":"a","url":"http://h","type":"grpc","models":["m"]}]`,
		},
		{
			"пустые models",
			`[{"name":"a","url":"http://h","type":"openai","models":[]}]`,
		},
		{
			"пустая модель",
			`[{"name":"a","url":"http://h","type":"openai","models":["  "]}]`,
		},
		{
			"отрицательный timeout",
			`[{"name":"a","url":"http://h","type":"openai","models":["m"],"timeout_sec":-1}]`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseEmbeddingProviders(tc.raw); err == nil {
				t.Errorf("ошибка не возвращена: %s", tc.raw)
			}
		})
	}
}

// ---- secrets.go: маскирование ----

func TestMaskSecretBranches(t *testing.T) {
	cases := map[string]string{
		"":      "",
		"ab":    "••",
		"abc":   "•••",
		"mp123": "•••123",
	}

	for in, want := range cases {
		if got := MaskSecret(in); got != want {
			t.Errorf("MaskSecret(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestMaskCompositeSecretBranches(t *testing.T) {
	// Прочие ключи — без изменений.
	if got := MaskCompositeSecret("OPENAI_KEY", "secret"); got != "secret" {
		t.Errorf("чужой ключ изменён: %q", got)
	}

	// Пустое значение embeddings-провайдеров (trim -> пусто).
	if got := MaskCompositeSecret("EMBEDDING_PROVIDERS", "  "); got != "" {
		t.Errorf("пустое значение: %q", got)
	}

	// Битый JSON возвращается как есть.
	if got := MaskCompositeSecret("EMBEDDING_PROVIDERS", "{oops"); got != "{oops" {
		t.Errorf("битый JSON: %q", got)
	}

	masked := MaskCompositeSecret("EMBEDDING_PROVIDERS",
		`[{"name":"e","url":"http://ollama.llm.net","type":"openai",`+
			`"models":["m"],"api_key":"MEGASECRET1"}]`)

	if strings.Contains(masked, "MEGASECRET1") ||
		!strings.Contains(masked, "•••ET1") {
		t.Errorf("api_key не замаскирован: %s", masked)
	}

	targets := MaskCompositeSecret("PROVIDER_METRICS_TARGETS",
		"litellm|http://fast.llm.net/v1|MEGASECRET2")

	if strings.Contains(targets, "MEGASECRET2") ||
		!strings.Contains(targets, "•••ET2") {
		t.Errorf("ключ целей не замаскирован: %s", targets)
	}
}

// ---- fields.go: branches валидаторов ----

func TestValidateValueUnknownType(t *testing.T) {
	err := ValidateValue(FieldMeta{Type: FieldType("wat")}, "x")
	if err == nil || !strings.Contains(err.Error(), "неизвестный тип") {
		t.Errorf("err = %v", err)
	}
}

func TestValidateRewriteEmptyPair(t *testing.T) {
	m := FieldMeta{Key: "KAFKA_ADDRESS_REWRITE", Type: FieldString}

	if err := ValidateValue(m, "a=b,,c=d"); err == nil {
		t.Error("пустая пара не отклонена")
	}
}

func TestValidateListenAddrWhitespace(t *testing.T) {
	m := FieldMeta{Key: covListenAddrKey, Type: FieldString}

	if err := ValidateValue(m, "ho st:80"); err == nil {
		t.Error("адрес с пробелом не отклонён")
	}
}

func TestValidateURLParseError(t *testing.T) {
	m := FieldMeta{Type: FieldURL}

	if err := ValidateValue(m, "://bad"); err == nil {
		t.Error("некорректный URL не отклонён")
	}
}

func TestValidateTargetsBadPartCount(t *testing.T) {
	m := FieldMeta{Type: FieldTargets}

	// Без разделителя и с лишней частью.
	for _, value := range []string{"nosep", "a|b|c|d"} {
		if err := ValidateValue(m, value); err == nil {
			t.Errorf("цель %q не отклонена", value)
		}
	}
}

// ---- envfile.go: файловые ошибки и редкие ветки ----

func TestParseEnvFileReadError(t *testing.T) {
	// Каталог вместо файла: ReadFile вернёт ошибку (не NotExist).
	if _, err := ParseEnvFile(t.TempDir()); err == nil {
		t.Error("ошибка чтения каталога не возвращена")
	}
}

func TestUpdateEnvFileEmptyChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")

	if err := UpdateEnvFile(path, nil); err != nil {
		t.Errorf("пустые изменения: %v", err)
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Error("файл не должен создаваться при пустых изменениях")
	}
}

func TestUpdateEnvFileReadError(t *testing.T) {
	err := UpdateEnvFile(t.TempDir(), map[string]string{"A": "1"})
	if err == nil {
		t.Error("ошибка чтения каталога не возвращена")
	}
}

func TestUpdateEnvFileExistingEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")

	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := UpdateEnvFile(path, map[string]string{"NEW": "1"}); err != nil {
		t.Fatalf("update: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(string(data), "NEW=1") {
		t.Errorf("ключ не добавлен: %q", data)
	}
}

func TestUpdateEnvFileInlineCommentPreserved(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")

	original := "KEY=\"old\" # хвостовой комментарий\n"
	if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := UpdateEnvFile(path, map[string]string{"KEY": "replaced"}); err != nil {
		t.Fatalf("update: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Значение без спецсимволов — без кавычек; комментарий
	// сохраняется (некавыченный путь rebuildPlainLine).
	line := strings.TrimSpace(string(data))
	want := `KEY=replaced # хвостовой комментарий`

	if line != want {
		t.Errorf("строка = %q, want %q", line, want)
	}
}

func TestUpdateEnvFileCreateTempError(t *testing.T) {
	// Каталога нет — CreateTemp в writeEnvAtomic падает.
	path := filepath.Join(t.TempDir(), "missing", ".env")

	err := UpdateEnvFile(path, map[string]string{"A": "1"})
	if err == nil || !strings.Contains(err.Error(), "create temp env file") {
		t.Errorf("err = %v", err)
	}
}

func TestWriteEnvAtomicRenameError(t *testing.T) {
	dir := t.TempDir()

	// Rename файла на существующий каталог завершается ошибкой.
	target := filepath.Join(dir, "adir")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}

	err := writeEnvAtomic(target, "A=1\n", 0o644)
	if err == nil || !strings.Contains(err.Error(), "rename env file") {
		t.Errorf("err = %v", err)
	}
}

// ---- config.go: предупреждение о битых целях скрапа ----

func TestLoadWarnsBadMetricsTargets(t *testing.T) {
	t.Setenv("PROVIDER_METRICS_TARGETS", "badentry")

	cfg := Load()

	// Битая цель отбрасывается, кластер остаётся без целей.
	if len(cfg.ProviderMetricsTargets) != 0 {
		t.Errorf("targets = %+v", cfg.ProviderMetricsTargets)
	}
}
