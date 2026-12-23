// SPDX-License-Identifier: Apache-2.0

package config

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

// Режимы HA-кластера embeddings (AUD-39).
const (
	// EmbeddingModeReliability — цепочка failover: первый
	// успех из списка провайдеров (надёжность важнее).
	EmbeddingModeReliability = "reliability"
	// EmbeddingModeParallel — шардинг input по совместимым
	// провайдерам с мерджем по индексам и fallback шарда
	// (скорость важнее).
	EmbeddingModeParallel = "parallel"
	// EmbeddingModeQuality — строгий одиночный primary
	// (первый в списке): качество/однородность важнее
	// доступности.
	EmbeddingModeQuality = "quality"
)

// Диалекты протокола embedding-провайдеров.
const (
	// EmbeddingTypeOllama — нативный Ollama /api/embed
	// (ответ {embeddings: [[...]]}).
	EmbeddingTypeOllama = "ollama"
	// EmbeddingTypeOpenAI — OpenAI-совместимый /v1/embeddings
	// (ответ {data: [{embedding, index}]}).
	EmbeddingTypeOpenAI = "openai"
)

// DefaultEmbeddingTimeout — дефолтный таймаут одной попытки
// embedding-запроса к провайдеру кластера.
const DefaultEmbeddingTimeout = 120

// EmbeddingProviderSpec — один embedding-провайдер HA-кластера
// ( элемент массива EMBEDDING_PROVIDERS).
type EmbeddingProviderSpec struct {
	// Name — идентификатор провайдера (уникальный, для логов
	// и ошибок).
	Name string `json:"name"`
	// URL — базовый URL: для type=ollama хост (клиент сам
	// добавляет /api/embed), для type=openai база API (клиент
	// добавляет /embeddings; обычно .../v1).
	URL string `json:"url"`
	// Type — диалект протокола: ollama | openai.
	Type string `json:"type"`
	// Models — список моделей эмбеддингов, которые
	// обслуживает провайдер (точное совпадение с запросом).
	Models []string `json:"models"`
	// APIKey — Bearer-токен (опционально).
	APIKey string `json:"api_key,omitempty"`
	// TimeoutSec — переопределение таймаута попытки, сек.
	TimeoutSec int `json:"timeout_sec,omitempty"`
}

// ValidEmbeddingMode проверяет значение EMBEDDING_MODE.
func ValidEmbeddingMode(mode string) bool {
	switch mode {
	case EmbeddingModeReliability,
		EmbeddingModeParallel,
		EmbeddingModeQuality:
		return true
	default:
		return false
	}
}

// ParseEmbeddingProviders парсит и валидирует JSON массив
// провайдеров embeddings (пустая строка = кластер не
// настроен, nil без ошибки).
func ParseEmbeddingProviders(raw string) ([]EmbeddingProviderSpec, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	var specs []EmbeddingProviderSpec
	if err := json.Unmarshal([]byte(raw), &specs); err != nil {
		return nil, fmt.Errorf(
			"parse EMBEDDING_PROVIDERS: %w", err,
		)
	}

	if len(specs) == 0 {
		return nil, fmt.Errorf(
			"EMBEDDING_PROVIDERS: пустой массив",
		)
	}

	seen := make(map[string]bool, len(specs))

	for i := range specs {
		if err := validateEmbeddingSpec(&specs[i], seen); err != nil {
			return nil, fmt.Errorf(
				"EMBEDDING_PROVIDERS[%d]: %w", i, err,
			)
		}
	}

	return specs, nil
}

// validateEmbeddingSpec валидирует один элемент массива
// (циклопатия: проверки разнесены по helper'ам).
func validateEmbeddingSpec(
	spec *EmbeddingProviderSpec,
	seen map[string]bool,
) error {
	spec.Name = strings.TrimSpace(spec.Name)
	spec.URL = strings.TrimSpace(spec.URL)
	spec.Type = strings.ToLower(strings.TrimSpace(spec.Type))

	if err := validateEmbedName(spec, seen); err != nil {
		return err
	}

	if err := validateEmbedURL(spec); err != nil {
		return err
	}

	if err := validateEmbedType(spec); err != nil {
		return err
	}

	if err := validateEmbedModels(spec); err != nil {
		return err
	}

	if spec.TimeoutSec < 0 {
		return fmt.Errorf("timeout_sec должен быть >= 0")
	}

	return nil
}

// validateEmbedName — уникальное имя провайдера.
func validateEmbedName(
	spec *EmbeddingProviderSpec,
	seen map[string]bool,
) error {
	if spec.Name == "" {
		return fmt.Errorf("name обязателен")
	}

	if seen[spec.Name] {
		return fmt.Errorf("дублирующееся name %q", spec.Name)
	}

	seen[spec.Name] = true

	return nil
}

// validateEmbedURL — http(s)-адрес провайдера.
func validateEmbedURL(spec *EmbeddingProviderSpec) error {
	if spec.URL == "" {
		return fmt.Errorf("url обязателен")
	}

	u, err := url.Parse(spec.URL)
	if err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") ||
		u.Host == "" {
		return fmt.Errorf(
			"url %q: требуется http(s)-адрес", spec.URL,
		)
	}

	return nil
}

// validateEmbedType — диалект протокола ollama|openai.
func validateEmbedType(spec *EmbeddingProviderSpec) error {
	switch spec.Type {
	case EmbeddingTypeOllama, EmbeddingTypeOpenAI:
		return nil
	default:
		return fmt.Errorf(
			"type %q: допустимы ollama|openai", spec.Type,
		)
	}
}

// validateEmbedModels — непустой список моделей.
func validateEmbedModels(spec *EmbeddingProviderSpec) error {
	if len(spec.Models) == 0 {
		return fmt.Errorf("models: нужен хотя бы один")
	}

	for i := range spec.Models {
		spec.Models[i] = strings.TrimSpace(spec.Models[i])
		if spec.Models[i] == "" {
			return fmt.Errorf("models[%d]: пустая модель", i)
		}
	}

	return nil
}
