// SPDX-License-Identifier: Apache-2.0

package config

import (
	"encoding/json"
	"strings"

	"github.com/kafka-llm-gateway/gateway/internal/providermetrics"
)

// AUD-40: маскирование секретов в составных значениях настроек
// для UI (GET /ui/api/settings) и логов (warnBadEnv): api_key
// внутри EMBEDDING_PROVIDERS (JSON) и PROVIDER_METRICS_TARGETS
// (строка provider|url|key;...) скрывается так же, как поля
// типа secret (maskSecret).

// MaskCompositeSecret возвращает значение настройки с
// замаскированными api_key (для Composite-ключей); прочие
// ключи возвращаются без изменений.
func MaskCompositeSecret(key string, value string) string {
	switch key {
	case "EMBEDDING_PROVIDERS":
		return maskEmbedAPIKeys(value)
	case "PROVIDER_METRICS_TARGETS":
		return providermetrics.MaskTargetKeys(value)
	default:
		return value
	}
}

// maskEmbedAPIKeys маскирует api_key внутри JSON массива
// провайдеров embeddings; при ошибке парсинга возвращает
// исходное значение (валидация сообщит об ошибке отдельно).
func maskEmbedAPIKeys(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return value
	}

	var specs []EmbeddingProviderSpec
	if err := json.Unmarshal([]byte(value), &specs); err != nil {
		return value
	}

	for i := range specs {
		if specs[i].APIKey != "" {
			specs[i].APIKey = MaskSecret(specs[i].APIKey)
		}
	}

	data, err := json.Marshal(specs)
	if err != nil {
		return value
	}

	return string(data)
}

// MaskSecret — публичная обёртка маскирования (•••last3);
// используется UI-пакетом для составных секретов.
func MaskSecret(v string) string {
	if v == "" {
		return ""
	}

	if len(v) <= 3 {
		return strings.Repeat("•", len(v))
	}

	return "•••" + v[len(v)-3:]
}
