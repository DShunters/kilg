// SPDX-License-Identifier: Apache-2.0

package protocol

import "encoding/json"

// AUD-38: generic OpenAI-совместимый контракт embeddings.
// Публичный API больше не зависит от ollama-специфичных структур.

// EmbeddingsRequest — запрос POST /v1/embeddings.
type EmbeddingsRequest struct {
	Model string `json:"model"`
	// Input — строка ИЛИ массив строк (OpenAI допускает оба
	// варианта; также массив токенов — не поддерживается).
	Input json.RawMessage `json:"input"`
	// EncodingFormat — "float" (дефолт), "float32" или "base64".
	EncodingFormat string `json:"encoding_format,omitempty"`
	// Dimensions — размерность выходных векторов (Matryoshka).
	Dimensions *int `json:"dimensions,omitempty"`
	// User — идентификатор конечного пользователя (passthrough).
	User string `json:"user,omitempty"`
}

// EmbeddingData — один вектор в ответе.
type EmbeddingData struct {
	Object    string    `json:"object"`
	Index     int       `json:"index"`
	Embedding []float64 `json:"embedding"`
}

// EmbeddingsUsage — учёт токенов embeddings-запроса.
type EmbeddingsUsage struct {
	PromptTokens int `json:"prompt_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

// EmbeddingsResponse — ответ POST /v1/embeddings (OpenAI-формат).
type EmbeddingsResponse struct {
	Object string           `json:"object"`
	Data   []EmbeddingData  `json:"data"`
	Model  string           `json:"model"`
	Usage  *EmbeddingsUsage `json:"usage,omitempty"`
}

// Inputs возвращает список входных строк из Input (string|array).
// Ошибка — если Input не является ни строкой, ни массивом строк.
func (r *EmbeddingsRequest) Inputs() ([]string, error) {
	if len(r.Input) == 0 {
		return nil, nil
	}

	var single string
	if err := json.Unmarshal(r.Input, &single); err == nil {
		return []string{single}, nil
	}

	var arr []string
	if err := json.Unmarshal(r.Input, &arr); err == nil {
		return arr, nil
	}

	return nil, errInvalidEmbeddingInput
}
