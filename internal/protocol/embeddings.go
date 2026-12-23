// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math"
)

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
	// Truncate — расширение Ollama: обрезать input сверх
	// контекста модели (additive, BC).
	Truncate *bool `json:"truncate,omitempty"`
	// KeepAlive — расширение Ollama: время жизни модели
	// в памяти (additive, BC).
	KeepAlive string `json:"keep_alive,omitempty"`
}

// EmbeddingData — один вектор в ответе.
//
// Embedding — json.RawMessage: массив float64 (encoding_format
// float/float32) либо base64-строка (encoding_format base64,
// OpenAI-форма: embedding заменяется строкой).
type EmbeddingData struct {
	Object    string          `json:"object"`
	Index     int             `json:"index"`
	Embedding json.RawMessage `json:"embedding"`
}

// FloatsToRaw кодирует вектор как JSON-массив float64.
// TruncateVectors — Matryoshka-усечение векторов до
// запрошенных размерностей (семантика ollama-клиента:
// усечение только если вектор длиннее dims).
func TruncateVectors(vectors [][]float64, dims int) [][]float64 {
	if dims <= 0 {
		return vectors
	}

	for i := range vectors {
		if len(vectors[i]) > dims {
			vectors[i] = vectors[i][:dims]
		}
	}

	return vectors
}

// EncodeVector кодирует один вектор согласно
// encoding_format (base64 → quoted-строка; иначе float-
// массив). Используется HA-кластером embeddings (AUD-39).
func EncodeVector(vec []float64, format string) (json.RawMessage, error) {
	if format == "base64" {
		encoded, err := EncodeEmbeddingBase64(vec)
		if err != nil {
			return nil, err
		}

		return json.Marshal(encoded)
	}

	return FloatsToRaw(vec)
}

func FloatsToRaw(vec []float64) (json.RawMessage, error) {
	data, err := json.Marshal(vec)
	if err != nil {
		return nil, err
	}

	return json.RawMessage(data), nil
}

// EncodeEmbeddingBase64 кодирует вектор в base64 (float32,
// little-endian) — формат OpenAI encoding_format=base64.
func EncodeEmbeddingBase64(vec []float64) (string, error) {
	buf := make([]byte, 0, len(vec)*4)

	var scratch [4]byte

	for _, v := range vec {
		bits := math.Float32bits(float32(v))
		binary.LittleEndian.PutUint32(scratch[:], bits)
		buf = append(buf, scratch[:]...)
	}

	return base64.StdEncoding.EncodeToString(buf), nil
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
