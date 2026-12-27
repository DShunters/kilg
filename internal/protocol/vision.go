package protocol

import (
	"encoding/json"
	"strings"
)

// imagePart — срез OpenAI multimodal content-части
// (`content: [{type:text},{type:image_url}]`).
type imagePart struct {
	Type     string `json:"type"`
	ImageURL *struct {
		URL string `json:"url"`
	} `json:"image_url"`
}

// EstimateVisionBytes оценивает объём image-данных multimodal-запроса
// (AUD-29).
//
// Оцениваются только `data:`-URL (base64 внутри запроса): их длина в
// символах ≈ 4/3 от размера картинки в байтах. Удалённые `http(s)`-URL
// не оцениваются — реальный размер неизвестен gateway'у без
// дополнительного запроса; такой запрос считается «маленьким».
//
// Невалидный или строковый content пропускается (текстовые запросы
// дают 0 — обратная совместимость).
func EstimateVisionBytes(messages []ChatMessage) int64 {
	var total int64

	for _, m := range messages {
		if len(m.Content) == 0 {
			continue
		}

		var parts []imagePart

		// Строковый content (типичный текстовый запрос) не
		// разбирается как массив — это не ошибка.
		if json.Unmarshal(m.Content, &parts) != nil {
			continue
		}

		for i := range parts {
			p := &parts[i]

			if p.Type != "image_url" || p.ImageURL == nil {
				continue
			}

			if strings.HasPrefix(p.ImageURL.URL, "data:") {
				total += int64(len(p.ImageURL.URL))
			}
		}
	}

	return total
}
