// Package videoask — клиент video-запросов к KILG gateway (AUD-33).
//
// Переиспользуемая замена scripts/video-request.sh: тело запроса
// собирается в памяти и отправляется одним http.Request, поэтому
// размер видео не ограничен лимитом аргументов shell
// («argument list too long»).
//
// Пакет не зависит от cmd-обвязки: Run принимает context, writers
// и Options — удобен для тестов и встраивания.
package videoask

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// DefaultBaseURL — адрес gateway по умолчанию.
const DefaultBaseURL = "http://127.0.0.1:18080/v1/chat/completions"

// DefaultAPIKey — демо-ключ gateway (API_KEYS пустой = auth выкл).
const DefaultAPIKey = "mp123"

// DefaultTimeout — дефолтный таймаут запроса с запасом на тяжёлое
// видео (heavy-путь может идти минуты).
const DefaultTimeout = 15 * time.Minute

// Options — параметры video-запроса.
type Options struct {
	// VideoPath — путь к видеофайлу (MP4/WebM).
	VideoPath string
	// Prompt — текстовая часть запроса.
	Prompt string
	// Model — модель gateway: litellm | heavy | ollama | "".
	Model string
	// MaxTokens — максимум токенов ответа.
	MaxTokens int
	// Stream — стриминговый режим (SSE-чанки на лету).
	Stream bool
	// BaseURL — URL endpoint'а gateway.
	BaseURL string
	// APIKey — Bearer-ключ; пустая строка = без заголовка.
	APIKey string
	// Timeout — контекстный таймаут запроса.
	Timeout time.Duration
	// ShowReasoning — печатать reasoning_content на stderr
	// (стриминг) / в stderr (non-stream).
	ShowReasoning bool
}

// request — тело запроса, wire-совместимое с protocol.ChatRequest
// gateway (OpenAI chat.completions).
type request struct {
	Model     string    `json:"model"`
	Messages  []message `json:"messages"`
	MaxTokens int       `json:"max_tokens"`
	Stream    bool      `json:"stream"`
}

type message struct {
	Role    string        `json:"role"`
	Content []contentPart `json:"content"`
}

type contentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	VideoURL *videoURL `json:"video_url,omitempty"`
}

type videoURL struct {
	URL string `json:"url"`
}

// BuildRequestBody собирает JSON-тело запроса из видеофайла.
//
// Видео читается с диска целиком (base64 ≈ ×1.37 к размеру);
// для файлов > KAFKA_MAX_MESSAGE_BYTES gateway вернёт 413/503.
func BuildRequestBody(opts Options) ([]byte, error) {
	videoBytes, err := os.ReadFile(opts.VideoPath)
	if err != nil {
		return nil, fmt.Errorf("read video: %w", err)
	}

	payload := request{
		Model:     opts.Model,
		MaxTokens: opts.MaxTokens,
		Stream:    opts.Stream,
		Messages: []message{{
			Role: "user",
			Content: []contentPart{
				{Type: "text", Text: opts.Prompt},
				{
					Type: "video_url",
					VideoURL: &videoURL{
						URL: "data:video/mp4;base64," +
							base64.StdEncoding.EncodeToString(videoBytes),
					},
				},
			},
		}},
	}

	return json.Marshal(payload)
}

// Run выполняет video-запрос и печатает ответ в stdout.
//
// Стриминговый режим печатает content-дельты на лету; reasoning
// (при ShowReasoning) — на stderr, чтобы `videoask > answer.txt`
// давал чистый ответ. Non-stream печатает итоговый content одним
// объектом.
func Run(ctx context.Context, opts Options, stdout, stderr io.Writer) error {
	if opts.VideoPath == "" {
		return errors.New("video path is required")
	}

	if opts.BaseURL == "" {
		opts.BaseURL = DefaultBaseURL
	}

	body, err := BuildRequestBody(opts)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, opts.BaseURL, bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	if opts.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+opts.APIKey)
	}

	client := &http.Client{}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))

		return fmt.Errorf("unexpected status %d: %s",
			resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	if opts.Stream {
		return streamResponse(ctx, resp.Body, opts, stdout, stderr)
	}

	return plainResponse(resp.Body, opts, stdout, stderr)
}

// streamResponse читает SSE-чанки и печатает дельты на лету.
func streamResponse(
	ctx context.Context,
	body io.Reader,
	opts Options,
	stdout, stderr io.Writer,
) error {
	scanner := bufio.NewScanner(body)
	// Чанки gateway небольшие, но usage-чанк и reasoning могут
	// быть крупнее дефолтных 64 KiB.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	var contentBuf, reasonBuf strings.Builder

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		done, err := handleStreamLine(
			scanner.Bytes(), opts, stdout, stderr,
			&contentBuf, &reasonBuf,
		)
		if err != nil {
			return err
		}

		if done {
			emitReasonFallback(
				contentBuf.String(), reasonBuf.String(),
				stdout, stderr,
			)

			return nil
		}
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read stream: %w", err)
	}

	return nil
}

// handleStreamLine обрабатывает одну SSE-строку; done=true
// означает [DONE] (стрим завершён).
func handleStreamLine(
	line []byte,
	opts Options,
	stdout, stderr io.Writer,
	contentBuf, reasonBuf *strings.Builder,
) (bool, error) {
	if !bytes.HasPrefix(line, []byte("data:")) {
		return false, nil
	}

	data := bytes.TrimSpace(line[len("data:"):])

	if len(data) == 0 {
		return false, nil
	}

	if bytes.Equal(data, []byte("[DONE]")) {
		return true, nil
	}

	delta, reasoning, err := parseChunk(data)
	if err != nil {
		// Битый чанк пропускаем: стрим не роняем.
		return false, nil
	}

	if delta != "" {
		fmt.Fprint(stdout, delta)

		if contentBuf != nil {
			contentBuf.WriteString(delta)
		}
	}

	if reasoning != "" {
		if opts.ShowReasoning {
			fmt.Fprint(stderr, reasoning)
		}

		if reasonBuf != nil {
			reasonBuf.WriteString(reasoning)
		}
	}

	return false, nil
}

// parseChunk извлекает delta.content и delta.reasoning_content из
// SSE-чанка.
func parseChunk(data []byte) (string, string, error) {
	var chunk struct {
		Choices []struct {
			Delta struct {
				Content          *string `json:"content"`
				ReasoningContent *string `json:"reasoning_content"`
			} `json:"delta"`
		} `json:"choices"`
	}

	if err := json.Unmarshal(data, &chunk); err != nil {
		return "", "", err
	}

	if len(chunk.Choices) == 0 {
		return "", "", nil
	}

	d := chunk.Choices[0].Delta

	content := ""
	if d.Content != nil {
		content = *d.Content
	}

	reasoning := ""
	if d.ReasoningContent != nil {
		reasoning = *d.ReasoningContent
	}

	return content, reasoning, nil
}

// plainResponse печатает итоговый content non-stream ответа.
func plainResponse(
	body io.Reader,
	opts Options,
	stdout, stderr io.Writer,
) error {
	respBytes, err := io.ReadAll(body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	var resp struct {
		Choices []struct {
			Message struct {
				Content          *string `json:"content"`
				ReasoningContent *string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}

	if err := json.Unmarshal(respBytes, &resp); err != nil {
		return fmt.Errorf("unmarshal response: %w", err)
	}

	if opts.ShowReasoning && len(resp.Choices) > 0 {
		if rc := resp.Choices[0].Message.ReasoningContent; rc != nil {
			fmt.Fprintln(stderr, *rc)
		}
	}

	if len(resp.Choices) == 0 {
		return errors.New("empty choices in response")
	}

	if c := resp.Choices[0].Message.Content; c != nil {
		fmt.Fprintln(stdout, *c)

		return nil
	}

	// AUD-42: provider'ы могут вернуть ответ только в
	// reasoning_content (content=null) — CLI не должен молчать.
	reason := ""

	if len(resp.Choices) > 0 {
		if rc := resp.Choices[0].Message.ReasoningContent; rc != nil {
			reason = *rc
		}
	}

	emitReasonFallback("", reason, stdout, stderr)

	return nil
}

// emitReasonFallback печатает reasoning в stdout, если content
// пуст (AUD-42): иначе CLI завершается молча и пользователь
// считает, что запрос «не сработал».
func emitReasonFallback(
	content, reason string,
	stdout, stderr io.Writer,
) {
	if content != "" || reason == "" {
		return
	}

	fmt.Fprintln(
		stderr,
		"videoask: пустой content; печатаю reasoning_content",
	)
	fmt.Fprintln(stdout, reason)
}
