package videoask

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeTempVideo создаёт временный видеофайл с заданным содержимым.
func writeTempVideo(t *testing.T, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "clip.mp4")

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write video: %v", err)
	}

	return path
}

// Тестовые константы (goconst).
const (
	testModel  = "litellm"
	testPrompt = "Опиши видео"
)

func TestBuildRequestBody(t *testing.T) {
	path := writeTempVideo(t, "fake-video-bytes")

	body, err := BuildRequestBody(Options{
		VideoPath: path,
		Prompt:    testPrompt,
		Model:     testModel,
		MaxTokens: 800,
		Stream:    false,
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	var req request

	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if req.Model != testModel || req.MaxTokens != 800 || req.Stream {
		t.Errorf("request fields wrong: %+v", req)
	}
}

// TestBuildRequestBodyParts проверяет состав content-частей.
func TestBuildRequestBodyParts(t *testing.T) {
	path := writeTempVideo(t, "fake-video-bytes")

	body, err := BuildRequestBody(Options{
		VideoPath: path,
		Prompt:    testPrompt,
		Model:     testModel,
		MaxTokens: 800,
	})
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	var req request

	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if len(req.Messages) != 1 || len(req.Messages[0].Content) != 2 {
		t.Fatalf("messages wrong: %+v", req.Messages)
	}

	textPart := req.Messages[0].Content[0]
	videoPart := req.Messages[0].Content[1]

	if textPart.Type != "text" || textPart.Text != testPrompt {
		t.Errorf("text part wrong: %+v", textPart)
	}

	wantB64 := "data:video/mp4;base64," +
		base64.StdEncoding.EncodeToString([]byte("fake-video-bytes"))

	if videoPart.VideoURL == nil ||
		videoPart.VideoURL.URL != wantB64 {
		t.Errorf("video url wrong: %+v", videoPart.VideoURL)
	}
}

func TestBuildRequestBodyMissingFile(t *testing.T) {
	_, err := BuildRequestBody(Options{VideoPath: "/no/such/video.mp4"})
	if err == nil {
		t.Fatal("expected error for missing video file")
	}
}

func TestParseChunkContent(t *testing.T) {
	content, reasoning, err := parseChunk(
		[]byte(`{"choices":[{"delta":{"content":"привет"}}]}`),
	)
	if err != nil || content != "привет" || reasoning != "" {
		t.Errorf("content chunk: %q %q %v", content, reasoning, err)
	}
}

func TestParseChunkReasoning(t *testing.T) {
	content, reasoning, err := parseChunk(
		[]byte(`{"choices":[{"delta":{"reasoning_content":"думаю"}}]}`),
	)
	if err != nil || content != "" || reasoning != "думаю" {
		t.Errorf("reasoning chunk: %q %q %v", content, reasoning, err)
	}
}

func TestParseChunkEdgeCases(t *testing.T) {
	// Пустой choices (heartbeat-чанк).
	content, reasoning, err := parseChunk([]byte(`{"choices":[]}`))
	if err != nil || content != "" || reasoning != "" {
		t.Errorf("empty choices: %q %q %v", content, reasoning, err)
	}

	// Битый JSON — ошибка (стрим её пропускает).
	if _, _, err := parseChunk([]byte(`{bad`)); err == nil {
		t.Error("expected error for broken chunk")
	}
}

// TestRunPlain проверяет non-stream режим через тестовый сервер.
func TestRunPlain(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer mp123" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}

			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"choices":[{"message":{
				"role":"assistant",
				"content":"Тигр идёт по саванне.",
				"reasoning_content":"внутренние размышления"}}]}`))
		},
	))
	defer srv.Close()

	path := writeTempVideo(t, "v")

	var out, errOut strings.Builder

	err := Run(context.Background(), Options{
		VideoPath: path,
		Model:     "litellm",
		BaseURL:   srv.URL,
		APIKey:    DefaultAPIKey,
	}, &out, &errOut)
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if !strings.Contains(out.String(), "Тигр идёт по саванне.") {
		t.Errorf("stdout = %q", out.String())
	}
}

// TestRunPlainShowReasoning: reasoning уходит на stderr.
func TestRunPlainShowReasoning(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"choices":[{"message":{
				"content":"ок","reasoning_content":"размышляю"}}]}`))
		},
	))
	defer srv.Close()

	path := writeTempVideo(t, "v")

	var out, errOut strings.Builder

	err := Run(context.Background(), Options{
		VideoPath:     path,
		BaseURL:       srv.URL,
		ShowReasoning: true,
	}, &out, &errOut)
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if !strings.Contains(errOut.String(), "размышляю") {
		t.Errorf("stderr = %q", errOut.String())
	}

	if strings.Contains(out.String(), "размышляю") {
		t.Errorf("reasoning leaked to stdout: %q", out.String())
	}
}

// TestRunStream проверяет стриминговый режим: дельты на лету,
// reasoning на stderr, [DONE] завершает чтение.
func TestRunStream(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")

			flusher := w.(http.Flusher)

			for _, line := range []string{
				`data: {"choices":[{"delta":{"reasoning_content":"дум"}}]}`,
				`data: {"choices":[{"delta":{"content":"Тигр"}}]}`,
				`data: {"choices":[{"delta":{"content":" идёт"}}]}`,
				`data: [DONE]`,
			} {
				_, _ = w.Write([]byte(line + "\n\n"))

				flusher.Flush()
			}
		},
	))
	defer srv.Close()

	path := writeTempVideo(t, "v")

	var out, errOut strings.Builder

	err := Run(context.Background(), Options{
		VideoPath:     path,
		BaseURL:       srv.URL,
		Stream:        true,
		ShowReasoning: true,
	}, &out, &errOut)
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if out.String() != "Тигр идёт" {
		t.Errorf("stdout = %q, want 'Тигр идёт'", out.String())
	}

	if !strings.Contains(errOut.String(), "дум") {
		t.Errorf("stderr = %q", errOut.String())
	}
}

// TestRunErrorStatus: не-200 ответ содержит snippet тела.
func TestRunErrorStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate limited"}`))
		},
	))
	defer srv.Close()

	path := writeTempVideo(t, "v")

	err := Run(context.Background(), Options{
		VideoPath: path,
		BaseURL:   srv.URL,
	}, &strings.Builder{}, &strings.Builder{})

	if err == nil || !strings.Contains(err.Error(), "429") {
		t.Errorf("err = %v, want 429", err)
	}
}

// TestRunContextTimeout: отмена контекста прерывает запрос.
func TestRunContextTimeout(t *testing.T) {
	// Handler висит до отмены клиента ИЛИ до закрытия тестового
	// сервера (иначе srv.Close() блокируется на активном соединении).
	handlerDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-handlerDone:
			}
		},
	))
	defer srv.Close()

	// LIFO: close(handlerDone) выполнится до srv.Close().
	defer close(handlerDone)

	path := writeTempVideo(t, "v")

	ctx, cancel := context.WithTimeout(
		context.Background(), 50*time.Millisecond,
	)
	defer cancel()

	err := Run(ctx, Options{
		VideoPath: path,
		BaseURL:   srv.URL,
	}, &strings.Builder{}, &strings.Builder{})
	if err == nil {
		t.Fatal("expected timeout error")
	}

	if !strings.Contains(err.Error(), "context") &&
		!strings.Contains(err.Error(), "deadline") {
		t.Errorf("err = %v, want context/deadline", err)
	}
}

// TestRunMissingVideoPath: пустой путь — ошибка.
func TestRunMissingVideoPath(t *testing.T) {
	err := Run(context.Background(), Options{},
		&strings.Builder{}, &strings.Builder{})
	if err == nil {
		t.Fatal("expected error for empty video path")
	}
}

// TestPlainResponseReasonFallback — AUD-42: content=null +
// reasoning_content — CLI печатает reasoning и предупреждение.
func TestPlainResponseReasonFallback(t *testing.T) {
	body := strings.NewReader(`{"choices":[{"message":{"content":null,` +
		`"reasoning_content":"ответ в reasoning"}}]}`)

	var out, errOut strings.Builder

	err := plainResponse(
		body, Options{}, &out, &errOut,
	)
	if err != nil {
		t.Fatalf("plainResponse: %v", err)
	}

	if !strings.Contains(out.String(), "ответ в reasoning") {
		t.Errorf("stdout = %q", out.String())
	}

	if !strings.Contains(errOut.String(), "reasoning_content") {
		t.Errorf("stderr = %q", errOut.String())
	}
}

// TestStreamResponseReasonFallback — стрим без content-дельт:
// в конце печатается накопленный reasoning.
func TestStreamResponseReasonFallback(t *testing.T) {
	body := strings.NewReader(
		"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"думал\"}}]}\n" +
			"data: [DONE]\n",
	)

	var out, errOut strings.Builder

	err := streamResponse(
		context.Background(), body, Options{}, &out, &errOut,
	)
	if err != nil {
		t.Fatalf("streamResponse: %v", err)
	}

	if !strings.Contains(out.String(), "думал") {
		t.Errorf("stdout = %q", out.String())
	}
}
