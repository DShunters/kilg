package videoask

// coverage_test.go — ветки ошибок Run, стрима и plain-ответа.

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// errReader — io.Reader, всегда возвращающий ошибку.
type errReader struct{}

func (errReader) Read([]byte) (int, error) {
	return 0, errors.New("boom")
}

func TestRunDefaultsBaseURLAndFails(t *testing.T) {
	// Пустой BaseURL подставляется дефолтный; отменённый
	// контекст роняет клиент на Do (без реальной сети).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := Run(ctx, Options{
		VideoPath: writeTempVideo(t, "v"),
		BaseURL:   "",
	}, &strings.Builder{}, &strings.Builder{})
	if err == nil || !strings.Contains(err.Error(), "do request") {
		t.Errorf("err = %v, want 'do request'", err)
	}
}

func TestRunMissingVideoFile(t *testing.T) {
	err := Run(context.Background(), Options{
		VideoPath: "/nonexistent/clip.mp4",
		BaseURL:   "http://127.0.0.1:1",
	}, &strings.Builder{}, &strings.Builder{})
	if err == nil || !strings.Contains(err.Error(), "read video") {
		t.Errorf("err = %v, want 'read video'", err)
	}
}

func TestRunInvalidBaseURL(t *testing.T) {
	err := Run(context.Background(), Options{
		VideoPath: writeTempVideo(t, "v"),
		BaseURL:   "http://[::1]:namedport",
	}, &strings.Builder{}, &strings.Builder{})
	if err == nil || !strings.Contains(err.Error(), "create request") {
		t.Errorf("err = %v, want 'create request'", err)
	}
}

func TestStreamResponseCancelledContext(t *testing.T) {
	body := strings.NewReader("data: {\"choices\":[]}\ndata: [DONE]\n")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := streamResponse(
		ctx, body, Options{}, &strings.Builder{}, &strings.Builder{},
	)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestStreamResponseLineTooLong(t *testing.T) {
	// Строка больше буфера сканера (1 MiB) -> scanner.Err().
	huge := strings.Repeat("x", 1024*1024+1)
	body := strings.NewReader(huge + "\n")

	err := streamResponse(
		context.Background(), body, Options{},
		&strings.Builder{}, &strings.Builder{},
	)
	if err == nil || !strings.Contains(err.Error(), "read stream") {
		t.Errorf("err = %v, want 'read stream'", err)
	}
}

func TestHandleStreamLineEdgeCases(t *testing.T) {
	var out, errOut strings.Builder

	content := &strings.Builder{}
	reason := &strings.Builder{}

	// Пустой data: — пропускаем.
	done, err := handleStreamLine(
		[]byte("data:"), Options{}, &out, &errOut, content, reason,
	)
	if err != nil || done {
		t.Errorf("empty data: done=%v err=%v", done, err)
	}

	// Битый чанк — стрим не роняем.
	done, err = handleStreamLine(
		[]byte("data: {oops"), Options{}, &out, &errOut, content, reason,
	)
	if err != nil || done {
		t.Errorf("broken chunk: done=%v err=%v", done, err)
	}

	if out.Len() != 0 {
		t.Errorf("stdout = %q, want empty", out.String())
	}
}

func TestPlainResponseReadError(t *testing.T) {
	err := plainResponse(
		errReader{}, Options{}, &strings.Builder{}, &strings.Builder{},
	)
	if err == nil || !strings.Contains(err.Error(), "read response") {
		t.Errorf("err = %v, want 'read response'", err)
	}
}

func TestPlainResponseBrokenJSON(t *testing.T) {
	err := plainResponse(
		strings.NewReader("{not json"), Options{},
		&strings.Builder{}, &strings.Builder{},
	)
	if err == nil || !strings.Contains(err.Error(), "unmarshal") {
		t.Errorf("err = %v, want 'unmarshal'", err)
	}
}

func TestPlainResponseEmptyChoices(t *testing.T) {
	err := plainResponse(
		strings.NewReader(`{"choices":[]}`), Options{},
		&strings.Builder{}, &strings.Builder{},
	)
	if err == nil || !strings.Contains(err.Error(), "empty choices") {
		t.Errorf("err = %v, want 'empty choices'", err)
	}
}
