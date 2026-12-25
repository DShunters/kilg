package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Флаги CLI — константы для повторяющихся строк тестов.
const (
	flagVideo  = "-video"
	flagURL    = "-url"
	flagStream = "-stream"
)

// captureIO подменяет os.Stdout/os.Stderr на pipe'ы и
// возвращает записанное (run() печатает через os.Stdout
// напрямую).
func captureIO(t *testing.T, fn func() error) (string, string, error) {
	t.Helper()

	oldOut, oldErr := os.Stdout, os.Stderr

	rOut, wOut, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}

	rErr, wErr, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}

	os.Stdout, os.Stderr = wOut, wErr

	runErr := fn()

	_ = wOut.Close()
	_ = wErr.Close()

	os.Stdout, os.Stderr = oldOut, oldErr

	out, err := io.ReadAll(rOut)
	if err != nil {
		t.Fatalf("read stdout: %v", err)
	}

	errStr, err := io.ReadAll(rErr)
	if err != nil {
		t.Fatalf("read stderr: %v", err)
	}

	return string(out), string(errStr), runErr
}

// testVideo создаёт временный «видеофайл».
func testVideo(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "clip.mp4")

	if err := os.WriteFile(path, []byte("fake-video-bytes"), 0o600); err != nil {
		t.Fatalf("write video: %v", err)
	}

	return path
}

// gatewayServer — httptest-gateway с заданным обработчиком.
func gatewayServer(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()

	srv := httptest.NewServer(handler)

	t.Cleanup(srv.Close)

	return srv.URL
}

func TestRunFlagErrors(t *testing.T) {
	video := testVideo(t)

	cases := []struct {
		name   string
		args   []string
		errSub string
	}{
		{
			name:   "no video flag",
			args:   nil,
			errSub: "video path is required",
		},
		{
			name:   "unknown flag",
			args:   []string{"-nope"},
			errSub: "flag provided but not defined",
		},
		{
			name:   "broken timeout",
			args:   []string{flagVideo, video, "-timeout", "abc"},
			errSub: "invalid value",
		},
		{
			name:   "missing video file",
			args:   []string{"-video", "/nonexistent/clip.mp4"},
			errSub: "read video",
		},
		{
			name: "unreachable gateway",
			args: []string{
				flagVideo, video,
				"-url", "http://127.0.0.1:1/v1/chat/completions",
			},
			errSub: "do request",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := captureIO(t, func() error { return run(tc.args) })
			if err == nil {
				t.Fatal("want error")
			}

			if !strings.Contains(err.Error(), tc.errSub) {
				t.Fatalf("err = %v, want substring %q", err, tc.errSub)
			}
		})
	}
}

func TestRunPlainSuccess(t *testing.T) {
	video := testVideo(t)

	url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(
			`{"choices":[{"message":{"content":"hello world"}}]}`))
	})

	args := []string{flagVideo, video, flagURL, url}

	stdout, stderr, err := captureIO(t, func() error { return run(args) })
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if stdout != "hello world\n" {
		t.Fatalf("stdout = %q", stdout)
	}

	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

func TestRunPlainShowsReasoning(t *testing.T) {
	video := testVideo(t)

	url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(
			`{"choices":[{"message":{"content":"answer","reasoning_content":"think"}}]}`))
	})

	args := []string{
		flagVideo, video, flagURL, url, "-show-reasoning",
	}

	stdout, stderr, err := captureIO(t, func() error { return run(args) })
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if stdout != "answer\n" {
		t.Fatalf("stdout = %q", stdout)
	}

	if stderr != "think\n" {
		t.Fatalf("stderr = %q", stderr)
	}
}

func TestRunPlainReasonFallback(t *testing.T) {
	video := testVideo(t)

	url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(
			`{"choices":[{"message":{"reasoning_content":"only reasoning"}}]}`))
	})

	args := []string{flagVideo, video, flagURL, url}

	stdout, stderr, err := captureIO(t, func() error { return run(args) })
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if !strings.Contains(stderr, "пустой content") {
		t.Fatalf("stderr = %q, want hint", stderr)
	}

	if stdout != "only reasoning\n" {
		t.Fatalf("stdout = %q", stdout)
	}
}

func TestRunPlainErrorBranches(t *testing.T) {
	video := testVideo(t)

	t.Run("empty choices", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"choices":[]}`))
		})

		_, _, err := captureIO(t, func() error {
			return run([]string{flagVideo, video, flagURL, url})
		})

		if err == nil || !strings.Contains(err.Error(), "empty choices") {
			t.Fatalf("err = %v, want empty choices", err)
		}
	})

	t.Run("non-200 status", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":{"message":"bad gateway"}}`))
		})

		_, _, err := captureIO(t, func() error {
			return run([]string{flagVideo, video, flagURL, url})
		})

		if err == nil || !strings.Contains(err.Error(), "unexpected status 502") {
			t.Fatalf("err = %v, want unexpected status 502", err)
		}
	})

	t.Run("broken json body", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{not json`))
		})

		_, _, err := captureIO(t, func() error {
			return run([]string{flagVideo, video, flagURL, url})
		})

		if err == nil || !strings.Contains(err.Error(), "unmarshal response") {
			t.Fatalf("err = %v, want decode response", err)
		}
	})
}

func TestRunStreamSuccess(t *testing.T) {
	video := testVideo(t)

	url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")

		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"hm\"}}]}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
	})

	args := []string{
		flagVideo, video, flagURL, url, flagStream, "-show-reasoning",
	}

	stdout, stderr, err := captureIO(t, func() error { return run(args) })
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if stdout != "Hello" {
		t.Fatalf("stdout = %q", stdout)
	}

	if stderr != "hm" {
		t.Fatalf("stderr = %q", stderr)
	}
}

func TestRunStreamReasonFallback(t *testing.T) {
	video := testVideo(t)

	url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")

		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"why\"}}]}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
	})

	args := []string{flagVideo, video, flagURL, url, flagStream}

	stdout, stderr, err := captureIO(t, func() error { return run(args) })
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	if !strings.Contains(stderr, "пустой content") {
		t.Fatalf("stderr = %q, want hint", stderr)
	}

	if stdout != "why\n" {
		t.Fatalf("stdout = %q", stdout)
	}
}

func TestRunStreamErrorBranches(t *testing.T) {
	video := testVideo(t)

	t.Run("non-200 status", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})

		_, _, err := captureIO(t, func() error {
			return run([]string{flagVideo, video, flagURL, url, flagStream})
		})

		if err == nil || !strings.Contains(err.Error(), "unexpected status 500") {
			t.Fatalf("err = %v, want unexpected status 500", err)
		}
	})

	t.Run("broken SSE event is skipped", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {broken\n\n")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
			fmt.Fprint(w, "data: [DONE]\n\n")
		})

		stdout, _, err := captureIO(t, func() error {
			return run([]string{flagVideo, video, flagURL, url, flagStream})
		})
		if err != nil {
			t.Fatalf("run: %v", err)
		}

		if stdout != "ok" {
			t.Fatalf("stdout = %q, want ok (broken chunk skipped)", stdout)
		}
	})

	t.Run("empty stream prints nothing", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: [DONE]\n\n")
		})

		stdout, stderr, err := captureIO(t, func() error {
			return run([]string{flagVideo, video, flagURL, url, flagStream})
		})
		if err != nil {
			t.Fatalf("run: %v", err)
		}

		if stdout != "" || stderr != "" {
			t.Fatalf("stdout=%q stderr=%q, want empty", stdout, stderr)
		}
	})
}

func TestRunPassesRequestFields(t *testing.T) {
	video := testVideo(t)

	var (
		gotModel  bool
		gotStream bool
	)

	url := gatewayServer(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)

		gotStream = strings.Contains(string(body), `"stream":true`)
		gotModel = strings.Contains(string(body), `"model":"heavy"`)

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	})

	args := []string{
		flagVideo, video, flagURL, url,
		"-model", "heavy", "-max-tokens", "42", "-prompt", "Привет",
		flagStream,
	}

	if _, _, err := captureIO(t, func() error { return run(args) }); err != nil {
		t.Fatalf("run: %v", err)
	}

	if !gotStream {
		t.Fatal("stream flag not passed")
	}

	if !gotModel {
		t.Fatal("model not passed")
	}
}
func TestRunMainExitCodes(t *testing.T) {
	video := testVideo(t)

	t.Run("success exits 0", func(t *testing.T) {
		url := gatewayServer(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
		})

		_, stderr, code := captureExit(
			t, func() int {
				return runMain([]string{flagVideo, video, flagURL, url})
			},
		)

		if code != 0 {
			t.Fatalf("code = %d, want 0", code)
		}

		if stderr != "" {
			t.Fatalf("stderr = %q, want empty", stderr)
		}
	})

	t.Run("failure exits 1 with message", func(t *testing.T) {
		_, stderr, code := captureExit(t, func() int { return runMain(nil) })

		if code != 1 {
			t.Fatalf("code = %d, want 1", code)
		}

		if !strings.Contains(stderr, "videoask: video path is required") {
			t.Fatalf("stderr = %q", stderr)
		}
	})
}

// captureExit подменяет os.Stdout/os.Stderr и возвращает
// записанное плюс код, вернувший fn.
func captureExit(t *testing.T, fn func() int) (string, string, int) {
	t.Helper()

	oldOut, oldErr := os.Stdout, os.Stderr

	rOut, wOut, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}

	rErr, wErr, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}

	os.Stdout, os.Stderr = wOut, wErr

	code := fn()

	_ = wOut.Close()
	_ = wErr.Close()

	os.Stdout, os.Stderr = oldOut, oldErr

	out, err := io.ReadAll(rOut)
	if err != nil {
		t.Fatalf("read stdout: %v", err)
	}

	errStr, err := io.ReadAll(rErr)
	if err != nil {
		t.Fatalf("read stderr: %v", err)
	}

	return string(out), string(errStr), code
}
