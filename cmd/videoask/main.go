// Command videoask — CLI-клиент video-запросов к KILG gateway
// (AUD-33, замена scripts/video-request.sh).
//
// Пример:
//
//		go run ./cmd/videoask -video ~/Downloads/tiger.mp4 -prompt "Опиши видео" -model litellm -max-tokens 8000
//
//	     ./bin/videoask-kilg-darwin-amd64 -video ~/Downloads/tiger.mp4 \
//	       -prompt "Опиши видео" -model heavy -max-tokens 8000
//
//	     ./bin/videoask-kilg-darwin-amd64 -video ~/Downloads/tiger.mp4 \
//	       -prompt "Опиши видео" -model litellm -max-tokens 4000
//
// Стриминг (дельты на лету, reasoning на stderr):
//
//	go run ./cmd/videoask -video clip.mp4 -stream -show-reasoning
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/kafka-llm-gateway/gateway/internal/videoask"
)

func main() {
	os.Exit(runMain(os.Args[1:]))
}

// runMain выполняет run и возвращает код выхода; отделено от
// main ради юнит-тестируемости (семантика не меняется: ошибка →
// exit 1).
func runMain(args []string) int {
	if err := run(args); err != nil {
		fmt.Fprintf(os.Stderr, "videoask: %v\n", err)

		return 1
	}

	return 0
}

// run парсит флаги и выполняет запрос; defer'ы завершаются до
// выхода из main (gocritic exitAfterDefer).
func run(args []string) error {
	fs := flag.NewFlagSet("videoask", flag.ContinueOnError)

	var (
		videoPath     = fs.String("video", "", "путь к видеофайлу (обязательно)")
		prompt        = fs.String("prompt", "Опиши видео", "текстовый промпт")
		model         = fs.String("model", "litellm", "модель gateway: litellm|heavy|ollama")
		maxTokens     = fs.Int("max-tokens", 8000, "максимум токенов ответа")
		stream        = fs.Bool("stream", false, "стриминговый режим (SSE-дельты на лету)")
		showReasoning = fs.Bool("show-reasoning", false, "печатать reasoning_content на stderr")
		baseURL       = fs.String("url", videoask.DefaultBaseURL, "URL endpoint'а gateway")
		apiKey        = fs.String("key", videoask.DefaultAPIKey, "Bearer-ключ (пусто = без заголовка)")
		timeout       = fs.Duration("timeout", videoask.DefaultTimeout, "таймаут запроса")
	)

	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(
		context.Background(), syscall.SIGINT, syscall.SIGTERM,
	)
	defer stop()

	timeoutCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	opts := videoask.Options{
		VideoPath:     *videoPath,
		Prompt:        *prompt,
		Model:         *model,
		MaxTokens:     *maxTokens,
		Stream:        *stream,
		BaseURL:       *baseURL,
		APIKey:        *apiKey,
		Timeout:       *timeout,
		ShowReasoning: *showReasoning,
	}

	return videoask.Run(timeoutCtx, opts, os.Stdout, os.Stderr)
}
