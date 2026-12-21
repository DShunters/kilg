#!/usr/bin/env bash
# video-request.sh — ОТСЛОЖЕННЫЙ (LEGACY, AUD-33) вариант
# отправки видео-запросов в KILG gateway.
#
## Этот провайдер может переварить видео продолжительностью +30 сек и размером до 50 mb (Cколько максимум пока не понятно)
# ./scripts/video-request.sh ./tiger.mp4 "Опиши видео" heavy 8000 
#
## Этот провайдер может переварить видео до 5 сек и до 5 mb
# ./scripts/video-request.sh ./tiger.mp4 "Опиши видео" litellm 4000 
#
# Основная утилита теперь — Go-клиент:
#
#   go run ./cmd/videoask -video clip.mp4 -prompt "Опиши видео"  -model litellm
#   go run ./cmd/videoask -video clip.mp4 -prompt "Опиши видео"  -stream -show-reasoning
#
# (internal/videoask: context.Context, стриминг SSE, тесты).
# Скрипт сохранён для обратной совместимости и не будет
# развиваться.
#
# Обходит лимит аргументов shell («argument list too long»):
# тело запроса собирается в временный файл и отправляется
# через `curl -d @file`, поэтому размер видео не ограничен
# размером argv.
#
# Использование:
#   scripts/video-request.sh <видео> [промпт] [модель] [max_tokens]
#
# Переменные окружения:
#   KILG_URL  — URL gateway (дефолт http://127.0.0.1:18080/v1/chat/completions)
#   KILG_KEY  — Bearer-ключ (дефолт mp123; пустая строка = без заголовка)
#
# Маршрутизация (AUD-31): видео ≤ VIDEO_DIRECT_MAX_SECONDS (30с)
# и model:litellm -> direct; длиннее или неизвестно -> heavy.
# Тело запроса больше 10 MiB требует MAX_REQUEST_BYTES и
# KAFKA_MAX_MESSAGE_BYTES на gateway/worker (дефолт 10 MiB).
set -euo pipefail

VIDEO=${1:?usage: video-request.sh <video> [prompt] [model] [max_tokens]}
PROMPT=${2:-Опиши видео}
MODEL=${3:-litellm}
MAX_TOKENS=${4:-8000}
#MODEL=${3:-heavy}
#MAX_TOKENS=${4:-32000}

URL=${KILG_URL:-http://127.0.0.1:18080/v1/chat/completions}
KEY=${KILG_KEY-mp123}

if [ ! -f "$VIDEO" ]; then
	echo "video file not found: $VIDEO" >&2
	exit 1
fi

TMP=$(mktemp "${TMPDIR:-/tmp}/kilg-video-req.XXXXXX.json")
trap 'rm -f "$TMP"' EXIT

# Тело запроса собирает python: читает видео-файл напрямую,
# без передачи base64 через аргументы shell.
python3 - "$VIDEO" "$PROMPT" "$MODEL" "$MAX_TOKENS" > "$TMP" <<'PY'
import base64
import json
import sys

video, prompt, model, max_tokens = sys.argv[1:5]

with open(video, "rb") as fh:
	payload = fh.read()

b64 = base64.b64encode(payload).decode()

print(json.dumps({
	"model": model,
	"max_tokens": int(max_tokens),
	"stream": False,
	"messages": [{
		"role": "user",
		"content": [
			{"type": "text", "text": prompt},
			{
				"type": "video_url",
				"video_url": {"url": "data:video/mp4;base64," + b64},
			},
		],
	}],
}, ensure_ascii=False))
PY

echo "video: $VIDEO ($(wc -c < "$VIDEO" | tr -d ' ') bytes), body: $(wc -c < "$TMP" | tr -d ' ') bytes" >&2

AUTH_ARGS=()

if [ -n "$KEY" ]; then
	AUTH_ARGS=(-H "Authorization: Bearer $KEY")
fi

curl -N -sS "$URL" \
	-H 'Content-Type: application/json' \
	${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} \
	-d @"$TMP"
