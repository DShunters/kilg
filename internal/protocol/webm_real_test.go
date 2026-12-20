package protocol

import (
	"os"
	"testing"
)

// TestScanVideoRealWebM — парсер против реального файла ffmpeg
// (libvpx, 8 секунд).
func TestScanVideoRealWebM(t *testing.T) {
	b, err := os.ReadFile("/tmp/short.webm")

	if err != nil {
		t.Skip("no /tmp/short.webm fixture")
	}

	scan := ScanVideo([]ChatMessage{{Role: "user",
		Content: jsonRaw(t, `[{"type":"video_url",
		"video_url":{"url":"data:video/webm;base64,`+b64(t, b)+`"}}]`)}})

	if scan.Parts != 1 || !scan.DurationKnown {
		t.Fatalf("scan = %+v, want 1 part known", scan)
	}

	// ffmpeg пишет Duration с точностью микросекунд; допуск 0.2с.
	if scan.Seconds < 7.8 || scan.Seconds > 8.2 {
		t.Errorf("seconds = %v, want ~8", scan.Seconds)
	}
}
