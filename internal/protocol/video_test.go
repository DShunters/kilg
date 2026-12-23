package protocol

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"
)

// jsonRaw упаковывает JSON-строку в json.RawMessage.
func jsonRaw(t *testing.T, s string) json.RawMessage {
	t.Helper()

	return json.RawMessage(s)
}

// b64 кодирует байты в base64-строку.
func b64(t *testing.T, b []byte) string {
	t.Helper()

	return base64.StdEncoding.EncodeToString(b)
}

// mp4Atom собирает MP4-атом: size+type+payload.
func mp4Atom(typ string, payload []byte) []byte {
	size := uint32(len(payload) + 8)

	out := make([]byte, 0, size)

	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, size)
	out = append(out, buf...)
	out = append(out, typ...)
	out = append(out, payload...)

	return out
}

// mvhdV0 собирает mvhd версии 0 с заданными timescale/duration.
func mvhdV0(timescale, duration uint32) []byte {
	payload := make([]byte, 0, 68)
	payload = append(payload, 0, 0, 0, 0)         // version+flags
	payload = append(payload, make([]byte, 8)...) // creation+modification
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, timescale)
	payload = append(payload, buf...)
	binary.BigEndian.PutUint32(buf, duration)
	payload = append(payload, buf...)
	payload = append(payload, make([]byte, 48)...) // остаток стандартного mvhd

	return mp4Atom("mvhd", payload)
}

// mvhdV1 собирает mvhd версии 1 (64-bit duration).
func mvhdV1(timescale uint32, duration uint64) []byte {
	payload := make([]byte, 0, 72)
	payload = append(payload, 1, 0, 0, 0)          // version+flags
	payload = append(payload, make([]byte, 16)...) // creation+modification (64b)
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, timescale)
	payload = append(payload, buf...)
	buf8 := make([]byte, 8)
	binary.BigEndian.PutUint64(buf8, duration)
	payload = append(payload, buf8...)
	payload = append(payload, make([]byte, 40)...) // остаток

	return mp4Atom("mvhd", payload)
}

// mp4WithMVHD собирает минимальный MP4 (ftyp + moov(mvhd)).
func mp4WithMVHD(mvhd []byte) []byte {
	return append(mp4Atom("ftyp", []byte("isom")),
		mp4Atom("moov", mvhd)...)
}

// ebmlVINT кодирует EBML variable-size integer (data bits).
func ebmlVINT(value uint64, minBytes int) []byte {
	length := minBytes

	for length < 8 {
		if value < (1<<(7*length))-1 {
			break
		}

		length++
	}

	out := make([]byte, length)

	for i := length - 1; i >= 0; i-- {
		out[i] = byte(value & 0xFF)
		value >>= 8
	}

	out[0] |= byte(1 << (8 - length))

	return out
}

// webmWithDuration собирает минимальный WebM (EBML header +
// Segment{Info{Duration}}). Duration пишется в units
// TimecodeScale по умолчанию (1 мс): 12000 -> 12 секунд.
func webmWithDuration(durationUnits float64) []byte {
	out := make([]byte, 0, 64)
	out = append(out, 0x1A, 0x45, 0xDF, 0xA3)

	// EBML header: DocType=webm.
	docType := append([]byte{0x42, 0x82, 0x84}, []byte("webm")...)
	out = append(out, ebmlVINT(uint64(len(docType)), 1)...)
	out = append(out, docType...)

	// Segment c неизвестным размером (маркер all-ones).
	segID := []byte{0x18, 0x53, 0x80, 0x67}

	// Info{Duration}: размер 8 кодируется EBML-маркером:
	// 0x80|0x08 = 0x88 (сырой 0x08 прочитался бы как 5-байтовый
	// VINT — классическая ошибка ручного EBML).
	dur := make([]byte, 8)
	binary.BigEndian.PutUint64(dur, math.Float64bits(durationUnits))
	infoPayload := append([]byte{0x44, 0x89, 0x88}, dur...)
	info := append([]byte{0x15, 0x49, 0xA9, 0x66},
		ebmlVINT(uint64(len(infoPayload)), 1)...)
	info = append(info, infoPayload...)

	out = append(out, segID...)
	out = append(out, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)
	out = append(out, info...)

	return out
}

func TestScanVideoMP4V0(t *testing.T) {
	// 10.5 секунд: timescale=1000, duration=10500.
	mp4 := mp4WithMVHD(mvhdV0(1000, 10500))

	scan := ScanVideo([]ChatMessage{{Role: roleUser,
		Content: jsonRaw(t, `[{"type":"video_url",
		"video_url":{"url":"data:video/mp4;base64,`+b64(t, mp4)+`"}}]`)}})

	if scan.Parts != 1 {
		t.Errorf("parts = %d, want 1", scan.Parts)
	}

	if !scan.DurationKnown {
		t.Fatal("duration must be known")
	}

	if math.Abs(scan.Seconds-10.5) > 0.001 {
		t.Errorf("seconds = %v, want 10.5", scan.Seconds)
	}

	if scan.Bytes != int64(len(mp4)) {
		t.Errorf("bytes = %d, want %d", scan.Bytes, len(mp4))
	}
}

func TestScanVideoMP4V1(t *testing.T) {
	// 45 секунд: timescale=90000, duration=4050000 (64-bit).
	mp4 := mp4WithMVHD(mvhdV1(90000, 4050000))

	scan := ScanVideo([]ChatMessage{{Role: roleUser,
		Content: jsonRaw(t, `[{"type":"video_url",
		"video_url":{"url":"data:video/mp4;base64,`+b64(t, mp4)+`"}}]`)}})

	if !scan.DurationKnown ||
		math.Abs(scan.Seconds-45) > 0.001 {
		t.Errorf("scan = %+v, want 45s known", scan)
	}
}

func TestScanVideoWebM(t *testing.T) {
	// 12 секунд = 12000 units TimecodeScale 1 мс.
	webm := webmWithDuration(12000)

	scan := ScanVideo([]ChatMessage{{Role: roleUser,
		Content: jsonRaw(t, `[{"type":"video_url",
		"video_url":{"url":"data:video/webm;base64,`+b64(t, webm)+`"}}]`)}})

	if !scan.DurationKnown ||
		math.Abs(scan.Seconds-12) > 0.001 {
		t.Errorf("scan = %+v, want 12s known", scan)
	}
}

func TestScanVideoNoVideo(t *testing.T) {
	// Текстовый запрос и картинка — video не находим (BC).
	msgs := []ChatMessage{
		{Role: roleUser, Content: jsonRaw(t, `"привет"`)},
		{Role: roleUser, Content: jsonRaw(t,
			`[{"type":"text","text":"а"},
			{"type":"image_url","image_url":{"url":"data:image/png;base64,AAA"}}]`)},
	}

	scan := ScanVideo(msgs)

	if scan.Parts != 0 || scan.DurationKnown {
		t.Errorf("scan = %+v, want empty", scan)
	}
}

func TestScanVideoRemoteURL(t *testing.T) {
	// Удалённый URL: часть найдена, длительность неизвестна.
	scan := ScanVideo([]ChatMessage{{Role: roleUser,
		Content: jsonRaw(t, `[{"type":"video_url",
		"video_url":{"url":"https://example.com/v.mp4"}}]`)}})

	if scan.Parts != 1 {
		t.Errorf("parts = %d, want 1", scan.Parts)
	}

	if scan.DurationKnown {
		t.Error("remote URL duration must be unknown")
	}
}

func TestScanVideoGarbage(t *testing.T) {
	// data: URL с нераспознанным контейнером.
	scan := ScanVideo([]ChatMessage{{Role: roleUser,
		Content: jsonRaw(t, `[{"type":"video_url",
		"video_url":{"url":"data:video/avi;base64,QUJDRA=="}}]`)}})

	if scan.Parts != 1 {
		t.Errorf("parts = %d, want 1", scan.Parts)
	}

	if scan.DurationKnown {
		t.Error("unknown container duration must be unknown")
	}
}

func TestScanVideoMultiplePartsMaxDuration(t *testing.T) {
	// Несколько видео — берём максимальную длительность.
	mp4Short := mp4WithMVHD(mvhdV0(1000, 5000)) // 5s
	mp4Long := mp4WithMVHD(mvhdV0(1000, 40000)) // 40s

	content := `[` +
		`{"type":"video_url","video_url":{"url":"data:video/mp4;base64,` +
		b64(t, mp4Short) + `"}},` +
		`{"type":"video_url","video_url":{"url":"data:video/mp4;base64,` +
		b64(t, mp4Long) + `"}}]`

	scan := ScanVideo([]ChatMessage{{Role: roleUser,
		Content: jsonRaw(t, content)}})

	if scan.Parts != 2 {
		t.Errorf("parts = %d, want 2", scan.Parts)
	}

	if !scan.DurationKnown ||
		math.Abs(scan.Seconds-40) > 0.001 {
		t.Errorf("seconds = %v, want max 40", scan.Seconds)
	}
}

func TestScanVideoEmpty(t *testing.T) {
	if scan := ScanVideo(nil); scan.Parts != 0 {
		t.Errorf("scan = %+v, want empty", scan)
	}
}
