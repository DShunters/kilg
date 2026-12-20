package protocol

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"strings"
)

// videoPart — срез OpenAI-совместимой video content-части.
//
// Каноническая форма (подтверждена живым probing'ом heavy-
// провайдера 2026-12-20):
//
//	{"type":"video_url","video_url":{"url":"data:video/mp4;base64,..."}}
type videoPart struct {
	Type     string          `json:"type"`
	VideoURL json.RawMessage `json:"video_url"`
}

// videoURLObject — объектная форма video_url.
type videoURLObject struct {
	URL string `json:"url"`
}

// VideoScan — результат сканирования video-частей запроса (AUD-31).
type VideoScan struct {
	// Parts — количество video-частей (0 = видео нет).
	Parts int
	// Seconds — максимальная длительность среди распознанных
	// частей.
	Seconds float64
	// DurationKnown — хотя бы у одной части длительность
	// распознана.
	DurationKnown bool
	// Bytes — суммарный размер base64-decoded payload'ов
	// (data:-частей).
	Bytes int64
}

// ScanVideo находит video-части в messages и определяет их
// длительность (AUD-31).
//
// Обрабатываются только data:-URL (MP4/MOV через moov/mvhd, WebM
// через EBML Segment/Info/Duration). Удалённые http(s)-URL и
// нераспознанные контейнеры дают DurationKnown=false —
// маршрутизация отправит такой запрос на heavy (лимит 30с
// гарантировать нельзя).
//
// Строковый контент (текстовые запросы) даёт пустой результат —
// обратная совместимость.
func ScanVideo(messages []ChatMessage) VideoScan {
	var scan VideoScan

	for i := range messages {
		content := messages[i].Content

		if len(content) == 0 {
			continue
		}

		var parts []videoPart

		// Строковый контент не разбирается как массив — это не
		// ошибка.
		if json.Unmarshal(content, &parts) != nil {
			continue
		}

		for j := range parts {
			url, ok := videoURLOf(&parts[j])

			if !ok {
				continue
			}

			scan.Parts++

			if !strings.HasPrefix(url, "data:") {
				// Удалённый URL: размер и длительность неизвестны
				// без дополнительного запроса.
				continue
			}

			payload, err := dataURLPayload(url)

			if err != nil {
				continue
			}

			scan.Bytes += int64(len(payload))

			if secs, ok := parseVideoDuration(payload); ok {
				scan.DurationKnown = true

				if secs > scan.Seconds {
					scan.Seconds = secs
				}
			}
		}
	}

	return scan
}

// videoURLOf извлекает URL из video-части (объектная или строковая
// форма video_url).
func videoURLOf(p *videoPart) (string, bool) {
	if p.Type != "video_url" || len(p.VideoURL) == 0 {
		return "", false
	}

	var obj videoURLObject

	if json.Unmarshal(p.VideoURL, &obj) == nil && obj.URL != "" {
		return obj.URL, true
	}

	// Строковая форма: "video_url": "data:...".
	var s string

	if json.Unmarshal(p.VideoURL, &s) == nil && s != "" {
		return s, true
	}

	return "", false
}

// errNoDataURLPayload — data:-URL без запятой между метаданными и
// payload.
var errNoDataURLPayload = errors.New("data url has no payload")

// dataURLPayload декодирует base64-payload data:-URL.
func dataURLPayload(url string) ([]byte, error) {
	idx := strings.Index(url, ",")

	if idx < 0 {
		return nil, errNoDataURLPayload
	}

	return base64.StdEncoding.DecodeString(url[idx+1:])
}

// parseVideoDuration определяет длительность по байтам контейнера:
// MP4/MOV (moov/mvhd) или WebM (EBML Segment/Info/Duration).
func parseVideoDuration(b []byte) (float64, bool) {
	if secs, ok := parseMP4Duration(b); ok {
		return secs, true
	}

	if secs, ok := parseWebMDuration(b); ok {
		return secs, true
	}

	return 0, false
}

// maxVideoSeconds — разумный потолок длительности; больше —
// подозрительные данные (мусор вместо контейнера).
const maxVideoSeconds = 24 * 60 * 60

// parseMP4Duration обходит атом MP4 и извлекает moov/mvhd.
func parseMP4Duration(b []byte) (float64, bool) {
	for off := 0; off+8 <= len(b); {
		size, hdr, ok := atomHeader(b, off)

		if !ok {
			break
		}

		typ := string(b[off+4 : off+8])
		body := b[off+hdr : off+size]

		if typ == "moov" {
			if secs, ok := findMVHD(body); ok {
				return secs, true
			}
		}

		off += size
	}

	return 0, false
}

// findMVHD ищет mvhd среди детей атома.
func findMVHD(body []byte) (float64, bool) {
	for off := 0; off+8 <= len(body); {
		size, hdr, ok := atomHeader(body, off)

		if !ok {
			break
		}

		typ := string(body[off+4 : off+8])

		if typ == "mvhd" {
			return parseMVHD(body[off+hdr : off+size])
		}

		off += size
	}

	return 0, false
}

// atomHeader возвращает размер атома и длину заголовка (8 или
// 16 для 64-bit size).
func atomHeader(b []byte, off int) (int, int, bool) {
	if off+8 > len(b) {
		return 0, 0, false
	}

	size := int(binary.BigEndian.Uint32(b[off : off+4]))
	hdr := 8

	switch size {
	case 1:
		// 64-bit размер.
		if off+16 > len(b) {
			return 0, 0, false
		}

		size = int(binary.BigEndian.Uint64(b[off+8 : off+16]))
		hdr = 16
	case 0:
		// Атом до конца файла.
		size = len(b) - off
	}

	if size < hdr || off+size > len(b) {
		return 0, 0, false
	}

	return size, hdr, true
}

// parseMVHD извлекает длительность из тела mvhd (версии 0 и 1).
func parseMVHD(b []byte) (float64, bool) {
	if len(b) < 4 {
		return 0, false
	}

	var (
		timescale uint64
		duration  uint64
	)

	switch b[0] {
	case 0:
		// version+flags(4) + creation(4) + modification(4) +
		// timescale(4) + duration(4).
		if len(b) < 20 {
			return 0, false
		}

		timescale = uint64(binary.BigEndian.Uint32(b[12:16]))
		duration = uint64(binary.BigEndian.Uint32(b[16:20]))
	case 1:
		// version+flags(4) + creation(8) + modification(8) +
		// timescale(4) + duration(8).
		if len(b) < 32 {
			return 0, false
		}

		timescale = uint64(binary.BigEndian.Uint32(b[20:24]))
		duration = binary.BigEndian.Uint64(b[24:32])
	default:
		return 0, false
	}

	if timescale == 0 {
		return 0, false
	}

	secs := float64(duration) / float64(timescale)

	if secs <= 0 || secs > maxVideoSeconds {
		return 0, false
	}

	return secs, true
}

// WebM/EBML ID.
const (
	ebmlHeaderID      = 0x1A45DFA3
	ebmlSegmentID     = 0x18538067
	ebmlInfoID        = 0x1549A966
	ebmlDuration      = 0x4489
	ebmlTimecodeScale = 0x2AD7B1
)

// defaultTimecodeScaleNS — TimecodeScale по умолчанию (1 мс):
// Duration в файлах ffmpeg/libvpx expressed в units этого scale.
const defaultTimecodeScaleNS = 1000000

// parseWebMDuration извлекает Duration из минимального обхода EBML
// (Header → Segment → Info → Duration).
func parseWebMDuration(b []byte) (float64, bool) {
	if !isEBMLMagic(b) {
		return 0, false
	}

	// Пропускаем EBML Header (содержимое не важно).
	id, _, hdrEnd, ok := ebmlElement(b, 0)

	if !ok || id != ebmlHeaderID {
		return 0, false
	}

	bodyPos, bodyEnd, ok := findWebMSegment(b, hdrEnd)

	if !ok {
		return 0, false
	}

	if bodyEnd < 0 || bodyEnd > len(b) {
		// Unknown size — до конца данных.
		bodyEnd = len(b)
	}

	return findWebMInfo(b, bodyPos, bodyEnd)
}

// isEBMLMagic проверяет сигнатуру EBML (1A 45 DF A3).
func isEBMLMagic(b []byte) bool {
	return len(b) >= 11 &&
		b[0] == 0x1A && b[1] == 0x45 &&
		b[2] == 0xDF && b[3] == 0xA3
}

// findWebMSegment ищет Segment среди элементов верхнего уровня EBML.
func findWebMSegment(b []byte, pos int) (int, int, bool) {
	for pos < len(b) {
		id, bodyPos, bodyEnd, ok := ebmlElement(b, pos)

		if !ok {
			return 0, 0, false
		}

		if id == ebmlSegmentID {
			return bodyPos, bodyEnd, true
		}

		if bodyEnd < 0 {
			return 0, 0, false
		}

		pos = bodyEnd
	}

	return 0, 0, false
}

// findWebMInfo обходит детей Segment'а в поисках Info.
func findWebMInfo(b []byte, start, end int) (float64, bool) {
	pos := start

	for pos < end {
		id, bodyPos, bodyEnd, ok := ebmlElementBounded(
			b, pos, end,
		)

		if !ok {
			return 0, false
		}

		if id == ebmlInfoID {
			return parseWebMInfo(b, bodyPos, bodyEnd)
		}

		pos = bodyEnd
	}

	return 0, false
}

// parseWebMInfo извлекает длительность из тела Info:
// Duration (float, units TimecodeScale) и TimecodeScale (uint, ns).
//
// Эмпирика (ffmpeg/libvpx, 2026-12-20): Duration = 8000 для
// 8-секундного файла — units TimecodeScale по умолчанию 1 мс.
// Файлы, пишущие Duration в наносекундах, покрыты fallback-веткой.
func parseWebMInfo(b []byte, start, end int) (float64, bool) {
	var (
		duration      float64
		hasDuration   bool
		timecodeScale = uint64(defaultTimecodeScaleNS)
	)

	pos := start

	for pos < end {
		id, bodyPos, bodyEnd, ok := ebmlElementBounded(
			b, pos, end,
		)

		if !ok {
			return 0, false
		}

		switch id {
		case ebmlDuration:
			if bodyEnd-bodyPos != 8 {
				return 0, false
			}

			bits := binary.BigEndian.Uint64(b[bodyPos:bodyEnd])
			duration = math.Float64frombits(bits)
			hasDuration = true
		case ebmlTimecodeScale:
			if v, ok := readEBMLUnsigned(
				b[bodyPos:bodyEnd],
			); ok {
				timecodeScale = v
			}
		}

		pos = bodyEnd
	}

	if !hasDuration {
		return 0, false
	}

	// Основная формула: units TimecodeScale.
	if secs := duration *
		float64(timecodeScale) * 1e-9; plausibleDuration(secs) {
		return secs, true
	}

	// Fallback: muxer'ы, пишущие Duration в наносекундах.
	if secs := duration * 1e-9; plausibleDuration(secs) {
		return secs, true
	}

	return 0, false
}

// readEBMLUnsigned читает EBML unsigned integer (big-endian,
// маркерный бит отбрасывается).
func readEBMLUnsigned(b []byte) (uint64, bool) {
	if len(b) == 0 || len(b) > 8 {
		return 0, false
	}

	var value uint64

	for _, c := range b {
		value = value<<8 | uint64(c)
	}

	// Маркерный бит — старший бит первого байта.
	value &= (1 << (8*len(b) - 1)) - 1

	return value, true
}

// plausibleDuration проверяет разумность длительности.
func plausibleDuration(secs float64) bool {
	return !math.IsNaN(secs) && secs > 0 &&
		secs <= maxVideoSeconds
}

// ebmlElement читает элемент по смещению: возвращает ID и границы
// тела [bodyPos, bodyEnd). bodyEnd == -1 означает unknown size
// (данные до конца срезa).
func ebmlElement(b []byte, pos int) (uint64, int, int, bool) {
	return ebmlElementBounded(b, pos, len(b))
}

// ebmlElementBounded — ebmlElement с принудительной границей конца.
func ebmlElementBounded(
	b []byte,
	pos, end int,
) (uint64, int, int, bool) {
	if pos < 0 || pos >= end || end > len(b) {
		return 0, 0, 0, false
	}

	id, idLen, _, ok := readEBMLVINT(b, pos, true)

	if !ok {
		return 0, 0, 0, false
	}

	size, sizeLen, allOnes, ok := readEBMLVINT(
		b, pos+idLen, false,
	)

	if !ok {
		return 0, 0, 0, false
	}

	bodyPos := pos + idLen + sizeLen

	if allOnes {
		return id, bodyPos, -1, true
	}

	if size > uint64(end-bodyPos) {
		return 0, 0, 0, false
	}

	return id, bodyPos, bodyPos + int(size), true
}

// readEBMLVINT читает EBML variable-size integer.
//
// keepMarker=true — для ID (маркерный бит сохраняется); false —
// для размера (маркер отбрасывается). allOnes=true означает
// "unknown size" (все data-биты единицы).
func readEBMLVINT(
	b []byte,
	pos int,
	keepMarker bool,
) (uint64, int, bool, bool) {
	if pos >= len(b) {
		return 0, 0, false, false
	}

	first := b[pos]

	if first == 0 {
		return 0, 0, false, false
	}

	length := 1

	for mask := byte(0x80); mask != 0; mask >>= 1 {
		if first&mask != 0 {
			break
		}

		length++
	}

	if length > 8 || pos+length > len(b) {
		return 0, 0, false, false
	}

	var value uint64

	for i := range length {
		value = value<<8 | uint64(b[pos+i])
	}

	if !keepMarker {
		// Отбрасываем маркерный бит.
		value &= (1 << (7 * length)) - 1
	}

	allOnes := !keepMarker && value == (1<<(7*length))-1

	return value, length, allOnes, true
}
