package protocol

// coverage_test.go — ветки embeddings-хелперов, JSON-ошибки
// chat/responses-структур, конвертация Responses-запроса и
// EBML/MP4-парсер длительности видео.

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"
)

// ---- embeddings.go ----

func TestTruncateVectorsBranches(t *testing.T) {
	vecs := [][]float64{{1, 2, 3}, {4, 5, 6}}

	// dims <= 0 — без изменений.
	got := TruncateVectors(vecs, 0)
	if len(got[0]) != 3 {
		t.Errorf("dims=0 изменил вектор: %v", got[0])
	}

	// Уечение только если вектор длиннее dims.
	got = TruncateVectors(vecs, 2)
	if len(got[0]) != 2 || got[0][0] != 1 || got[0][1] != 2 {
		t.Errorf("усечение неверно: %v", got[0])
	}
}

func TestEncodeVectorFormats(t *testing.T) {
	vec := []float64{1, 2}

	encoded, err := EncodeVector(vec, "base64")
	if err != nil {
		t.Fatalf("base64: %v", err)
	}

	var s string
	if err := json.Unmarshal(encoded, &s); err != nil {
		t.Fatalf("base64 не строка: %v", err)
	}

	raw, err := EncodeVector(vec, "float")
	if err != nil {
		t.Fatalf("float: %v", err)
	}

	if string(raw) != "[1,2]" {
		t.Errorf("float raw = %s", raw)
	}

	// NaN роняет json.Marshal во float-ветке.
	if _, err := EncodeVector([]float64{math.NaN()}, "float"); err == nil {
		t.Error("NaN float: ошибка не возвращена")
	}

	// base64-ветка не падает на NaN.
	if _, err := EncodeVector([]float64{math.NaN()}, "base64"); err != nil {
		t.Errorf("NaN base64: %v", err)
	}
}

// ---- openai.go: JSON-ветки ----

func TestChatMessageJSONErrorBranches(t *testing.T) {
	var m ChatMessage

	if err := m.UnmarshalJSON([]byte("42")); err == nil {
		t.Error("unmarshal числа: ошибка не возвращена")
	}

	m = ChatMessage{Content: json.RawMessage("{oops")}
	if _, err := m.MarshalJSON(); err == nil {
		t.Error("битый content: ошибка не возвращена")
	}
}

func TestChatRequestJSONErrorBranches(t *testing.T) {
	var r ChatRequest

	if err := r.UnmarshalJSON([]byte("42")); err == nil {
		t.Error("unmarshal числа: ошибка не возвращена")
	}

	r = ChatRequest{
		Messages: []ChatMessage{{Content: json.RawMessage("{oops")}},
	}

	if _, err := r.MarshalJSON(); err == nil {
		t.Error("битый content: ошибка не возвращена")
	}
}

func TestMergeToolCallDeltasIdentityFields(t *testing.T) {
	dst := []ToolCall{{
		Index:    0,
		Function: ToolFunction{Arguments: `{"a":`},
	}}

	src := []ToolCall{{
		Index:    0,
		ID:       testCallID,
		Type:     responsesTypeFunction,
		Function: ToolFunction{Name: weatherTool, Arguments: "1}"},
	}}

	got := MergeToolCallDeltas(dst, src)

	if len(got) != 1 {
		t.Fatalf("got = %+v", got)
	}

	if got[0].ID != testCallID || got[0].Type != responsesTypeFunction {
		t.Errorf("identity не слит: %+v", got[0])
	}

	if got[0].Function.Name != weatherTool {
		t.Errorf("name не слит: %+v", got[0].Function)
	}

	if got[0].Function.Arguments != `{"a":1}` {
		t.Errorf("arguments = %q", got[0].Function.Arguments)
	}
}

// ---- responses.go: валидация ----

func TestValidateResponsesInputWrongShape(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[123]`),
	}

	body := ValidateResponsesRequest(&req)
	if body == nil {
		t.Fatal("массив чисел должен отклоняться")
	}
}

func TestValidateResponsesValidArray(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(
			`[{"type":"message","role":"user","content":"hi"}]`,
		),
	}

	if body := ValidateResponsesRequest(&req); body != nil {
		t.Errorf("валидный массив: %v", body)
	}
}

func TestValidateResponsesRoleShortcut(t *testing.T) {
	// Элемент без type, но с ролью — шорткат message.
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[{"role":"user","content":"hi"}]`),
	}

	if body := ValidateResponsesRequest(&req); body != nil {
		t.Errorf("шорткат роли: %v", body)
	}
}

func TestValidateResponsesOutputWithoutCallID(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(
			`[{"type":"function_call_output","output":"x"}]`,
		),
	}

	body := ValidateResponsesRequest(&req)
	if body == nil {
		t.Fatal("call_id обязателен для function_call_output")
	}
}

// ---- responses.go: ToChatRequest ----

func TestToChatRequestConvertError(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[123]`),
	}

	if _, err := req.ToChatRequest(); err == nil {
		t.Error("ошибка конвертации не возвращена")
	}
}

func TestToChatRequestOptionalFields(t *testing.T) {
	parallel := true
	req := ResponsesRequest{
		Model:             "m",
		Input:             json.RawMessage(`"hi"`),
		ParallelToolCalls: &parallel,
		Metadata:          map[string]string{"k": "v"},
	}

	chat, err := req.ToChatRequest()
	if err != nil {
		t.Fatalf("to chat: %v", err)
	}

	if chat.ParallelToolCalls == nil || !*chat.ParallelToolCalls {
		t.Error("parallel_tool_calls не проброшен")
	}

	if chat.Metadata["k"] != "v" {
		t.Errorf("metadata = %v", chat.Metadata)
	}
}

func TestToChatRequestInvalidItemType(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[{"type":"bogus"}]`),
	}

	if _, err := req.ToChatRequest(); err == nil {
		t.Error("неизвестный type: ошибка не возвращена")
	}
}

func TestToChatRequestRoleShortcut(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[{"role":"user","content":"hi"}]`),
	}

	chat, err := req.ToChatRequest()
	if err != nil {
		t.Fatalf("to chat: %v", err)
	}

	if len(chat.Messages) != 1 ||
		chat.Messages[0].Role != responsesRoleUser {
		t.Errorf("messages = %+v", chat.Messages)
	}
}

func TestToChatRequestBadMessageContent(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(
			`[{"type":"message","role":"user","content":[123]}]`,
		),
	}

	if _, err := req.ToChatRequest(); err == nil {
		t.Error("битый content: ошибка не возвращена")
	}
}

func TestToChatRequestFunctionCallDefaults(t *testing.T) {
	// function_call без arguments + output без значения.
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[` +
			`{"type":"function_call","call_id":"c1","name":"f"},` +
			`{"type":"function_call_output","call_id":"c1"}` +
			`]`),
	}

	chat, err := req.ToChatRequest()
	if err != nil {
		t.Fatalf("to chat: %v", err)
	}

	if len(chat.Messages) != 2 {
		t.Fatalf("messages = %+v", chat.Messages)
	}

	if got := chat.Messages[0].ToolCalls[0].Function.Arguments; got != "{}" {
		t.Errorf("arguments по умолчанию = %q", got)
	}

	if string(chat.Messages[1].Content) != `""` {
		t.Errorf("пустой output = %s", chat.Messages[1].Content)
	}
}

func TestToChatRequestMessageWithoutContent(t *testing.T) {
	req := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`[{"type":"message","role":"user"}]`),
	}

	chat, err := req.ToChatRequest()
	if err != nil {
		t.Fatalf("to chat: %v", err)
	}

	if string(chat.Messages[0].Content) != `""` {
		t.Errorf("content = %s", chat.Messages[0].Content)
	}
}

// ---- responses.go: JSON ----

func TestResponsesRequestUnmarshalBadInput(t *testing.T) {
	var r ResponsesRequest

	if err := r.UnmarshalJSON([]byte("42")); err == nil {
		t.Error("unmarshal числа: ошибка не возвращена")
	}
}

func TestResponsesRequestMarshalBranches(t *testing.T) {
	// Битый Input роняет marshal.
	r := ResponsesRequest{
		Model: "m",
		Input: json.RawMessage("{oops"),
	}

	if _, err := r.MarshalJSON(); err == nil {
		t.Error("битый input: ошибка не возвращена")
	}

	// Без Extra — прямой marshal.
	r = ResponsesRequest{
		Model: "m",
		Input: json.RawMessage(`"hi"`),
	}

	data, err := r.MarshalJSON()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	if len(data) == 0 {
		t.Error("пустой результат marshal")
	}
}

// ---- validate.go: embeddings ----

func TestValidateEmbeddingsBadInput(t *testing.T) {
	req := EmbeddingsRequest{
		Model: "m",
		Input: json.RawMessage(`[123]`),
	}

	if body := ValidateEmbeddingsRequest(&req); body == nil {
		t.Error("массив чисел должен отклоняться")
	}
}

func TestValidateEmbeddingsZeroDimensions(t *testing.T) {
	dims := 0
	req := EmbeddingsRequest{
		Model:      "m",
		Input:      json.RawMessage(`"x"`),
		Dimensions: &dims,
	}

	if body := ValidateEmbeddingsRequest(&req); body == nil {
		t.Error("dimensions < 1 должен отклоняться")
	}
}

// ---- vision.go ----

func TestEstimateVisionBytesEmptyContent(t *testing.T) {
	if got := EstimateVisionBytes(
		[]ChatMessage{{Role: responsesRoleUser}},
	); got != 0 {
		t.Errorf("пустой content = %d", got)
	}
}

// ---- video.go: MP4 ----

// covVideoURLType — тип video-части в тестах.
const covVideoURLType = "video_url"

func TestScanVideoEmptyContentAndBadDataURL(t *testing.T) {
	// Пустой content — пропускается.
	if scan := ScanVideo([]ChatMessage{
		{Role: responsesRoleUser},
	}); scan.Parts != 0 {
		t.Errorf("пустой content: %+v", scan)
	}

	// data:-URL без запятой — часть учтена, длительность неизвестна.
	content := json.RawMessage(
		`[{"type":"video_url","video_url":{"url":"data:video/mp4;base64"}}]`,
	)

	scan := ScanVideo([]ChatMessage{{Content: content}})
	if scan.Parts != 1 || scan.DurationKnown {
		t.Errorf("scan = %+v", scan)
	}
}

func TestVideoURLOfStringForm(t *testing.T) {
	p := &videoPart{
		Type:     covVideoURLType,
		VideoURL: json.RawMessage(`"data:video/mp4;base64,AAAA"`),
	}

	url, ok := videoURLOf(p)
	if !ok || url != "data:video/mp4;base64,AAAA" {
		t.Errorf("url = %q ok = %v", url, ok)
	}

	// Не video_url.
	p = &videoPart{Type: "image_url", VideoURL: json.RawMessage(`"x"`)}
	if _, ok := videoURLOf(p); ok {
		t.Error("image_url не должен приниматься")
	}

	// Пустой video_url.
	p = &videoPart{Type: covVideoURLType}
	if _, ok := videoURLOf(p); ok {
		t.Error("пустой video_url не должен приниматься")
	}

	// Число вместо строки/объекта.
	p = &videoPart{Type: covVideoURLType, VideoURL: json.RawMessage("42")}
	if _, ok := videoURLOf(p); ok {
		t.Error("число не должно приниматься")
	}
}

func TestDataURLPayloadNoComma(t *testing.T) {
	if _, err := dataURLPayload("data:video/mp4;base64"); err == nil {
		t.Error("ошибка без запятой не возвращена")
	}
}

func TestAtomHeaderBranches(t *testing.T) {
	// Хвост короче заголовка.
	if _, _, ok := atomHeader([]byte{1, 2}, 0); ok {
		t.Error("короткий буфер принят")
	}
}

func TestAtomHeader64BitAndOpenEnded(t *testing.T) {
	// 64-bit размер (size==1).
	b := make([]byte, 0, 20)
	b = append(b, 0, 0, 0, 1)
	b = append(b, []byte("abcd")...)

	buf8 := make([]byte, 8)
	binary.BigEndian.PutUint64(buf8, 20)

	b = append(b, buf8...)
	b = append(b, make([]byte, 4)...) // тело: 20 = 16 + 4

	size, hdr, ok := atomHeader(b, 0)
	if !ok || hdr != 16 || size != 20 {
		t.Errorf("64-bit: size=%d hdr=%d ok=%v", size, hdr, ok)
	}

	// Обрезанный 64-bit заголовок.
	if _, _, ok := atomHeader([]byte{0, 0, 0, 1, 'a', 'b', 'c', 'd'}, 0); ok {
		t.Error("обрезанный 64-bit принят")
	}

	// size==0 — атом до конца файла.
	b = append([]byte{0, 0, 0, 0}, []byte("mdat")...)
	b = append(b, make([]byte, 4)...)

	size, hdr, ok = atomHeader(b, 0)
	if !ok || hdr != 8 || size != len(b) {
		t.Errorf("size==0: size=%d hdr=%d ok=%v", size, hdr, ok)
	}

	// size меньше заголовка.
	if _, _, ok := atomHeader(
		[]byte{0, 0, 0, 4, 'a', 'b', 'c', 'd'}, 0,
	); ok {
		t.Error("size < hdr принят")
	}

	// Атом выходит за конец буфера.
	b = append([]byte{0, 0, 0, 100}, []byte("abcd")...)
	b = append(b, 1, 2)

	if _, _, ok := atomHeader(b, 0); ok {
		t.Error("атом за пределами буфера принят")
	}
}

func TestParseMVHDBranches(t *testing.T) {
	// Короче 4 байт.
	if _, ok := parseMVHD([]byte{0, 0}); ok {
		t.Error("короткий mvhd принят")
	}

	// v0 короче 20 байт.
	v0 := append([]byte{0}, make([]byte, 10)...)
	if _, ok := parseMVHD(v0); ok {
		t.Error("короткий v0 принят")
	}

	// v1 короче 32 байт.
	v1 := append([]byte{1}, make([]byte, 20)...)
	if _, ok := parseMVHD(v1); ok {
		t.Error("короткий v1 принят")
	}

	// Неизвестная версия.
	v2 := append([]byte{2}, make([]byte, 40)...)
	if _, ok := parseMVHD(v2); ok {
		t.Error("v2 принят")
	}

	// timescale == 0.
	zero := make([]byte, 20)
	if _, ok := parseMVHD(zero); ok {
		t.Error("timescale=0 принят")
	}

	// duration == 0.
	b := make([]byte, 20)
	binary.BigEndian.PutUint32(b[12:16], 600)

	if _, ok := parseMVHD(b); ok {
		t.Error("duration=0 принят")
	}

	// Длительность больше суток.
	big := make([]byte, 20)
	binary.BigEndian.PutUint32(big[12:16], 1)
	binary.BigEndian.PutUint32(big[16:20], 0xFFFFFFFF)

	if _, ok := parseMVHD(big); ok {
		t.Error("слишком длинный mvhd принят")
	}

	// Валидный v0.
	ok0 := make([]byte, 20)
	binary.BigEndian.PutUint32(ok0[12:16], 600)
	binary.BigEndian.PutUint32(ok0[16:20], 1200)

	secs, ok := parseMVHD(ok0)
	if !ok || secs != 2.0 {
		t.Errorf("secs=%v ok=%v", secs, ok)
	}
}

func TestFindMVHDBranches(t *testing.T) {
	// moov без mvhd.
	if _, ok := findMVHD(mp4Atom("udta", []byte("x"))); ok {
		t.Error("moov без mvhd принят")
	}

	// Мусор вместо атомов.
	if _, ok := findMVHD([]byte{0xFF}); ok {
		t.Error("мусорный moov принят")
	}

	// Чужой атом перед mvhd (пропуск по size).
	body := append(
		mp4Atom("udta", []byte("x")),
		mvhdV0(600, 1200)...,
	)

	secs, ok := findMVHD(body)
	if !ok || secs != 2.0 {
		t.Errorf("secs=%v ok=%v", secs, ok)
	}
}

func TestParseMP4DurationNoMoov(t *testing.T) {
	if _, ok := parseMP4Duration(mp4Atom("ftyp", []byte("isom"))); ok {
		t.Error("MP4 без moov принят")
	}
}

// ---- video.go: WebM/EBML ----

// webmWithInfoBody собирает WebM: EBML header + Segment(unknown
// size){Info{infoBody}}.
func webmWithInfoBody(t *testing.T, infoBody []byte) []byte {
	t.Helper()

	out := make([]byte, 0, 128)
	out = append(out, 0x1A, 0x45, 0xDF, 0xA3)

	hdrBody := append([]byte{0x42, 0x82, 0x84}, []byte("webm")...)
	out = append(out, ebmlVINT(uint64(len(hdrBody)), 1)...)
	out = append(out, hdrBody...)

	out = append(out, 0x18, 0x53, 0x80, 0x67)
	out = append(out, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)

	info := append([]byte{0x15, 0x49, 0xA9, 0x66},
		ebmlVINT(uint64(len(infoBody)), 1)...)
	out = append(out, info...)
	out = append(out, infoBody...)

	return out
}

// durationElem — EBML-элемент Duration (0x4489) с float64-телом.
func durationElem(value float64) []byte {
	body := make([]byte, 8)
	binary.BigEndian.PutUint64(body, math.Float64bits(value))

	return append([]byte{0x44, 0x89, 0x88}, body...)
}

func TestParseWebMDurationErrorBranches(t *testing.T) {
	ebmlMagic := []byte{0x1A, 0x45, 0xDF, 0xA3}

	// Первый элемент — не EBML header.
	notHeader := append(append([]byte{}, ebmlMagic...),
		0x18, 0x53, 0x80, 0x67,
		0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)

	if _, ok := parseWebMDuration(notHeader); ok {
		t.Error("отсутствующий header принят")
	}

	// Header есть, Segment не найден (буфер обрывается).
	hdrBody := append([]byte{0x42, 0x82, 0x84}, []byte("webm")...)

	headerOnly := append(append([]byte{}, ebmlMagic...),
		ebmlVINT(uint64(len(hdrBody)), 1)...)
	headerOnly = append(headerOnly, hdrBody...)

	if _, ok := parseWebMDuration(headerOnly); ok {
		t.Error("отсутствующий Segment принят")
	}

	// Элемент с неизвестным размером перед Segment.
	unknownSize := append(append([]byte{}, headerOnly...),
		0x2A, 0xD7, 0xB1, 0xFF)

	if _, ok := parseWebMDuration(unknownSize); ok {
		t.Error("unknown-size элемент до Segment принят")
	}
}

func TestParseWebMInfoErrorBranches(t *testing.T) {
	// Info без Duration (только TimecodeScale).
	tcBody := make([]byte, 8)
	binary.BigEndian.PutUint64(tcBody, uint64(1000000))
	noDuration := webmWithInfoBody(t,
		append([]byte{0x2A, 0xD7, 0xB1, 0x88}, tcBody...))

	if _, ok := parseWebMDuration(noDuration); ok {
		t.Error("Info без Duration принят")
	}

	// Duration размером не 8 байт.
	badSize := webmWithInfoBody(t,
		append([]byte{0x44, 0x89, 0x84}, 1, 2, 3, 4))

	if _, ok := parseWebMDuration(badSize); ok {
		t.Error("Duration != 8 байт принят")
	}

	// Обрезанный элемент внутри Info (id без size).
	truncated := webmWithInfoBody(t, []byte{0x44, 0x89})

	if _, ok := parseWebMDuration(truncated); ok {
		t.Error("обрезанный элемент принят")
	}

	// Элемент с первым битом 0 (невалидный VINT id).
	zeroID := webmWithInfoBody(t, []byte{0x00, 0x01})

	if _, ok := parseWebMDuration(zeroID); ok {
		t.Error("VINT id = 0 принят")
	}
}

func TestParseWebMInfoNoInfoElement(t *testing.T) {
	// В Segment не Info, а Duration: findWebMInfo вернёт false.
	out := make([]byte, 0, 128)
	out = append(out, 0x1A, 0x45, 0xDF, 0xA3)

	hdrBody := append([]byte{0x42, 0x82, 0x84}, []byte("webm")...)
	out = append(out, ebmlVINT(uint64(len(hdrBody)), 1)...)
	out = append(out, hdrBody...)

	out = append(out, 0x18, 0x53, 0x80, 0x67)
	out = append(out, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)
	out = append(out, durationElem(12)...)

	if _, ok := parseWebMDuration(out); ok {
		t.Error("Segment без Info принят")
	}
}

func TestParseWebMDurationNanosecondFallback(t *testing.T) {
	// 1e8 в units TimecodeScale (1 мс) даёт 1e5 с — неправдоподобно;
	// как наносекунды — 0.1 с.
	b := webmWithInfoBody(t, durationElem(1e8))

	secs, ok := parseWebMDuration(b)
	if !ok || secs <= 0 || secs > 1 {
		t.Errorf("ns fallback: secs=%v ok=%v", secs, ok)
	}
}

func TestReadEBMLUnsignedBranches(t *testing.T) {
	if _, ok := readEBMLUnsigned(nil); ok {
		t.Error("пустой срез принят")
	}

	if _, ok := readEBMLUnsigned(make([]byte, 9)); ok {
		t.Error("срез > 8 байт принят")
	}

	v, ok := readEBMLUnsigned([]byte{0x01})
	if !ok || v != 1 {
		t.Errorf("v=%d ok=%v", v, ok)
	}
}

func TestReadEBMLVINTErrorBranches(t *testing.T) {
	b := []byte{0x44, 0x89}

	// pos за пределами среза.
	if _, _, _, ok := readEBMLVINT(b, 2, true); ok {
		t.Error("pos за пределами принят")
	}

	// Первый бит 0 — невалидный VINT.
	if _, _, _, ok := readEBMLVINT([]byte{0x00}, 0, true); ok {
		t.Error("VINT 0 принят")
	}

	// Обрезанный мног побайтовый VINT.
	if _, _, _, ok := readEBMLVINT([]byte{0x44}, 0, true); ok {
		t.Error("обрезанный VINT принят")
	}
}

func TestEBMLElementBoundedErrorBranches(t *testing.T) {
	// pos >= end.
	if _, _, _, ok := ebmlElementBounded([]byte{0x44, 0x89}, 1, 1); ok {
		t.Error("pos >= end принят")
	}

	// Размер выходит за границу диапазона.
	b := []byte{0x44, 0x89, 0x85, 1, 2}

	if _, _, _, ok := ebmlElementBounded(b, 0, 4); ok {
		t.Error("size за границей принят")
	}
}
