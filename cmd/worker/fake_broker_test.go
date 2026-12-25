package main

import (
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
)

// fakeBroker — минималистичный broker, говорящий на подмножестве
// протокола Kafka (только для юнит-тестов cmd-пакетов):
//
//   - ApiVersions (v3): объявленные API имеют диапазон 0..0 —
//     sarama использует именно версию 0 (non-flexible);
//   - Metadata / FindCoordinator / JoinGroup / SyncGroup /
//     Heartbeat / OffsetFetch / ListOffsets / Fetch /
//     OffsetCommit / InitProducerId / DescribeConfigs;
//   - прочее — ответ с кодом ошибки ErrUnsupportedVersion.
//
// Consumer group не получает сообщений (пустые Fetch), но
// проходит join/sync и не падает — этого достаточно, чтобы
// main() отработал end-to-end до сигнала остановки.
type fakeBroker struct {
	t    *testing.T
	ln   net.Listener
	port int32

	wg sync.WaitGroup
}

func newFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	fb := &fakeBroker{t: t, ln: ln}

	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split addr: %v", err)
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}

	fb.port = int32(port)

	fb.wg.Add(1)

	go fb.serve()

	t.Cleanup(fb.Close)

	return fb
}

// Addr возвращает bootstrap-адрес broker'а.
func (f *fakeBroker) Addr() string {
	return f.ln.Addr().String()
}

// Close останавливает accept-loop.
func (f *fakeBroker) Close() {
	_ = f.ln.Close()
	f.wg.Wait()
}

func (f *fakeBroker) serve() {
	defer f.wg.Done()

	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return // listener закрыт — тест завершается
		}

		f.wg.Add(1)

		go func() {
			defer f.wg.Done()

			f.handleConn(conn)
		}()
	}
}

func (f *fakeBroker) handleConn(conn net.Conn) {
	defer conn.Close()

	for {
		var sizeBuf [4]byte

		if _, err := io.ReadFull(conn, sizeBuf[:]); err != nil {
			return
		}

		size := binary.BigEndian.Uint32(sizeBuf[:])
		if size == 0 || size > 64<<20 {
			return
		}

		body := make([]byte, size)

		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}

		if len(body) < 8 {
			return
		}

		apiKey := binary.BigEndian.Uint16(body[0:2]) //nolint:gosec
		corrID := binary.BigEndian.Uint32(body[4:8])

		resp := f.respond(apiKey, body)

		frame := make([]byte, 4+len(resp))

		binary.BigEndian.PutUint32(frame[0:4], corrID)
		copy(frame[4:], resp)

		var lenBuf [4]byte

		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(frame)))

		if _, err := conn.Write(append(lenBuf[:], frame...)); err != nil {
			return
		}
	}
}

// Имена топиков проекта (для fake broker'а).
const (
	topicRequests  = "llm.requests"
	topicEvents    = "llm.events"
	topicCompleted = "llm.completed"
	topicFailed    = "llm.failed"
	topicDLQ       = "llm.dlq"
)

// fakeTopics — топики проекта gateway, используемые в ответах
// Metadata и ListOffsets.
var fakeTopics = []string{
	topicRequests,
	topicEvents,
	topicCompleted,
	topicFailed,
	topicDLQ,
}

// fakeApiKeys — API, которые broker обслуживает в версии 0
// (non-flexible): объявленный диапазон 0..0 заставляет sarama
// использовать именно v0. ApiVersions (18) не объявляем —
// sarama шлёт v3 и получает flexible-ответ.
var fakeApiKeys = []int16{
	1,  // Fetch
	2,  // ListOffsets
	3,  // Metadata
	8,  // OffsetCommit
	9,  // OffsetFetch
	10, // FindCoordinator
	11, // JoinGroup
	12, // Heartbeat
	14, // SyncGroup
	22, // InitProducerId
	32, // DescribeConfigs
}

// respond собирает тело ответа по api key (версия 0, кроме
// ApiVersions — v3 flexible). Неизвестные API получают код
// ошибки ErrUnsupportedVersion (35).
func (f *fakeBroker) respond(apiKey uint16, req []byte) []byte {
	b := &byteBuffer{}

	handler, ok := fakeResponders[apiKey]
	if !ok {
		b.i16(35)

		return b.Bytes()
	}

	handler(f, b, req)

	return b.Bytes()
}

// fakeResponders — обработчики ответов по api key.
var fakeResponders = map[uint16]func(*fakeBroker, *byteBuffer, []byte){
	18: (*fakeBroker).respondApiVersions,
	3:  (*fakeBroker).writeMetadata,
	10: (*fakeBroker).respondFindCoordinator,
	11: (*fakeBroker).respondJoinGroup,
	14: (*fakeBroker).respondSyncGroup,
	9:  (*fakeBroker).respondEmptyI32,
	2:  (*fakeBroker).writeListOffsets,
	1:  (*fakeBroker).respondEmptyI32,
	12: (*fakeBroker).respondEmptyI16,
	8:  (*fakeBroker).respondEmptyI32,
	32: (*fakeBroker).respondDescribeConfigs,
	22: (*fakeBroker).respondInitProducerId,
}

// respondApiVersions — v3 flexible:ranges 0..0 по fakeApiKeys.
func (f *fakeBroker) respondApiVersions(b *byteBuffer, _ []byte) {
	b.i16(0) // error code
	b.uvarint(uint64(len(fakeApiKeys)) + 1)

	for _, key := range fakeApiKeys {
		b.i16(key)
		b.i16(0)     // min version
		b.i16(0)     // max version
		b.uvarint(0) // tagged fields (flexible)
	}

	b.i32(0)     // throttle time (v1+)
	b.uvarint(0) // tagged fields (v3+)
}

// respondFindCoordinator — координатор = сам broker.
func (f *fakeBroker) respondFindCoordinator(b *byteBuffer, _ []byte) {
	b.i16(0) // error code

	f.writeBroker(b)
}

// respondJoinGroup — одна членская группа из одного участника.
func (f *fakeBroker) respondJoinGroup(b *byteBuffer, _ []byte) {
	b.i16(0) // error code
	b.i32(1) // generation id
	b.str("roundrobin")
	b.str("fake-member") // leader id
	b.str("fake-member") // member id
	b.i32(1)             // members count
	b.str("fake-member")
	b.i32(0) // member metadata (пусто)
}

// respondSyncGroup — эхо assignment из запроса.
func (f *fakeBroker) respondSyncGroup(b *byteBuffer, req []byte) {
	b.i16(0)

	assignment := syncGroupAssignment(req)

	b.i32(int32(len(assignment)))
	b.raw(assignment)
}

func (f *fakeBroker) respondEmptyI32(b *byteBuffer, _ []byte) {
	b.i32(0)
}

func (f *fakeBroker) respondEmptyI16(b *byteBuffer, _ []byte) {
	b.i16(0)
}

// respondDescribeConfigs — нет resources: configs считаются
// отсутствующими, топик пропускается.
func (f *fakeBroker) respondDescribeConfigs(b *byteBuffer, _ []byte) {
	b.i16(0) // error code
	b.i32(0) // resources count
}

// respondInitProducerId — стабильный producer id.
func (f *fakeBroker) respondInitProducerId(b *byteBuffer, _ []byte) {
	b.i32(0) // throttle time
	b.i16(0) // error code
	b.i64(1) // producer id
	b.i16(0) // producer epoch
}

// writeMetadata — brokers + топики gateway по 1 partition.
func (f *fakeBroker) writeMetadata(b *byteBuffer, _ []byte) {
	b.i32(1) // brokers count

	f.writeBroker(b)

	b.i32(int32(len(fakeTopics)))

	for _, topic := range fakeTopics {
		b.i16(0) // error code
		b.str(topic)
		b.i32(1) // partitions count
		b.i16(0) // partition error code
		b.i32(0) // partition id
		b.i32(1) // leader

		b.i32(1) // replicas count
		b.i32(1)

		b.i32(1) // isr count
		b.i32(1)
	}
}

func (f *fakeBroker) writeBroker(b *byteBuffer) {
	b.i32(1) // node id
	b.str("127.0.0.1")
	b.i32(f.port)
}

func (f *fakeBroker) writeListOffsets(b *byteBuffer, _ []byte) {
	b.i32(int32(len(fakeTopics)))

	for _, topic := range fakeTopics {
		b.str(topic)
		b.i32(1) // partitions count
		b.i32(0) // partition id
		b.i16(0) // error code
		b.i32(1) // offsets count
		b.i64(0) // offset
	}
}

// syncGroupAssignment вырезает секцию assignments из тела
// запроса SyncGroup v0 (для эха в ответе).
func syncGroupAssignment(req []byte) []byte {
	// offset: header(8) + client id (i16 + bytes).
	off := 8

	clientLen := int(binary.BigEndian.Uint16(req[off : off+2])) //nolint:gosec
	off += 2 + clientLen

	skipString := func() {
		n := int(binary.BigEndian.Uint16(req[off : off+2])) //nolint:gosec
		off += 2 + n
	}

	// groupId, generationId(i32), memberId, groupProtocol.
	skipString()

	off += 4

	skipString()
	skipString()

	if off > len(req) {
		return nil
	}

	return req[off:]
}

// byteBuffer — сборщик ответов с примитивами протокола Kafka.
type byteBuffer struct {
	buf []byte
}

func (b *byteBuffer) Bytes() []byte { return b.buf }

func (b *byteBuffer) raw(p []byte) { b.buf = append(b.buf, p...) }

func (b *byteBuffer) i16(v int16) {
	var tmp [2]byte

	binary.BigEndian.PutUint16(tmp[:], uint16(v))
	b.raw(tmp[:])
}

func (b *byteBuffer) i32(v int32) {
	var tmp [4]byte

	binary.BigEndian.PutUint32(tmp[:], uint32(v))
	b.raw(tmp[:])
}

func (b *byteBuffer) i64(v int64) {
	var tmp [8]byte

	binary.BigEndian.PutUint64(tmp[:], uint64(v))
	b.raw(tmp[:])
}

func (b *byteBuffer) uvarint(v uint64) {
	for v >= 0x80 {
		b.buf = append(b.buf, byte(v)|0x80)
		v >>= 7
	}

	b.buf = append(b.buf, byte(v))
}

func (b *byteBuffer) str(s string) {
	b.i16(int16(len(s))) //nolint:gosec
	b.raw([]byte(s))
}
