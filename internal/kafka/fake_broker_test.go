// SPDX-License-Identifier: Apache-2.0

package kafka

// fake_broker_test.go — минималистичный stateful Kafka-брокер для
// юнит-тестов без внешних зависимостей: говорит на уровне протокола,
// который sarama использует при cfg.Version = V2_4_0_0 (API-версии
// объявляются в ApiVersions-ответе, поэтому sarama сам ограничивает
// версии теми, что здесь реализованы).
//
// Реализованы: ApiVersions, Metadata, Produce, Fetch, ListOffsets,
// OffsetFetch, OffsetCommit, FindCoordinator, JoinGroup, SyncGroup,
// Heartbeat, LeaveGroup, CreateTopics, DescribeConfigs, AlterConfigs,
// InitProducerID. Records не парсятся из Produce-запросов — тесты
// сеют записи напрямую через addRecord.

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// castagnoliTable — таблица CRC-32C для record batch.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// fakeRec — одна запись в локе fake-брокера.
type fakeRec struct {
	key   string
	value string
}

// fakeTopicState — состояние одного топика.
type fakeTopicState struct {
	partitions int32
	records    map[int32][]fakeRec
	configs    map[string]string
}

func (t *fakeTopicState) nextOffset(p int32) int64 {
	return int64(len(t.records[p]))
}

// fakeGroupState — состояние consumer group.
type fakeGroupState struct {
	generation int32
	members    map[string][]byte // memberID -> metadata bytes
}

// fakeBroker — stateful Kafka-брокер (один broker id=1).
type fakeBroker struct {
	listener net.Listener
	t        *testing.T

	mu           sync.Mutex
	topics       map[string]*fakeTopicState
	groups       map[string]*fakeGroupState
	committedMap map[string]map[string]map[int32]int64
	nextJoin     int
	reqLog       []string

	// Кнопки для тестирования веток ошибок.
	failCreateTopics bool
	createErrCode    sarama.KError
	describeErrCode  sarama.KError
	alterErrCode     sarama.KError
	listOffsetsErr   sarama.KError
	produceErrCode   sarama.KError
	produceDelay     time.Duration
	fetchEmptyDelay  time.Duration
	fetchDelay       time.Duration
	joinErrCode      sarama.KError

	// apiHandlers — диспетчер: API key -> обработчик тела запроса.
	apiHandlers map[int16]func(*wireIn) []byte

	closeOnce sync.Once
	closed    chan struct{}
	connWG    sync.WaitGroup
}

// newFakeBroker поднимает fake-брокер на случайном port'у;
// Cleanup закрывает все соединения.
func newFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake broker listen: %v", err)
	}

	b := &fakeBroker{
		listener:        ln,
		t:               t,
		topics:          map[string]*fakeTopicState{},
		groups:          map[string]*fakeGroupState{},
		committedMap:    map[string]map[string]map[int32]int64{},
		fetchEmptyDelay: 25 * time.Millisecond,
		closed:          make(chan struct{}),
	}

	b.apiHandlers = map[int16]func(*wireIn) []byte{
		apiKeyFakeApiVersions:     b.bodyApiVersions,
		apiKeyFakeMetadata:        b.bodyMetadata,
		apiKeyFakeProduce:         b.bodyProduce,
		apiKeyFakeFetch:           b.bodyFetch,
		apiKeyFakeListOffsets:     b.bodyListOffsets,
		apiKeyFakeOffsetFetch:     b.bodyOffsetFetch,
		apiKeyFakeOffsetCommit:    b.bodyOffsetCommit,
		apiKeyFakeFindCoordinator: b.bodyFindCoordinator,
		apiKeyFakeJoinGroup:       b.bodyJoinGroup,
		apiKeyFakeSyncGroup:       b.bodySyncGroup,
		apiKeyFakeHeartbeat:       b.bodyHeartbeat,
		apiKeyFakeLeaveGroup:      b.bodyLeaveGroup,
		apiKeyFakeCreateTopics:    b.bodyCreateTopics,
		apiKeyFakeDescribeConfigs: b.bodyDescribeConfigs,
		apiKeyFakeAlterConfigs:    b.bodyAlterConfigs,
		apiKeyFakeInitProducerID:  b.bodyInitProducerID,
	}

	b.connWG.Add(1)

	go b.acceptLoop()

	t.Cleanup(b.Close)

	return b
}

// Addr возвращает адрес брокера в формате sarama bootstrap.
func (b *fakeBroker) Addr() string {
	return b.listener.Addr().String()
}

// Brokers возвращает bootstrap-список для sarama.
func (b *fakeBroker) Brokers() []string {
	return []string{b.Addr()}
}

// Close закрывает listener и все соединения.
func (b *fakeBroker) Close() {
	b.closeOnce.Do(func() {
		_ = b.listener.Close()
		close(b.closed)
		b.connWG.Wait()
	})
}

func (b *fakeBroker) acceptLoop() {
	defer b.connWG.Done()

	for {
		conn, err := b.listener.Accept()
		if err != nil {
			return // listener закрыт
		}

		b.connWG.Add(1)

		go func() {
			defer b.connWG.Done()

			b.serveConn(conn)
		}()
	}
}

func (b *fakeBroker) serveConn(conn net.Conn) {
	defer conn.Close()

	for {
		var lenBuf [4]byte

		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return
		}

		size := binary.BigEndian.Uint32(lenBuf[:])
		if size < 8 || size > 32*1024*1024 {
			return
		}

		body := make([]byte, size)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}

		resp, ok := b.handle(body)
		if !ok {
			// Неизвестный API: ответа нет, sarama получит таймаут.
			continue
		}

		if _, err := conn.Write(resp); err != nil {
			return
		}
	}
}

// handle разбирает один запрос и строит ответ; ok=false — API не
// поддерживается.
func (b *fakeBroker) handle(req []byte) (resp []byte, ok bool) {
	r := &wireIn{b: req}

	apiKey, _ := r.i16()
	version, _ := r.i16()
	corrID, _ := r.i32()

	b.mu.Lock()
	b.reqLog = append(b.reqLog, fmt.Sprintf("%d:%d", apiKey, version))
	b.mu.Unlock()

	if logging := os.Getenv("FAKE_BROKER_LOG"); logging != "" {
		b.t.Logf("fake broker <- api %d v%d", apiKey, version)
	}

	hv := requestHeaderVersion(apiKey, version)

	if hv >= 1 {
		_ = r.str() // client id
	}

	if hv >= 2 {
		_, _ = r.uvarint() // header tagged fields
	}

	respHV := responseHeaderVersion(apiKey, version)

	handler, supported := b.apiHandlers[apiKey]
	if !supported {
		b.t.Logf("fake broker: unsupported api key %d v%d", apiKey, version)

		return nil, false
	}

	body := handler(r)

	if os.Getenv("FAKE_BROKER_HEX") != "" && apiKey == apiKeyFakeFetch {
		b.t.Logf("FETCH body len=%d hex=%s", len(body), hex.EncodeToString(body))
	}

	out := &wireOut{}

	out.i32(int32(4 + hvBytes(respHV) + len(body)))
	out.i32(corrID)

	if respHV >= 1 {
		out.uvarint(0) // tagged fields
	}

	out.raw(body)

	return out.b, true
}

// hvBytes — размер tagged-field байта response header (1 или 0).
func hvBytes(respHV int16) int {
	if respHV >= 1 {
		return 1
	}

	return 0
}

// fakeRequestHeaderVersions — версии request header v2 по API
// (клиентский max для V2_4_0_0); остальные API используют v1.
var fakeRequestHeaderVersions = map[int16]int16{
	apiKeyFakeApiVersions:     2,
	apiKeyFakeMetadata:        2,
	apiKeyFakeOffsetFetch:     2,
	apiKeyFakeOffsetCommit:    2,
	apiKeyFakeFindCoordinator: 2,
	apiKeyFakeJoinGroup:       2,
	apiKeyFakeHeartbeat:       2,
	apiKeyFakeLeaveGroup:      2,
	apiKeyFakeSyncGroup:       2,
	apiKeyFakeCreateTopics:    2,
	apiKeyFakeInitProducerID:  2,
}

// requestHeaderVersion — версия request header по API (клиентский
// max для V2_4_0_0).
func requestHeaderVersion(apiKey, version int16) int16 {
	if hv, ok := fakeRequestHeaderVersions[apiKey]; ok {
		return hv
	}

	return 1
}

// responseHeaderVersion — версия response header по API.
func responseHeaderVersion(apiKey, version int16) int16 {
	switch apiKey {
	case apiKeyFakeApiVersions:
		return 0 // KIP-511: всегда v0 header
	case apiKeyFakeProduce:
		return 0
	case apiKeyFakeListOffsets:
		return 0
	case apiKeyFakeFetch:
		return 0
	case apiKeyFakeDescribeConfigs:
		return 0
	case apiKeyFakeAlterConfigs:
		return 0
	}

	return 1
}

// --- API keys (значения совпадают с протоколом Kafka) ---

const (
	apiKeyFakeProduce         = 0
	apiKeyFakeFetch           = 1
	apiKeyFakeListOffsets     = 2
	apiKeyFakeMetadata        = 3
	apiKeyFakeOffsetCommit    = 8
	apiKeyFakeOffsetFetch     = 9
	apiKeyFakeFindCoordinator = 10
	apiKeyFakeJoinGroup       = 11
	apiKeyFakeHeartbeat       = 12
	apiKeyFakeLeaveGroup      = 13
	apiKeyFakeSyncGroup       = 14
	apiKeyFakeApiVersions     = 18
	apiKeyFakeCreateTopics    = 19
	apiKeyFakeInitProducerID  = 22
	apiKeyFakeDescribeConfigs = 32
	apiKeyFakeAlterConfigs    = 33
)

// --- wire reader ---

type wireIn struct {
	b   []byte
	off int
}

func (w *wireIn) remaining() int { return len(w.b) - w.off }

func (w *wireIn) bool() bool {
	if w.remaining() < 1 {
		return false
	}

	v := w.b[w.off] != 0
	w.off++

	return v
}

func (w *wireIn) i8() (int8, error) {
	if w.remaining() < 1 {
		return 0, io.ErrUnexpectedEOF
	}

	v := int8(w.b[w.off])
	w.off++

	return v, nil
}

func (w *wireIn) i16() (int16, error) {
	if w.remaining() < 2 {
		return 0, io.ErrUnexpectedEOF
	}

	v := int16(binary.BigEndian.Uint16(w.b[w.off:]))
	w.off += 2

	return v, nil
}

func (w *wireIn) i32() (int32, error) {
	if w.remaining() < 4 {
		return 0, io.ErrUnexpectedEOF
	}

	v := int32(binary.BigEndian.Uint32(w.b[w.off:]))
	w.off += 4

	return v, nil
}

func (w *wireIn) i64() (int64, error) {
	if w.remaining() < 8 {
		return 0, io.ErrUnexpectedEOF
	}

	v := int64(binary.BigEndian.Uint64(w.b[w.off:]))
	w.off += 8

	return v, nil
}

func (w *wireIn) uvarint() (uint64, error) {
	var x uint64

	var shift uint

	for {
		if w.remaining() < 1 {
			return 0, io.ErrUnexpectedEOF
		}

		c := w.b[w.off]
		w.off++
		x |= uint64(c&0x7f) << shift

		if c&0x80 == 0 {
			return x, nil
		}

		shift += 7
	}
}

func (w *wireIn) varint() (int64, error) {
	// zigzag, как binary.Varint
	var x uint64

	var shift uint

	for {
		if w.remaining() < 1 {
			return 0, io.ErrUnexpectedEOF
		}

		c := w.b[w.off]
		w.off++
		x |= uint64(c&0x7f) << shift

		if c&0x80 == 0 {
			break
		}

		shift += 7
	}

	n := int64(x >> 1)
	if x&1 == 1 {
		n = ^n
	}

	return n, nil
}

func (w *wireIn) skip(n int) {
	if n > w.remaining() {
		n = w.remaining()
	}

	w.off += n
}

// str — non-flexible string (int16 длина).
func (w *wireIn) str() string {
	n, err := w.i16()
	if err != nil || n < 0 {
		return ""
	}

	s := string(w.b[w.off : w.off+int(n)])
	w.off += int(n)

	return s
}

// nullableStr — non-flexible nullable string.
func (w *wireIn) nullableStr() (string, bool) {
	n, err := w.i16()
	if err != nil {
		return "", false
	}

	if n < 0 {
		return "", false
	}

	s := string(w.b[w.off : w.off+int(n)])
	w.off += int(n)

	return s, true
}

// cStr — flexible (compact) string; 0 = null.
func (w *wireIn) cStr() string {
	n, err := w.uvarint()
	if err != nil || n == 0 {
		return ""
	}

	s := string(w.b[w.off : w.off+int(n-1)])
	w.off += int(n - 1)

	return s
}

// cNullableStr — flexible nullable string.
func (w *wireIn) cNullableStr() (string, bool) {
	n, err := w.uvarint()
	if err != nil || n == 0 {
		return "", false
	}

	s := string(w.b[w.off : w.off+int(n-1)])
	w.off += int(n - 1)

	return s, true
}

// cBytes — flexible bytes; 0 = null.
func (w *wireIn) cBytes() []byte {
	n, err := w.uvarint()
	if err != nil || n == 0 {
		return nil
	}

	v := w.b[w.off : w.off+int(n-1)]
	w.off += int(n - 1)

	return v
}

// arrLen — non-flexible array length (int32; -1 = null).
func (w *wireIn) arrLen() int {
	n, err := w.i32()
	if err != nil || n < 0 {
		return -1
	}

	return int(n)
}

// cArrLen — flexible array length (uvarint N+1; 0 = null).
func (w *wireIn) cArrLen() int {
	n, err := w.uvarint()
	if err != nil || n == 0 {
		return -1
	}

	return int(n - 1)
}

// --- wire writer ---

type wireOut struct {
	b []byte
}

func (o *wireOut) raw(p []byte) { o.b = append(o.b, p...) }

func (o *wireOut) i8(v int8)   { o.b = append(o.b, byte(v)) }
func (o *wireOut) i16(v int16) { o.b = binary.BigEndian.AppendUint16(o.b, uint16(v)) }
func (o *wireOut) i32(v int32) { o.b = binary.BigEndian.AppendUint32(o.b, uint32(v)) }
func (o *wireOut) i64(v int64) { o.b = binary.BigEndian.AppendUint64(o.b, uint64(v)) }
func (o *wireOut) bool(v bool) {
	if v {
		o.b = append(o.b, 1)
	} else {
		o.b = append(o.b, 0)
	}
}

func (o *wireOut) uvarint(v uint64) {
	var buf [binary.MaxVarintLen64]byte

	n := binary.PutUvarint(buf[:], v)
	o.b = append(o.b, buf[:n]...)
}

func (o *wireOut) varint(v int64) {
	var buf [binary.MaxVarintLen64]byte

	n := binary.PutVarint(buf[:], v)
	o.b = append(o.b, buf[:n]...)
}

func (o *wireOut) str(s string) {
	o.i16(int16(len(s)))
	o.b = append(o.b, s...)
}

func (o *wireOut) nullableStr(s string, ok bool) {
	if !ok {
		o.i16(-1)

		return
	}

	o.str(s)
}

func (o *wireOut) cStr(s string) {
	o.uvarint(uint64(len(s)) + 1)
	o.b = append(o.b, s...)
}

func (o *wireOut) cNullableStr(s string, ok bool) {
	if !ok {
		o.uvarint(0)

		return
	}

	o.cStr(s)
}

func (o *wireOut) cBytes(v []byte) {
	if v == nil {
		o.uvarint(0)

		return
	}

	o.uvarint(uint64(len(v)) + 1)
	o.b = append(o.b, v...)
}

func (o *wireOut) arrLen(n int)  { o.i32(int32(n)) }
func (o *wireOut) cArrLen(n int) { o.uvarint(uint64(n) + 1) }
func (o *wireOut) nullArrLen()   { o.i32(-1) }
func (o *wireOut) nullCArrLen()  { o.uvarint(0) }
func (o *wireOut) varintBytes(v []byte) {
	if v == nil {
		o.varint(-1)

		return
	}

	o.varint(int64(len(v)))
	o.b = append(o.b, v...)
}

// --- state helpers (для тестов) ---

// ensureTopic создаёт топик с указанным числом partitions.
func (b *fakeBroker) ensureTopic(name string, partitions int32) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, ok := b.topics[name]; ok {
		return
	}

	b.topics[name] = &fakeTopicState{
		partitions: partitions,
		records:    map[int32][]fakeRec{},
		configs:    map[string]string{},
	}
}

// addRecord добавляет запись в partition 0 топика; возвращает offset.
func (b *fakeBroker) addRecord(topic, key, value string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	tp := b.topics[topic]
	if tp == nil {
		return -1
	}

	off := int64(len(tp.records[0]))
	tp.records[0] = append(tp.records[0], fakeRec{key: key, value: value})

	return off
}

// setTopicConfig задаёт config топика.
func (b *fakeBroker) setTopicConfig(topic, key, value string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if tp := b.topics[topic]; tp != nil {
		tp.configs[key] = value
	}
}

// seedCommitted заранее коммитит offset для группы.
func (b *fakeBroker) seedCommitted(group, topic string, partition int32, offset int64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	g := b.groups[group]
	if g == nil {
		g = &fakeGroupState{generation: 1, members: map[string][]byte{}}
		b.groups[group] = g
	}

	tm := b.committedMap[group]
	if tm == nil {
		tm = map[string]map[int32]int64{}
		b.committedMap[group] = tm
	}

	pm := tm[topic]
	if pm == nil {
		pm = map[int32]int64{}
		tm[topic] = pm
	}

	pm[partition] = offset
}

// committedOffset возвращает committed offset группы.
func (b *fakeBroker) committedOffset(group, topic string, partition int32) (int64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if v, ok := b.committedMap[group][topic][partition]; ok {
		return v, true
	}

	return 0, false
}

// topicNames — список созданных топиков.
func (b *fakeBroker) topicNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()

	out := make([]string, 0, len(b.topics))
	for name := range b.topics {
		out = append(out, name)
	}

	return out
}

// requestLogSnapshot — копия журнала запросов (key:version).
func (b *fakeBroker) requestLogSnapshot() []string {
	b.mu.Lock()
	defer b.mu.Unlock()

	out := make([]string, len(b.reqLog))
	copy(out, b.reqLog)

	return out
}
