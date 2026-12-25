// SPDX-License-Identifier: Apache-2.0

package kafka

// fake_broker_handlers_test.go — обработчики API fake-брокера.
// Форматы Wire соответствуют sarama v1.60.2 при API-уровне
// V2_4_0_0 (версии объявляются в ApiVersions-ответе).

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"strconv"
	"time"

	"github.com/IBM/sarama"
)

// --- ApiVersions v3 (flexible body, v0 response header) ---

// fakeAPIMaxVersions — объявляемые версии API: ровно те, что
// реализованы здесь; sarama ограничит свои версии этими значениями.
var fakeAPIMaxVersions = map[int16]int16{
	0:  8,  // Produce
	1:  11, // Fetch
	2:  5,  // ListOffsets
	3:  9,  // Metadata
	8:  8,  // OffsetCommit
	9:  6,  // OffsetFetch
	10: 3,  // FindCoordinator
	11: 6,  // JoinGroup
	12: 4,  // Heartbeat
	13: 4,  // LeaveGroup
	14: 4,  // SyncGroup
	18: 3,  // ApiVersions
	19: 5,  // CreateTopics
	22: 2,  // InitProducerID
	32: 2,  // DescribeConfigs
	33: 1,  // AlterConfigs
}

func (b *fakeBroker) bodyApiVersions(_ *wireIn) []byte {
	o := &wireOut{}

	o.i16(0) // error

	keys := make([]int16, 0, len(fakeAPIMaxVersions))

	for k := range fakeAPIMaxVersions {
		keys = append(keys, k)
	}

	sortInt16(keys)

	o.cArrLen(len(keys))

	for _, k := range keys {
		o.i16(k)
		o.i16(0)
		o.i16(fakeAPIMaxVersions[k])
		o.uvarint(0) // tagged
	}

	o.i32(0) // throttle

	// finalized cluster features (tag 0: array) — пусто
	o.uvarint(0)

	return o.b
}

// --- Metadata v9 (flexible) ---

func (b *fakeBroker) bodyMetadata(_ *wireIn) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	o.i32(0) // throttle

	// brokers
	o.cArrLen(1)
	o.i32(1) // node id
	o.cStr("127.0.0.1")
	o.i32(int32(portOf(b.listener.Addr().String())))
	o.cNullableStr("", false) // rack
	o.uvarint(0)              // tagged

	o.cNullableStr("", false) // cluster id
	o.i32(1)                  // controller id

	names := make([]string, 0, len(b.topics))

	for name := range b.topics {
		names = append(names, name)
	}

	sortStrings(names)

	o.cArrLen(len(names))

	for _, name := range names {
		tp := b.topics[name]

		o.i16(0) // error
		o.cStr(name)
		o.bool(false) // is_internal

		parts := make([]int32, tp.partitions)
		for i := range parts {
			parts[i] = int32(i)
		}

		o.cArrLen(len(parts))

		for _, p := range parts {
			o.i16(0) // error
			o.i32(p)
			o.i32(1) // leader
			o.i32(0) // leader epoch
			o.cArrLen(1)
			o.i32(1) // replicas
			o.cArrLen(1)
			o.i32(1) // isr
			o.cArrLen(0)
			o.uvarint(0) // tagged
		}

		o.i32(-2147483648) // topic authorized operations (v8+): все права
		o.uvarint(0)       // tagged
	}

	// cluster authorized operations (v8-10).
	o.i32(-2147483648)

	o.uvarint(0) // final tagged

	return o.b
}

// --- Produce v8 (non-flexible body, v0 response header) ---

func (b *fakeBroker) bodyProduce(r *wireIn) []byte {
	// transactional_id (v3+, nullable string), acks, timeout
	_, _ = r.nullableStr()
	_, _ = r.i16() // acks
	_, _ = r.i32() // timeout

	if b.produceDelay > 0 {
		time.Sleep(b.produceDelay)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	n := r.arrLen()

	o.arrLen(n)

	for i := 0; i < n; i++ {
		name := r.str()
		pn := r.arrLen()

		o.str(name)
		o.arrLen(pn)

		tp := b.topics[name]

		for j := 0; j < pn; j++ {
			part, _ := r.i32()
			recSize, _ := r.i32()

			if recSize > 0 {
				r.skip(int(recSize))
			}

			var code int16

			if b.produceErrCode != 0 {
				code = int16(b.produceErrCode)
			} else if tp == nil {
				code = int16(sarama.ErrUnknownTopicOrPartition)
			}

			base := int64(0)
			if tp != nil && part >= 0 && part < tp.partitions {
				base = tp.nextOffset(part)
			}

			o.i32(part)
			o.i16(code)
			o.i64(base)
			o.i64(time.Now().UnixMilli()) // log append time (v2+)
			o.i64(0)                      // log start offset (v5+)
			o.arrLen(0)                   // record errors (v8+)
			o.nullableStr("", false)      // error message (v8+)
		}

		// topic tagged fields (non-flexible: noop)
	}

	o.i32(0) // throttle (v1+)

	return o.b
}

// --- Fetch v11 (non-flexible) ---

// fakeFetchReq — разобранная запись Fetch-запроса.
type fakeFetchReq struct {
	topic     string
	partition int32
	offset    int64
}

// parseFetchRequests разбирает тело Fetch v11 запроса.
func parseFetchRequests(r *wireIn) []fakeFetchReq {
	_, _ = r.i32() // replica id
	_, _ = r.i32() // max wait time
	_, _ = r.i32() // min bytes
	_, _ = r.i32() // max bytes
	_, _ = r.i8()  // isolation level
	_, _ = r.i32() // session id (v7+)
	_, _ = r.i32() // session epoch (v7+)

	var reqs []fakeFetchReq

	n := r.arrLen()

	for i := 0; i < n; i++ {
		name := r.str()
		pn := r.arrLen()

		for j := 0; j < pn; j++ {
			part, _ := r.i32()
			_, _ = r.i32()    // current leader epoch (v9+)
			off, _ := r.i64() // fetch offset
			_, _ = r.i64()    // log start offset (v5+)
			_, _ = r.i32()    // max bytes

			reqs = append(reqs, fakeFetchReq{topic: name, partition: part, offset: off})
		}
	}

	return reqs
}

// groupReqs группирует запросы по топикам с сохранением порядка
// первого появления.
func groupReqs[T any](reqs []T, topicOf func(T) string) (map[string][]T, []string) {
	grouped := map[string][]T{}
	order := []string{}

	for _, req := range reqs {
		topic := topicOf(req)

		if _, ok := grouped[topic]; !ok {
			order = append(order, topic)
		}

		grouped[topic] = append(grouped[topic], req)
	}

	return grouped, order
}

func (b *fakeBroker) bodyFetch(r *wireIn) []byte {
	if b.fetchDelay > 0 {
		time.Sleep(b.fetchDelay)
	}

	reqs := parseFetchRequests(r)

	b.mu.Lock()

	grouped, order := groupReqs(reqs, func(req fakeFetchReq) string { return req.topic })

	o := &wireOut{}

	o.i32(0) // throttle (v1+)
	o.i16(0) // error (v7+)
	o.i32(-1)
	// session id (v7+): -1 — полное обновление, без incremental session

	o.arrLen(len(order))

	anyRecords := false

	for _, name := range order {
		o.str(name)
		o.arrLen(len(grouped[name]))

		for _, req := range grouped[name] {
			if b.writeFetchBlock(o, req) {
				anyRecords = true
			}
		}
	}

	b.mu.Unlock()

	if !anyRecords && b.fetchEmptyDelay > 0 {
		// Anti-spin: реальные брокеры держат fetch до max_wait;
		// без задержки sarama крутит пустые fetch-и в горячем цикле.
		time.Sleep(b.fetchEmptyDelay)
	}

	return o.b
}

// fetchBlockState возвращает код ошибки, records и итоговый offset
// для блока Fetch-ответа.
func fetchBlockState(tp *fakeTopicState, req fakeFetchReq) (int16, []fakeRec, int64) {
	switch {
	case tp == nil:
		return int16(sarama.ErrUnknownTopicOrPartition), nil, req.offset
	case req.partition < 0 || req.partition >= tp.partitions:
		return int16(sarama.ErrUnknownTopicOrPartition), nil, req.offset
	case req.offset > tp.nextOffset(req.partition):
		return int16(sarama.ErrOffsetOutOfRange), nil, req.offset
	default:
		if req.offset < 0 {
			req.offset = 0
		}

		return 0, tp.records[req.partition][req.offset:], req.offset
	}
}

// writeFetchBlock пишет блок Fetch-ответа по одному partition'у;
// возвращает true, если записаны records.
func (b *fakeBroker) writeFetchBlock(o *wireOut, req fakeFetchReq) bool {
	tp := b.topics[req.topic]

	code, recs, offset := fetchBlockState(tp, req)

	o.i32(req.partition)
	o.i16(code)

	if tp != nil && req.partition >= 0 && req.partition < tp.partitions {
		o.i64(tp.nextOffset(req.partition)) // high watermark
		o.i64(tp.nextOffset(req.partition)) // last stable offset
	} else {
		o.i64(-1)
		o.i64(-1)
	}

	o.i64(0) // log start offset

	o.arrLen(0) // aborted transactions (v4+)
	o.i32(-1)   // preferred read replica (v11+)

	if code == 0 && len(recs) > 0 {
		batch := fakeEncodeRecordBatch(offset, recs)

		o.i32(int32(len(batch)))
		o.raw(batch)

		return true
	}

	o.i32(0)

	return false
}

// --- ListOffsets v5 (non-flexible) ---

// fakeListOffsetReq — разобранная запись ListOffsets-запроса.
type fakeListOffsetReq struct {
	topic     string
	partition int32
	timestamp int64
}

// parseListOffsetRequests разбирает тело ListOffsets v5 запроса.
func parseListOffsetRequests(r *wireIn) []fakeListOffsetReq {
	_, _ = r.i32() // replica id
	_, _ = r.i8()  // isolation level (v2+)

	var reqs []fakeListOffsetReq

	n := r.arrLen()

	for i := 0; i < n; i++ {
		name := r.str()
		pn := r.arrLen()

		for j := 0; j < pn; j++ {
			part, _ := r.i32()
			_, _ = r.i32() // current leader epoch (v4+)
			ts, _ := r.i64()

			reqs = append(reqs, fakeListOffsetReq{topic: name, partition: part, timestamp: ts})
		}
	}

	return reqs
}

func (b *fakeBroker) bodyListOffsets(r *wireIn) []byte {
	reqs := parseListOffsetRequests(r)

	grouped, order := groupReqs(reqs, func(req fakeListOffsetReq) string { return req.topic })

	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	o.i32(0) // throttle (v2+)
	o.arrLen(len(order))

	for _, name := range order {
		tp := b.topics[name]

		o.str(name)
		o.arrLen(len(grouped[name]))

		for _, req := range grouped[name] {
			var code int16

			offset := int64(-1)

			switch {
			case b.listOffsetsErr != 0:
				code = int16(b.listOffsetsErr)
			case tp == nil:
				code = int16(sarama.ErrUnknownTopicOrPartition)
			case req.partition < 0 || req.partition >= tp.partitions:
				code = int16(sarama.ErrUnknownTopicOrPartition)
			case req.timestamp == -1:
				offset = tp.nextOffset(req.partition)
			default:
				// -2 (earliest) и любые явные timestamp: записей
				// с таймстемпами нет — считаем, что всё доступно
				// с начала лога.
				offset = 0
			}

			o.i32(req.partition)
			o.i16(code)
			o.i64(-1) // timestamp
			o.i64(offset)
			o.i32(-1) // leader epoch (v4+)
		}
	}

	return o.b
}

// --- OffsetFetch v6 (flexible) ---

func (b *fakeBroker) bodyOffsetFetch(r *wireIn) []byte {
	group := r.cStr()

	requested := map[string][]int32{}
	names := []string{}

	if n := r.cArrLen(); n >= 0 {
		for i := 0; i < n; i++ {
			name := r.cStr()
			names = append(names, name)

			pn := r.cArrLen()

			parts := make([]int32, 0, max(pn, 0))

			for j := 0; j < pn; j++ {
				p, _ := r.i32()
				parts = append(parts, p)
			}

			requested[name] = parts
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	o.i32(0) // throttle (v3+)

	// Какие топики отвечать: запрошенные или все с committed offsets.
	respTopics := names
	respParts := requested

	if len(names) == 0 {
		respTopics = nil

		gc := b.committedMap[group]

		for name, pm := range gc {
			respTopics = append(respTopics, name)

			parts := make([]int32, 0, len(pm))
			for p := range pm {
				parts = append(parts, p)
			}

			respParts[name] = parts
		}

		sortStrings(respTopics)
	}

	o.cArrLen(len(respTopics))

	for _, name := range respTopics {
		o.cStr(name)

		parts := respParts[name]

		o.cArrLen(len(parts))

		for _, p := range parts {
			offset, ok := b.committedMap[group][name][p]
			if !ok {
				offset = -1
			}

			o.i32(p)
			o.i64(offset)
			o.i32(-1) // leader epoch (v5+)
			o.cNullableStr("", false)
			o.i16(0) // error
			o.uvarint(0)
		}

		o.uvarint(0)
	}

	o.i16(0) // error (v2+)
	o.uvarint(0)

	return o.b
}

// --- OffsetCommit v8 (flexible) ---

// fakeCommitReq — разобранная запись OffsetCommit-запроса.
type fakeCommitReq struct {
	topic     string
	partition int32
	offset    int64
}

// parseCommitEntries разбирает массив commits из OffsetCommit-запроса.
func parseCommitEntries(r *wireIn) []fakeCommitReq {
	var commits []fakeCommitReq

	if n := r.cArrLen(); n >= 0 {
		for i := 0; i < n; i++ {
			name := r.cStr()

			if pn := r.cArrLen(); pn >= 0 {
				for j := 0; j < pn; j++ {
					p, _ := r.i32()
					off, _ := r.i64()
					_, _ = r.i32() // committed leader epoch (v6+)
					_ = r.cStr()   // metadata

					commits = append(commits, fakeCommitReq{topic: name, partition: p, offset: off})
				}
			}
		}
	}

	return commits
}

func (b *fakeBroker) bodyOffsetCommit(r *wireIn) []byte {
	group := r.cStr()
	_, _ = r.i32() // generation
	_ = r.cStr()   // member id

	_, _ = r.cNullableStr() // group instance id (v7+)

	commits := parseCommitEntries(r)

	b.mu.Lock()
	defer b.mu.Unlock()

	tm := b.committedMap[group]
	if tm == nil {
		tm = map[string]map[int32]int64{}
		b.committedMap[group] = tm
	}

	perTopic := map[string][]fakeCommitReq{}
	order := []string{}

	for _, c := range commits {
		if _, ok := perTopic[c.topic]; !ok {
			order = append(order, c.topic)
		}

		perTopic[c.topic] = append(perTopic[c.topic], c)

		pm := tm[c.topic]
		if pm == nil {
			pm = map[int32]int64{}
			tm[c.topic] = pm
		}

		pm[c.partition] = c.offset
	}

	o := &wireOut{}

	o.i32(0) // throttle (v3+)
	o.cArrLen(len(order))

	for _, name := range order {
		o.cStr(name)
		o.cArrLen(len(perTopic[name]))

		for _, c := range perTopic[name] {
			o.i32(c.partition)
			o.i16(0) // error
			o.uvarint(0)
		}

		o.uvarint(0)
	}

	o.uvarint(0)

	return o.b
}

// --- FindCoordinator v3 (flexible) ---

func (b *fakeBroker) bodyFindCoordinator(r *wireIn) []byte {
	_ = r.cStr()  // coordinator key
	_, _ = r.i8() // key type

	o := &wireOut{}

	o.i32(0) // throttle
	o.i16(0) // error
	o.cNullableStr("", false)

	o.i32(1) // node id
	o.cStr("127.0.0.1")
	o.i32(int32(portOf(b.listener.Addr().String())))
	o.uvarint(0) // tagged

	return o.b
}

// --- JoinGroup v6 (flexible) ---

func (b *fakeBroker) bodyJoinGroup(r *wireIn) []byte {
	group := r.cStr()
	_, _ = r.i32() // session timeout
	_, _ = r.i32() // rebalance timeout

	memberID := r.cStr()

	_, _ = r.cNullableStr() // group instance id (v5+)

	_ = r.cStr() // protocol type

	// protocols: [name, metadata bytes, tagged]
	protocolName := "roundrobin"

	var protocolMeta []byte

	if n := r.cArrLen(); n > 0 {
		// Читаем только первый protocol: sarama отправляет один.
		protocolName = r.cStr()
		protocolMeta = r.cBytes()
		_, _ = r.uvarint() // tagged
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	g := b.groups[group]
	if g == nil {
		g = &fakeGroupState{generation: 1, members: map[string][]byte{}}
		b.groups[group] = g
	}

	if memberID == "" {
		b.nextJoin++
		memberID = "fake-member-" + strconv.Itoa(b.nextJoin)
	}

	g.members[memberID] = protocolMeta

	o := &wireOut{}

	o.i32(0)                    // throttle (v2+)
	o.i16(int16(b.joinErrCode)) // error
	o.i32(g.generation)
	o.cStr(protocolName)
	o.cStr(memberID) // leader: всегда один member
	o.cStr(memberID)

	o.cArrLen(1)
	o.cStr(memberID)
	o.cNullableStr("", false)
	o.cBytes(protocolMeta)
	o.uvarint(0)

	o.uvarint(0)

	return o.b
}

// --- SyncGroup v4 (flexible) ---

func (b *fakeBroker) bodySyncGroup(r *wireIn) []byte {
	_ = r.cStr()   // group
	_, _ = r.i32() // generation

	memberID := r.cStr()

	_, _ = r.cNullableStr() // group instance id (v3+)

	assignment := []byte(nil)

	if n := r.cArrLen(); n > 0 {
		for i := 0; i < n; i++ {
			id := r.cStr()
			meta := r.cBytes()
			_, _ = r.uvarint() // tagged

			if id == memberID {
				assignment = meta
			}
		}
	}

	o := &wireOut{}

	o.i32(0) // throttle (v1+)
	o.i16(0) // error
	o.cBytes(assignment)
	o.uvarint(0)

	return o.b
}

// --- Heartbeat v4 (flexible) ---

func (b *fakeBroker) bodyHeartbeat(_ *wireIn) []byte {
	o := &wireOut{}

	o.i32(0) // throttle (v1+)
	o.i16(0) // error
	o.uvarint(0)

	return o.b
}

// --- LeaveGroup v4 (flexible) ---

func (b *fakeBroker) bodyLeaveGroup(r *wireIn) []byte {
	group := r.cStr()

	type leaving struct {
		id      string
		isGroup bool
	}

	var members []leaving

	if n := r.cArrLen(); n > 0 {
		for i := 0; i < n; i++ {
			id := r.cStr()
			_, ok := r.cNullableStr()
			_, _ = r.uvarint() // tagged

			members = append(members, leaving{id: id, isGroup: ok})
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if g := b.groups[group]; g != nil {
		for _, m := range members {
			delete(g.members, m.id)
		}
	}

	o := &wireOut{}

	o.i32(0) // throttle (v1+)
	o.i16(0) // error
	o.cArrLen(len(members))

	for _, m := range members {
		o.cStr(m.id)
		o.cNullableStr("", false)
		o.i16(0) // error
		o.uvarint(0)
	}

	o.uvarint(0)

	return o.b
}

// --- CreateTopics v5 (flexible) ---

// fakeCreateTopicReq — разобранная запись CreateTopics-запроса.
type fakeCreateTopicReq struct {
	name        string
	partitions  int32
	replication int16
}

// parseCreateTopicsRequest разбирает тело CreateTopics v5 запроса;
// replica assignment и configs пропускаются.
func parseCreateTopicsRequest(r *wireIn) []fakeCreateTopicReq {
	var reqs []fakeCreateTopicReq

	if n := r.cArrLen(); n > 0 {
		for i := 0; i < n; i++ {
			reqs = append(reqs, parseFakeCreateTopic(r))
		}
	}

	_, _ = r.i32() // timeout
	_ = r.bool()   // validate only (v1+)

	return reqs
}

// parseFakeCreateTopic разбирает одну запись создания топика.
func parseFakeCreateTopic(r *wireIn) fakeCreateTopicReq {
	name := r.cStr()

	part, _ := r.i32()
	rep, _ := r.i16()

	// replica assignment: [broker, brokers[], tagged]
	if an := r.cArrLen(); an > 0 {
		for j := 0; j < an; j++ {
			_, _ = r.i32()

			if bn := r.cArrLen(); bn > 0 {
				for k := 0; k < bn; k++ {
					_, _ = r.i32()
				}
			}

			_, _ = r.uvarint() // tagged
		}
	}

	// configs: [name, value nullable, tagged]
	if cn := r.cArrLen(); cn > 0 {
		for j := 0; j < cn; j++ {
			_ = r.cStr()

			_, _ = r.cNullableStr() // value

			_, _ = r.uvarint() // tagged
		}
	}

	_, _ = r.uvarint() // topic tagged

	return fakeCreateTopicReq{name: name, partitions: part, replication: rep}
}

func (b *fakeBroker) bodyCreateTopics(r *wireIn) []byte {
	reqs := parseCreateTopicsRequest(r)

	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	o.i32(0) // throttle (v2+)
	o.cArrLen(len(reqs))

	for _, req := range reqs {
		var code sarama.KError

		if b.failCreateTopics {
			code = b.createErrCode
		} else if _, ok := b.topics[req.name]; ok {
			code = sarama.ErrTopicAlreadyExists
		}

		if code == 0 {
			if req.partitions <= 0 {
				req.partitions = 1
			}

			if req.replication <= 0 {
				req.replication = 1
			}

			b.topics[req.name] = &fakeTopicState{
				partitions: req.partitions,
				records:    map[int32][]fakeRec{},
				configs:    map[string]string{},
			}
		}

		o.cStr(req.name)
		o.i16(int16(code))
		o.cNullableStr(code.Error(), code != 0)
		o.i32(req.partitions)
		o.i16(req.replication)
		o.cArrLen(0) // configs
		o.uvarint(0) // topic result tagged
	}

	o.uvarint(0)

	return o.b
}

// --- DescribeConfigs v2 (non-flexible) ---

// fakeDescribeReq — разобранная запись DescribeConfigs-запроса.
type fakeDescribeReq struct {
	resType int8
	name    string
	keys    []string
}

// parseDescribeConfigsRequests разбирает тело DescribeConfigs v2
// запроса.
func parseDescribeConfigsRequests(r *wireIn) []fakeDescribeReq {
	var reqs []fakeDescribeReq

	if n := r.arrLen(); n > 0 {
		for i := 0; i < n; i++ {
			t, _ := r.i8()
			name := r.str()

			var keys []string

			if kn := r.arrLen(); kn > 0 {
				for j := 0; j < kn; j++ {
					keys = append(keys, r.str())
				}
			}

			reqs = append(reqs, fakeDescribeReq{resType: t, name: name, keys: keys})
		}
	}

	_ = r.bool() // include synonyms
	_ = r.bool() // include documentation (v1+)

	return reqs
}

// topicConfigKeys возвращает ключи конфигов топика: явные из
// запроса либо все существующие (отсортированные).
func topicConfigKeys(tp *fakeTopicState, keys []string) []string {
	if len(keys) > 0 {
		return keys
	}

	out := make([]string, 0, len(tp.configs))

	for k := range tp.configs {
		out = append(out, k)
	}

	sortStrings(out)

	return out
}

func (b *fakeBroker) bodyDescribeConfigs(r *wireIn) []byte {
	reqs := parseDescribeConfigsRequests(r)

	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	o.i32(0) // throttle

	o.arrLen(len(reqs))

	for _, req := range reqs {
		code := b.describeErrCode

		if code == 0 {
			if _, ok := b.topics[req.name]; !ok {
				code = sarama.ErrUnknownTopicOrPartition
			}
		}

		o.i16(int16(code))
		o.str(code.Error())
		o.i8(req.resType)
		o.str(req.name)

		if code != 0 {
			o.arrLen(0)

			continue
		}

		tp := b.topics[req.name]

		keys := topicConfigKeys(tp, req.keys)

		type configEntry struct {
			name  string
			value string
		}

		entries := make([]configEntry, 0, len(keys))

		for _, k := range keys {
			if v, ok := tp.configs[k]; ok {
				entries = append(entries, configEntry{name: k, value: v})
			}
		}

		o.arrLen(len(entries))

		for _, e := range entries {
			o.str(e.name)
			o.str(e.value)
			o.bool(false) // readonly
			o.i8(2)       // source: dynamic topic config
			o.bool(false) // sensitive
			o.arrLen(0)   // synonyms (v1+)
		}
	}

	return o.b
}

// --- AlterConfigs v1 (non-flexible) ---

// fakeAlterReq — разобранная запись AlterConfigs-запроса.
type fakeAlterReq struct {
	resType int8
	name    string
	values  map[string]string
}

// parseAlterConfigsRequests разбирает тело AlterConfigs v1 запроса.
func parseAlterConfigsRequests(r *wireIn) []fakeAlterReq {
	var reqs []fakeAlterReq

	if n := r.arrLen(); n > 0 {
		for i := 0; i < n; i++ {
			t, _ := r.i8()
			name := r.str()

			values := map[string]string{}

			if cn := r.arrLen(); cn > 0 {
				for j := 0; j < cn; j++ {
					k := r.str()

					if v, ok := r.nullableStr(); ok {
						values[k] = v
					}
				}
			}

			reqs = append(reqs, fakeAlterReq{resType: t, name: name, values: values})
		}
	}

	_ = r.bool() // validate only

	return reqs
}

func (b *fakeBroker) bodyAlterConfigs(r *wireIn) []byte {
	reqs := parseAlterConfigsRequests(r)

	b.mu.Lock()
	defer b.mu.Unlock()

	o := &wireOut{}

	o.i32(0) // throttle

	o.arrLen(len(reqs))

	for _, req := range reqs {
		code := b.alterErrCode

		if code == 0 {
			if _, ok := b.topics[req.name]; !ok {
				code = sarama.ErrUnknownTopicOrPartition
			}
		}

		if code == 0 {
			for k, v := range req.values {
				b.topics[req.name].configs[k] = v
			}
		}

		o.i16(int16(code))
		o.nullableStr(code.Error(), code != 0)
		o.i8(req.resType)
		o.str(req.name)
	}

	return o.b
}

// --- InitProducerID v2 (flexible) ---

func (b *fakeBroker) bodyInitProducerID(_ *wireIn) []byte {
	o := &wireOut{}

	o.i32(0) // throttle
	o.i16(0) // error
	o.i64(9001)
	o.i16(0) // producer epoch
	o.uvarint(0)

	return o.b
}

// --- record batch encoding ---

// fakeEncodeRecordBatch кодирует batch (magic 2) с записями,
// начинающимися с baseOffset. Формат — как у sarama RecordBatch
// encode: FirstOffset, batchLength, leaderEpoch, magic, crc,
// attributes, lastOffsetDelta, timestamps, producer id/epoch,
// firstSequence, count, records.
func fakeEncodeRecordBatch(baseOffset int64, recs []fakeRec) []byte {
	var recBytes bytes.Buffer

	for i, rec := range recs {
		var inner bytes.Buffer

		inner.WriteByte(0) // attributes
		writeZigzag(&inner, 0)
		writeZigzag(&inner, int64(i))
		writeZigzagBytes(&inner, []byte(rec.key))
		writeZigzagBytes(&inner, []byte(rec.value))
		writeZigzag(&inner, 0) // headers

		// Длина записи — zigzag-varint (формат record batch Kafka).
		var lb [binary.MaxVarintLen64]byte

		n := binary.PutVarint(lb[:], int64(inner.Len()))

		recBytes.Write(lb[:n])
		recBytes.Write(inner.Bytes())
	}

	now := time.Now().UnixMilli()

	var body bytes.Buffer

	writeI32(&body, -1)         // partition leader epoch
	body.WriteByte(2)           // magic
	body.Write(make([]byte, 4)) // crc placeholder
	writeI16(&body, 0)          // attributes
	writeI32(&body, int32(len(recs)-1))
	writeI64(&body, now) // first timestamp
	writeI64(&body, now) // max timestamp
	writeI64(&body, -1)  // producer id
	writeI16(&body, -1)  // producer epoch
	writeI32(&body, -1)  // first sequence
	writeI32(&body, int32(len(recs)))
	body.Write(recBytes.Bytes())

	// CRC покрывает байты после поля crc: attributes..records.
	crc := crc32.Checksum(body.Bytes()[9:], castagnoliTable)

	binary.BigEndian.PutUint32(body.Bytes()[5:9], uint32(crc))

	var out bytes.Buffer

	writeI64(&out, baseOffset)
	writeI32(&out, int32(49+recBytes.Len())) // batch length
	out.Write(body.Bytes())

	return out.Bytes()
}

func writeI16(buf *bytes.Buffer, v int16) {
	var b [2]byte

	binary.BigEndian.PutUint16(b[:], uint16(v))
	buf.Write(b[:])
}

func writeI32(buf *bytes.Buffer, v int32) {
	var b [4]byte

	binary.BigEndian.PutUint32(b[:], uint32(v))
	buf.Write(b[:])
}

func writeI64(buf *bytes.Buffer, v int64) {
	var b [8]byte

	binary.BigEndian.PutUint64(b[:], uint64(v))
	buf.Write(b[:])
}

func writeZigzag(buf *bytes.Buffer, v int64) {
	var b [binary.MaxVarintLen64]byte

	n := binary.PutVarint(b[:], v)
	buf.Write(b[:n])
}

func writeZigzagBytes(buf *bytes.Buffer, v []byte) {
	if v == nil {
		writeZigzag(buf, -1)

		return
	}

	writeZigzag(buf, int64(len(v)))
	buf.Write(v)
}

func portOf(addr string) int {
	for i := len(addr) - 1; i >= 0; i-- {
		if addr[i] == ':' {
			p, err := strconv.Atoi(addr[i+1:])
			if err == nil {
				return p
			}

			return 0
		}
	}

	return 0
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func sortInt16(s []int16) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
