Прошлая реализация генерировала случайные последние 80 бит:

```go
rand.Read(b[6:])
```

Поэтому ULID с одинаковым timestamp-префиксом не обязаны быть отсортированы. Чтобы `NewULID()` был монотонным, нужно хранить предыдущие timestamp и entropy, а при том же timestamp увеличивать entropy на единицу. Важно защитить состояние mutex’ом, потому что `NewULID` может вызываться из разных goroutine. Библиотеки ULID используют такой же подход через monotonic entropy. [pkg.go](https://pkg.go.dev/github.com/polley1/ulid/v2)

```
go test ./internal/api -v -run '^TestNewULIDMonotonicPrefix$'
```
```
=== RUN   TestNewULIDMonotonicPrefix
=== PAUSE TestNewULIDMonotonicPrefix
=== CONT  TestNewULIDMonotonicPrefix
--- PASS: TestNewULIDMonotonicPrefix (0.00s)
PASS
ok  	github.com/kafka-llm-gateway/gateway/internal/api	0.616s
```

Ниже вариант без внешних зависимостей.

## Исправленный `ulid.go`

```go
package api

import (
	"crypto/rand"
	"encoding/binary"
	"sync"
	"time"
)

const ulidAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

var (
	ulidMu sync.Mutex

	// Последний timestamp в миллисекундах.
	lastULIDMS uint64

	// Последние 80 бит entropy.
	lastULIDEntropy  [glukhov](https://www.glukhov.org/app-architecture/testing-architecture/unit-testing-in-go/)byte
)

// NewULID generates a monotonic ULID.
//
// ULID format:
//   - 48-bit millisecond timestamp
//   - 80-bit entropy
//
// For multiple IDs generated within the same millisecond, entropy is
// incremented, which makes the resulting ULIDs lexicographically increasing.
func NewULID() string {
	ulidMu.Lock()
	defer ulidMu.Unlock()

	ms := uint64(time.Now().UnixMilli())

	var entropy  [glukhov](https://www.glukhov.org/app-architecture/testing-architecture/unit-testing-in-go/)byte

	switch {
	case ms > lastULIDMS:
		if _, err := rand.Read(entropy[:]); err != nil {
			// Криптографическая случайность необходима для нормальной
			// работы генератора. Не продолжаем с предсказуемыми данными.
			panic("api: crypto/rand failed: " + err.Error())
		}

		lastULIDMS = ms
		lastULIDEntropy = entropy

	case ms == lastULIDMS:
		if !incrementEntropy(&lastULIDEntropy) {
			// За одну миллисекунду невозможно выдать больше 2^80
			// монотонных значений.
			panic("api: ULID entropy overflow")
		}

	case ms < lastULIDMS:
		// Системные часы пошли назад. Используем предыдущий timestamp,
		// иначе лексикографический порядок ULID будет нарушен.
		ms = lastULIDMS

		if !incrementEntropy(&lastULIDEntropy) {
			panic("api: ULID entropy overflow")
		}
	}

	var b  [pkg.go](https://pkg.go.dev/github.com/merajsahebdar/ulid)byte

	// 48-bit timestamp, big-endian.
	b[0] = byte(ms >> 40)
	b [pkg.go](https://pkg.go.dev/github.com/polley1/ulid/v2) = byte(ms >> 32)
	b [pkg.go](https://pkg.go.dev/go.rtnl.ai/ulid) = byte(ms >> 24)
	b [jsr](https://jsr.io/@std/ulid/doc/~/monotonicUlid) = byte(ms >> 16)
	b [pkg.go](https://pkg.go.dev/rsc.io/xstd/go1.17/strings) = byte(ms >> 8)
	b [jsr](https://jsr.io/@tundralibs/id/doc/ulid/~/ulid) = byte(ms)

	// 80-bit entropy.
	copy(b[6:], lastULIDEntropy[:])

	return encodeULID(b)
}

// incrementEntropy increments a big-endian 80-bit integer.
//
// Returns false on overflow.
func incrementEntropy(entropy * [glukhov](https://www.glukhov.org/app-architecture/testing-architecture/unit-testing-in-go/)byte) bool {
	for i := len(entropy) - 1; i >= 0; i-- {
		if entropy[i] != 0xff {
			entropy[i]++
			return true
		}

		entropy[i] = 0
	}

	return false
}

// encodeULID encodes 128 bits as 26 Crockford base32 chars.
func encodeULID(b  [pkg.go](https://pkg.go.dev/github.com/merajsahebdar/ulid)byte) string {
	var out [26]byte

	for i := 0; i < 26; i++ {
		var value byte

		for j := 0; j < 5; j++ {
			pos := 5*i + j

			if pos > 127 {
				break
			}

			byteIndex := pos / 8
			bitIndex := 7 - (pos % 8)

			if b[byteIndex]&(1<<uint(bitIndex)) != 0 {
				value |= 1 << uint(4-j)
			}
		}

		out[i] = ulidAlphabet[value]
	}

	return string(out[:])
}
```

`encoding/binary` в этом варианте не используется, поэтому его можно убрать из импорта. В итоговом коде импорты должны быть такими:

```go
import (
	"crypto/rand"
	"sync"
	"time"
)
```

То есть финальная версия начала файла:

```go
package api

import (
	"crypto/rand"
	"sync"
	"time"
)
```

## Тест монотонности

Тест можно оставить таким:

```go
func TestNewULIDMonotonic(t *testing.T) {
	const count = 1000

	previous := NewULID()

	for i := 1; i < count; i++ {
		current := NewULID()

		if current <= previous {
			t.Fatalf(
				"ULIDs are not monotonic at index %d: previous=%q current=%q",
				i,
				previous,
				current,
			)
		}

		previous = current
	}
}
```

Если хочешь сохранить старое имя:

```go
func TestNewULIDMonotonicPrefix(t *testing.T) {
	const count = 1000

	previous := NewULID()

	for i := 1; i < count; i++ {
		current := NewULID()

		if current <= previous {
			t.Fatalf(
				"ULIDs are not monotonic at index %d: previous=%q current=%q",
				i,
				previous,
				current,
			)
		}

		previous = current
	}
}
```

Но имя `TestNewULIDMonotonic` точнее: тест проверяет порядок всего ULID, а не только первых 10 символов.

## Проверка race condition

Запусти:

```bash
gofmt -w internal/api/ulid.go internal/api/ulid_test.go

go test ./internal/api -v -run '^TestNewULID'

go test -race ./internal/api -v -run '^TestNewULID'
```

Для отдельной проверки конкурентной генерации добавь тест:

```go
func TestNewULIDConcurrent(t *testing.T) {
	const (
		workers    = 32
		perWorker  = 1000
		totalCount = workers * perWorker
	)

	result := make(chan string, totalCount)

	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()

			for j := 0; j < perWorker; j++ {
				result <- NewULID()
			}
		}()
	}

	wg.Wait()
	close(result)

	seen := make(map[string]struct{}, totalCount)

	for id := range result {
		if _, exists := seen[id]; exists {
			t.Fatalf("duplicate ULID: %q", id)
		}

		seen[id] = struct{}{}
	}

	if len(seen) != totalCount {
		t.Fatalf("generated %d unique ULIDs, want %d", len(seen), totalCount)
	}
}
```

Порядок ULID, полученных из канала после конкурентной генерации, проверять нельзя: порядок записи в канал отражает планирование goroutine, а не порядок создания идентификаторов. Но отсутствие дублей и отсутствие data race проверять можно.
