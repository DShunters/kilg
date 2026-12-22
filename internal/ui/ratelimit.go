// ratelimit.go — fixed-window rate limit для /ui/api/login
// (OWASP A07: Authentication Failures). Защита от brute-force:
// без лимита пароль можно перебирать неограниченно быстро.
//
// Ключ — RemoteAddr (IP:port). За reverse-proxy все запросы
// приходят с IP прокси — при необходимости поддержки
// X-Forwarded-For решается на уровне доверенного прокси
// (намеренно не парсим заголовок: он spoofable, а UI обычно
// стоит за доверенным контуром).

package ui

import (
	"net"
	"sync"
	"time"
)

const (
	// loginWindow — длительность окна попыток.
	loginWindow = time.Minute
	// loginMaxAttempts — попыток на окно на один ключ.
	loginMaxAttempts = 10
)

// loginLimiter — потокобезопасный fixed-window лимитер.
type loginLimiter struct {
	mu       sync.Mutex
	attempts map[string][]time.Time
	now      func() time.Time // инъекция для тестов
}

// newLoginLimiter создаёт лимитер (10 попыток/минуту на ключ).
func newLoginLimiter() *loginLimiter {
	return &loginLimiter{
		attempts: map[string][]time.Time{},
		now:      time.Now,
	}
}

// clientIP извлекает IP из RemoteAddr (без порта). Невалидный
// адрес — исходная строка (fallback, лимит по строке).
func clientIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return remoteAddr
	}

	return host
}

// allow фиксирует попытку и сообщает, разрешён ли вход.
// Просроченные записи очищаются по ходу (защита от роста map).
func (l *loginLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	cutoff := now.Add(-loginWindow)

	// Очистка ключей, чьи попытки все просрочены (map не растёт).
	for k, list := range l.attempts {
		if len(list) == 0 || list[len(list)-1].Before(cutoff) {
			delete(l.attempts, k)
		}
	}

	list := l.attempts[key]

	// Отбрасываем попытки вне окна.
	fresh := make([]time.Time, 0, len(list))
	for _, t := range list {
		if t.After(cutoff) {
			fresh = append(fresh, t)
		}
	}

	if len(fresh) >= loginMaxAttempts {
		l.attempts[key] = fresh
		return false
	}

	fresh = append(fresh, now)
	l.attempts[key] = fresh

	return true
}
