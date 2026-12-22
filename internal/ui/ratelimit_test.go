package ui

// ratelimit_test.go — OWASP A07: brute-force защита логина.

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLoginRateLimiterWindow(t *testing.T) {
	l := newLoginLimiter()
	base := time.Now()
	l.now = func() time.Time { return base }

	// 10 попыток разрешены.
	for i := 0; i < loginMaxAttempts; i++ {
		if !l.allow("ip-1") {
			t.Fatalf("attempt %d denied too early", i+1)
		}
	}

	// 11-я — отказ.
	if l.allow("ip-1") {
		t.Fatal("11th attempt must be denied")
	}

	// Другой IP — не ограничен.
	if !l.allow("ip-2") {
		t.Fatal("other IP must not be limited")
	}

	// Через окно — снова разрешено.
	l.now = func() time.Time { return base.Add(loginWindow + time.Second) }
	if !l.allow("ip-1") {
		t.Fatal("after window expiry attempts must be allowed")
	}
}

func TestLoginRateLimiterPrunesOldKeys(t *testing.T) {
	l := newLoginLimiter()
	base := time.Now()
	l.now = func() time.Time { return base }

	for i := 0; i < 20; i++ {
		l.allow("ip-old")
	}

	if len(l.attempts) != 1 {
		t.Fatalf("attempts map = %d, want 1", len(l.attempts))
	}

	// Все записи просрочены — очистка по ходу.
	l.now = func() time.Time { return base.Add(2 * loginWindow) }
	l.allow("ip-new")

	if _, ok := l.attempts["ip-old"]; ok {
		t.Error("stale key not pruned")
	}
}

func TestLoginRateLimitEndpoint(t *testing.T) {
	s := newTestServer(t, time.Hour)
	h := s.Mount(nextHandler())

	body := `{"username":"` + testAdmin + `","password":"wrong-pass"}`

	// Неправильный пароль — 401; исчерпали окно — 429.
	for i := 0; i < loginMaxAttempts; i++ {
		req := httptest.NewRequest(
			http.MethodPost, "/ui/api/login", strings.NewReader(body),
		)
		req.RemoteAddr = "203.0.113.7:1234"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d: status = %d, want 401", i+1, rec.Code)
		}
	}

	req := httptest.NewRequest(
		http.MethodPost, "/ui/api/login", strings.NewReader(body),
	)
	req.RemoteAddr = "203.0.113.7:1234"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}

	if rec.Header().Get("Retry-After") == "" {
		t.Error("Retry-After header missing")
	}

	// Тот же IP, другой порт — лимит общий (ключ без порта).
	reqPort := httptest.NewRequest(
		http.MethodPost, "/ui/api/login", strings.NewReader(body),
	)
	reqPort.RemoteAddr = "203.0.113.7:54321"
	recPort := httptest.NewRecorder()
	h.ServeHTTP(recPort, reqPort)

	if recPort.Code != http.StatusTooManyRequests {
		t.Fatalf("same IP other port: status = %d, want 429", recPort.Code)
	}

	// Другой IP — не ограничен.
	req2 := httptest.NewRequest(
		http.MethodPost, "/ui/api/login", strings.NewReader(body),
	)
	req2.RemoteAddr = "203.0.113.8:1234"
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("other IP: status = %d, want 401", rec2.Code)
	}
}
