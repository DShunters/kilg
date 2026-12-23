// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestWithDrainingRejects — AUD-41: в режиме перезапуска новые
// запросы получают 503 с кодом restarting; после сброса флага
// обслуживаются как обычно.
func TestWithDrainingRejects(t *testing.T) {
	srv := &Server{}

	var nextCalled bool

	h := srv.withDraining(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			nextCalled = true

			w.WriteHeader(http.StatusOK)
		},
	))

	srv.SetDraining(true)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}

	if nextCalled {
		t.Error("next called while draining")
	}

	if !strings.Contains(rec.Body.String(), `"code":"restarting"`) {
		t.Errorf("body = %s", rec.Body.String())
	}

	srv.SetDraining(false)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))

	if rec.Code != http.StatusOK || !nextCalled {
		t.Errorf("status = %d, next = %v", rec.Code, nextCalled)
	}
}
