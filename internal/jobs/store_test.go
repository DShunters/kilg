package jobs

import (
	"errors"
	"testing"

	"github.com/kafka-llm-gateway/gateway/internal/protocol"
)

func TestMemoryStoreCreateErrExists(t *testing.T) {
	s := NewMemoryStore(0)
	if err := s.Create(&Job{ID: "a"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	err := s.Create(&Job{ID: "a"})
	if !errors.Is(err, ErrExists) {
		t.Errorf("err = %v, want ErrExists", err)
	}
}

func TestMemoryStoreGetReturnsCopy(t *testing.T) {
	s := NewMemoryStore(0)
	_ = s.Create(&Job{ID: "a", Status: "queued"})

	cp, ok := s.Get("a")
	if !ok {
		t.Fatal("Get: not found")
	}

	cp.Status = "mutated"

	orig, _ := s.Get("a")
	if orig.Status != "queued" {
		t.Errorf("store mutated through copy: %q", orig.Status)
	}
}

func TestMemoryStoreListAndForget(t *testing.T) {
	s := NewMemoryStore(0)
	_ = s.Create(&Job{ID: "a"})
	_ = s.Create(&Job{ID: "b"})

	list := s.List()
	if len(list) != 2 || list[0].ID != "a" || list[1].ID != "b" {
		t.Fatalf("list order = %v", list)
	}

	s.Forget("a")

	list = s.List()
	if len(list) != 1 || list[0].ID != "b" {
		t.Fatalf("list after forget = %v", list)
	}

	// Forget of unknown id must not panic.
	s.Forget("unknown")
}

func TestManagerApplyFailedTerminal(t *testing.T) {
	m := NewManager(NewMemoryStore(0))
	m.Ensure("REQF", "heavy", "m")

	payload := protocol.FailedPayload{
		Error:     "provider exploded",
		Retryable: false,
		Attempt:   2,
	}

	ev, _ := protocol.NewEvent("REQF", 2, protocol.TypeFailed, payload)
	if !m.Apply(ev) {
		t.Fatal("failed event must be terminal")
	}

	j, _ := m.Store().Get("REQF")
	if j.Status != protocol.StatusFailed {
		t.Errorf("status = %q", j.Status)
	}

	if j.Error != "provider exploded" {
		t.Errorf("error = %q", j.Error)
	}

	if j.CompletedAt.IsZero() {
		t.Error("completed_at must be set on failure")
	}
}

func TestManagerApplyCancelledTerminal(t *testing.T) {
	m := NewManager(NewMemoryStore(0))
	m.Ensure("REQC", "heavy", "m")

	ev, _ := protocol.NewEvent("REQC", 1, protocol.TypeCancelled,
		map[string]string{})
	if !m.Apply(ev) {
		t.Fatal("cancelled event must be terminal")
	}

	j, _ := m.Store().Get("REQC")
	if j.Status != protocol.StatusCancelled {
		t.Errorf("status = %q", j.Status)
	}
}

func TestManagerApplyUnknownJobIsNoop(t *testing.T) {
	m := NewManager(NewMemoryStore(0))

	ev, _ := protocol.NewEvent("NOPE", 1, protocol.TypeStarted,
		map[string]string{})
	if m.Apply(ev) {
		t.Error("unknown job must not be terminal")
	}

	if _, ok := m.Store().Get("NOPE"); ok {
		t.Error("unknown job must not be created by Apply")
	}
}

func TestManagerEnsureIsIdempotent(t *testing.T) {
	m := NewManager(NewMemoryStore(0))
	m.Ensure("REQE", "heavy", "m1")

	// Second call must keep the original provider/model.
	m.Ensure("REQE", "other", "m2")

	j, ok := m.Store().Get("REQE")
	if !ok {
		t.Fatal("job not found")
	}

	if j.Provider != "heavy" || j.Model != "m1" {
		t.Errorf("job = %+v, want original provider/model", j)
	}

	if j.Status != protocol.StatusQueued {
		t.Errorf("status = %q", j.Status)
	}
}

func TestManagerApplyCountsEvents(t *testing.T) {
	m := NewManager(NewMemoryStore(0))
	m.Ensure("REQN", "heavy", "m")

	m.Apply(mustEvent("REQN", 0, protocol.TypeQueued))
	m.Apply(mustEvent("REQN", 1, protocol.TypeStarted))

	j, _ := m.Store().Get("REQN")
	if j.Events != 2 {
		t.Errorf("events = %d, want 2", j.Events)
	}
}

// TestMemoryStoreEviction — AUD-37 audit: bounded store.
// При превышении лимита вытесняются старейшие терминальные
// задачи; queued/running сохраняются всегда.
func TestMemoryStoreEviction(t *testing.T) {
	s := NewMemoryStore(5)

	createJobs(t, s, 3, "active-", []string{
		protocol.StatusQueued, protocol.StatusQueued, protocol.StatusRunning,
	})
	createJobs(t, s, 10, "done-", nil) // completed/failed mix

	list := s.List()
	if len(list) > 5 {
		t.Fatalf("len = %d, want <= 5", len(list))
	}

	byID := map[string]bool{}
	for _, j := range list {
		byID[j.ID] = true
	}

	assertJobsPresent(t, byID, []string{"active-a", "active-b", "active-c"}, true)
	assertJobsPresent(t, byID, []string{"done-a", "done-b"}, false)
}

// createJobs — helper создания задач (cyclop).
func createJobs(
	t *testing.T,
	s *MemoryStore,
	n int,
	prefix string,
	statuses []string,
) {
	t.Helper()

	for i := 0; i < n; i++ {
		id := prefix + string(rune('a'+i))

		var status string

		switch {
		case statuses != nil:
			status = statuses[i]
		case i%3 == 2:
			status = protocol.StatusFailed
		default:
			status = protocol.StatusCompleted
		}

		if err := s.Create(&Job{ID: id, Status: status}); err != nil {
			t.Fatalf("Create %s: %v", id, err)
		}
	}
}

// assertJobsPresent — helper проверки наличия задач.
func assertJobsPresent(
	t *testing.T,
	byID map[string]bool,
	ids []string,
	wantPresent bool,
) {
	t.Helper()

	for _, id := range ids {
		if byID[id] != wantPresent {
			t.Errorf("job %q present = %v, want %v", id, byID[id], wantPresent)
		}
	}
}

// TestMemoryStoreUnlimited — maxJobs=0: без лимита (BC).
func TestMemoryStoreUnlimited(t *testing.T) {
	s := NewMemoryStore(0)
	for i := 0; i < 50; i++ {
		if err := s.Create(&Job{ID: string(rune('A' + i)), Status: "completed"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
	}

	if got := len(s.List()); got != 50 {
		t.Fatalf("len = %d, want 50 (unlimited)", got)
	}
}
