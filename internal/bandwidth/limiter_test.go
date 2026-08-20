package bandwidth

import (
	"testing"
	"time"
)

// TestHistoryIsIndependentOfLaterAllows guards against History returning a
// live view into the internal ring. The ring is a fixed-size circular
// buffer, so once it is full the next admission wraps around and overwrites
// the oldest slot — which is the very slot a previously returned History
// slice reports as its first element. The returned history must be an
// independent snapshot: a later Allow must not mutate a slice that was
// already handed back.
func TestHistoryIsIndependentOfLaterAllows(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	l := NewLimiter(1<<30, time.Minute)

	// Fill the ring to capacity so the next write wraps and overwrites the
	// oldest slot.
	for i := int64(1); i <= int64(ringSize); i++ {
		if err := l.Allow(i, now); err != nil {
			t.Fatalf("allow %d: %v", i, err)
		}
	}

	snapshot := l.History()
	if len(snapshot) != ringSize {
		t.Fatalf("len(snapshot) = %d, want %d", len(snapshot), ringSize)
	}
	first := snapshot[0]
	if first.Bytes != 1 {
		t.Fatalf("snapshot[0].Bytes = %d, want 1 (oldest tick)", first.Bytes)
	}
	// Capture the full slice so any later mutation is detectable per-element.
	want := make([]Tick, len(snapshot))
	copy(want, snapshot)

	// One more admission: with a live-view bug this overwrites the oldest
	// slot, i.e. snapshot[0], turning it into the new tick.
	if err := l.Allow(999, now); err != nil {
		t.Fatal(err)
	}

	if snapshot[0] != first {
		t.Fatalf("snapshot[0] changed after later allow: got %+v, want %+v", snapshot[0], first)
	}
	for i, got := range snapshot {
		if got != want[i] {
			t.Fatalf("snapshot[%d] changed after later allow: got %+v, want %+v", i, got, want[i])
		}
	}
}
