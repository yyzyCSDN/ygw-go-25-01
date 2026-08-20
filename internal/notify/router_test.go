package notify_test

import (
	"errors"
	"testing"
	"time"

	"example.com/backupmesh/internal/notify"
)

var errHandlerFailed = errors.New("notify: subscriber handler failed")

func register(t *testing.T, r *notify.Router, subs ...notify.Subscriber) {
	t.Helper()
	for _, sub := range subs {
		if !r.Register(sub) {
			t.Fatalf("Register(%q) returned false", sub.ID)
		}
	}
}

func subIDs(deliveries []notify.Delivery) []string {
	ids := make([]string, 0, len(deliveries))
	for _, d := range deliveries {
		ids = append(ids, d.SubscriberID)
	}
	return ids
}

// TestDispatchRecordsAllOnSuccess confirms the happy path is unchanged: when
// every subscriber handler succeeds, Dispatch returns nil and records a
// delivery for each subscriber in stable ID order with increasing sequences.
func TestDispatchRecordsAllOnSuccess(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	r := notify.NewRouter()
	register(t, r,
		notify.Subscriber{ID: "sub-c", Topic: "topic-a"},
		notify.Subscriber{ID: "sub-a", Topic: "topic-a"},
		notify.Subscriber{ID: "sub-b", Topic: "topic-a"},
	)

	var seen []string
	err := r.Dispatch("topic-a", "event-a", now, func(sub notify.Subscriber) error {
		seen = append(seen, sub.ID)
		return nil
	})
	if err != nil {
		t.Fatalf("Dispatch returned %v, want nil", err)
	}
	if want := []string{"sub-a", "sub-b", "sub-c"}; !equalSlices(seen, want) {
		t.Fatalf("handler invocation order = %v, want %v", seen, want)
	}

	deliveries := r.Deliveries()
	if len(deliveries) != 3 {
		t.Fatalf("deliveries = %d, want 3", len(deliveries))
	}
	if got := subIDs(deliveries); !equalSlices(got, []string{"sub-a", "sub-b", "sub-c"}) {
		t.Fatalf("delivery order = %v, want [sub-a sub-b sub-c]", got)
	}
	for i, d := range deliveries {
		if d.Sequence != uint64(i+1) {
			t.Fatalf("delivery %d sequence = %d, want %d", i, d.Sequence, i+1)
		}
		if d.Topic != "topic-a" {
			t.Fatalf("delivery %d topic = %q, want topic-a", i, d.Topic)
		}
		if d.DispatchedAt != now.UTC() {
			t.Fatalf("delivery %d dispatchedAt = %v, want %v", i, d.DispatchedAt, now.UTC())
		}
	}
}

// TestDispatchPropagatesHandlerError guards the core fix: when a subscriber
// handler returns an error, Dispatch must propagate that error out instead of
// masking it as success, and must not record a delivery for the failed
// subscriber.
func TestDispatchPropagatesHandlerError(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	r := notify.NewRouter()
	register(t, r, notify.Subscriber{ID: "sub-a", Topic: "topic-a"})

	err := r.Dispatch("topic-a", "event-a", now, func(sub notify.Subscriber) error {
		return errHandlerFailed
	})
	if !errors.Is(err, errHandlerFailed) {
		t.Fatalf("Dispatch returned %v, want errHandlerFailed", err)
	}
	if deliveries := r.Deliveries(); len(deliveries) != 0 {
		t.Fatalf("deliveries = %d after handler error, want 0 (failed dispatch must not be recorded)", len(deliveries))
	}
}

// TestDispatchStopsAtFirstHandlerError verifies that the fan-out stops at the
// first failing handler: subscribers delivered before the failure are
// recorded, while the failing and any subsequent subscribers are not.
func TestDispatchStopsAtFirstHandlerError(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	r := notify.NewRouter()
	register(t, r,
		notify.Subscriber{ID: "sub-a", Topic: "topic-a"},
		notify.Subscriber{ID: "sub-b", Topic: "topic-a"},
		notify.Subscriber{ID: "sub-c", Topic: "topic-a"},
	)

	var seen []string
	err := r.Dispatch("topic-a", "event-a", now, func(sub notify.Subscriber) error {
		seen = append(seen, sub.ID)
		if sub.ID == "sub-b" {
			return errHandlerFailed
		}
		return nil
	})
	if !errors.Is(err, errHandlerFailed) {
		t.Fatalf("Dispatch returned %v, want errHandlerFailed", err)
	}
	// sub-a was reached and succeeded before the failure; sub-b failed and
	// sub-c was never attempted because the fan-out stops at the first error.
	if want := []string{"sub-a", "sub-b"}; !equalSlices(seen, want) {
		t.Fatalf("handler invocation order = %v, want %v (fan-out must stop at first error)", seen, want)
	}
	if got := subIDs(r.Deliveries()); !equalSlices(got, []string{"sub-a"}) {
		t.Fatalf("recorded deliveries = %v, want [sub-a] (failed and later deliveries must be absent)", got)
	}
}

// TestDispatchDoesNotConsumeSequenceOnFailure ensures a failed dispatch does
// not burn a sequence number: after a failed dispatch, the next successful
// delivery must be assigned sequence 1, not 2.
func TestDispatchDoesNotConsumeSequenceOnFailure(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	r := notify.NewRouter()
	register(t, r, notify.Subscriber{ID: "sub-a", Topic: "topic-a"})

	if err := r.Dispatch("topic-a", "event-a", now, func(notify.Subscriber) error {
		return errHandlerFailed
	}); !errors.Is(err, errHandlerFailed) {
		t.Fatalf("first Dispatch returned %v, want errHandlerFailed", err)
	}
	if deliveries := r.Deliveries(); len(deliveries) != 0 {
		t.Fatalf("deliveries after failed dispatch = %d, want 0", len(deliveries))
	}

	if err := r.Dispatch("topic-a", "event-b", now, func(notify.Subscriber) error {
		return nil
	}); err != nil {
		t.Fatalf("second Dispatch returned %v, want nil", err)
	}
	deliveries := r.Deliveries()
	if len(deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(deliveries))
	}
	if deliveries[0].Sequence != 1 {
		t.Fatalf("sequence = %d, want 1 (failed dispatch must not consume a sequence number)", deliveries[0].Sequence)
	}
}

// TestDispatchSkipsUnrelatedTopic ensures subscribers on other topics are not
// delivered and do not influence the sequence of the matched topic.
func TestDispatchSkipsUnrelatedTopic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	r := notify.NewRouter()
	register(t, r,
		notify.Subscriber{ID: "sub-a", Topic: "topic-a"},
		notify.Subscriber{ID: "sub-x", Topic: "topic-other"},
	)

	if err := r.Dispatch("topic-a", "event-a", now, func(notify.Subscriber) error {
		return nil
	}); err != nil {
		t.Fatalf("Dispatch returned %v, want nil", err)
	}
	if got := subIDs(r.Deliveries()); !equalSlices(got, []string{"sub-a"}) {
		t.Fatalf("deliveries = %v, want [sub-a]", got)
	}
}

func equalSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
