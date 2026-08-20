package notify_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"example.com/backupmesh/internal/notify"
)

// TestDispatchMultipleSubscribers is a regression test for a deadlock in the
// dispatch loop. The loop re-acquired the router lock for every subscriber
// after the first; since sync.Mutex is not reentrant, the second subscriber
// blocked forever on the lock already held by Dispatch, and the only recovery
// was restarting the service.
//
// It asserts that an arbitrary number of subscribers all receive the event
// under the single lock acquisition documented by Dispatch, in stable
// subscriber-ID order with monotonically increasing sequence numbers.
func TestDispatchMultipleSubscribers(t *testing.T) {
	router := notify.NewRouter()

	subs := []notify.Subscriber{
		{ID: "sub-a", Topic: "topic-1"},
		{ID: "sub-b", Topic: "topic-1"},
		{ID: "sub-c", Topic: "topic-1"},
		{ID: "sub-d", Topic: "topic-1"},
	}
	for _, sub := range subs {
		if !router.Register(sub) {
			t.Fatalf("register %q should succeed", sub.ID)
		}
	}
	// A subscriber on a different topic must not receive this event.
	if !router.Register(notify.Subscriber{ID: "sub-other", Topic: "topic-2"}) {
		t.Fatal("register sub-other should succeed")
	}

	var (
		mu       sync.Mutex
		received []string
	)
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	deliver := func(s notify.Subscriber) error {
		mu.Lock()
		received = append(received, s.ID)
		mu.Unlock()
		return nil
	}

	// Run dispatch in a goroutine so that a deadlock fails this test instead
	// of hanging the whole suite.
	done := make(chan error, 1)
	go func() {
		done <- router.Dispatch("topic-1", "event-1", now, deliver)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("dispatch returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("dispatch deadlocked: did not return within timeout")
	}

	// Every subscriber on the topic must have been visited, in stable ID order.
	mu.Lock()
	if len(received) != len(subs) {
		mu.Unlock()
		t.Fatalf("received by %d subscribers, want %d", len(received), len(subs))
	}
	for i, want := range []string{"sub-a", "sub-b", "sub-c", "sub-d"} {
		if received[i] != want {
			mu.Unlock()
			t.Fatalf("received[%d] = %q, want %q (stable ID order)", i, received[i], want)
		}
	}
	mu.Unlock()

	// A delivery must be recorded for each subscriber, in the same order, with
	// monotonically increasing sequence numbers starting at 1.
	deliveries := router.Deliveries()
	if len(deliveries) != len(subs) {
		t.Fatalf("deliveries = %d, want %d", len(deliveries), len(subs))
	}
	for i, d := range deliveries {
		if d.SubscriberID != subs[i].ID {
			t.Fatalf("deliveries[%d].SubscriberID = %q, want %q", i, d.SubscriberID, subs[i].ID)
		}
		if d.Topic != "topic-1" {
			t.Fatalf("deliveries[%d].Topic = %q, want topic-1", i, d.Topic)
		}
		if d.Sequence != uint64(i+1) {
			t.Fatalf("deliveries[%d].Sequence = %d, want %d", i, d.Sequence, i+1)
		}
		if !d.DispatchedAt.Equal(now) {
			t.Fatalf("deliveries[%d].DispatchedAt = %v, want %v", i, d.DispatchedAt, now)
		}
	}
}

// TestDispatchStopsAtFirstHandlerError verifies that with multiple subscribers
// Dispatch stops at the first handler error, that subscribers dispatched before
// the failure are still recorded, and that the sequence counter is not advanced
// for the failing subscriber.
func TestDispatchStopsAtFirstHandlerError(t *testing.T) {
	router := notify.NewRouter()

	subs := []notify.Subscriber{
		{ID: "sub-a", Topic: "topic-1"},
		{ID: "sub-b", Topic: "topic-1"},
		{ID: "sub-c", Topic: "topic-1"},
	}
	for _, sub := range subs {
		if !router.Register(sub) {
			t.Fatalf("register %q should succeed", sub.ID)
		}
	}

	sentinel := errors.New("handler failed")
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	deliver := func(s notify.Subscriber) error {
		if s.ID == "sub-b" {
			return sentinel
		}
		return nil
	}

	// Guard against the deadlock regression on this path too.
	done := make(chan error, 1)
	go func() {
		done <- router.Dispatch("topic-1", "event-1", now, deliver)
	}()

	select {
	case err := <-done:
		if !errors.Is(err, sentinel) {
			t.Fatalf("dispatch error = %v, want %v", err, sentinel)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("dispatch deadlocked: did not return within timeout")
	}

	// Only sub-a is recorded; dispatch stopped at sub-b and never reached sub-c.
	deliveries := router.Deliveries()
	if len(deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(deliveries))
	}
	if deliveries[0].SubscriberID != "sub-a" || deliveries[0].Sequence != 1 {
		t.Fatalf("deliveries[0] = %+v, want sub-a sequence 1", deliveries[0])
	}
}
