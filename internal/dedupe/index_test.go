package dedupe

import (
	"sync"
	"testing"
	"time"
)

// fixedTime is a stable timestamp for records created during tests.
var fixedTime = time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)

// TestRegisterConcurrentSameFingerprint registers the same fingerprint from
// many goroutines at once. Each call must add exactly one reference, so the
// final count must equal the total number of registrations. Under the old
// lockless fast path this lost increments (final count < N) and tripped the
// -race detector.
func TestRegisterConcurrentSameFingerprint(t *testing.T) {
	const goroutines = 64
	const perGoroutine = 128
	want := goroutines * perGoroutine

	idx := New()

	var wg sync.WaitGroup
	wg.Add(goroutines)
	// Barrier so every goroutine is racing Register at the same instant.
	start := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < perGoroutine; i++ {
				if err := idx.Register("fp-shared", "digest-shared", fixedTime); err != nil {
					t.Errorf("Register: %v", err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := idx.Refcount("fp-shared"); got != want {
		t.Fatalf("refcount = %d, want %d (refs were lost under concurrency)", got, want)
	}
}

// TestRegisterConcurrentDistinctFingerprints exercises the create-and-bump
// paths across many distinct fingerprints concurrently. It guards against
// data races on map writes and confirms each fingerprint ends with the exact
// count it was registered for.
func TestRegisterConcurrentDistinctFingerprints(t *testing.T) {
	const fingerprints = 32
	const refsPerFingerprint = 50

	idx := New()

	var wg sync.WaitGroup
	wg.Add(fingerprints)
	start := make(chan struct{})
	for f := 0; f < fingerprints; f++ {
		fp := "fp-" + itoa(f)
		digest := "digest-" + itoa(f)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < refsPerFingerprint; i++ {
				if err := idx.Register(fp, digest, fixedTime); err != nil {
					t.Errorf("Register(%s): %v", fp, err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	for f := 0; f < fingerprints; f++ {
		fp := "fp-" + itoa(f)
		if got := idx.Refcount(fp); got != refsPerFingerprint {
			t.Fatalf("refcount(%s) = %d, want %d", fp, got, refsPerFingerprint)
		}
	}

	if got := idx.Fingerprints(); len(got) != fingerprints {
		t.Fatalf("distinct fingerprints = %d, want %d", len(got), fingerprints)
	}
}

// TestRegisterConcurrentMixed overwrites one hot fingerprint while many
// distinct ones are being created. This is the worst case for the old fast
// path: concurrent first-time inserts and concurrent increments on an
// existing record racing each other.
func TestRegisterConcurrentMixed(t *testing.T) {
	const hot = "fp-hot"
	const hotRegistrations = 2000
	const distinct = 64

	idx := New()

	var wg sync.WaitGroup
	wg.Add(2)
	start := make(chan struct{})

	// Hammer one fingerprint that already exists after the first call.
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < hotRegistrations; i++ {
			if err := idx.Register(hot, "digest-hot", fixedTime); err != nil {
				t.Errorf("Register(%s): %v", hot, err)
				return
			}
		}
	}()

	// Concurrently create many distinct fingerprints once each.
	go func() {
		defer wg.Done()
		<-start
		for d := 0; d < distinct; d++ {
			fp := "fp-cold-" + itoa(d)
			if err := idx.Register(fp, "digest-cold-"+itoa(d), fixedTime); err != nil {
				t.Errorf("Register(%s): %v", fp, err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()

	if got := idx.Refcount(hot); got != hotRegistrations {
		t.Fatalf("refcount(%s) = %d, want %d", hot, got, hotRegistrations)
	}
	if got := idx.Fingerprints(); len(got) != distinct+1 {
		t.Fatalf("distinct fingerprints = %d, want %d", len(got), distinct+1)
	}
}

// itoa returns the decimal string of a non-negative int without pulling in
// strconv, keeping the test file dependency-free.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
