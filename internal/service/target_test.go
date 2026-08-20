package service_test

import (
	"sync"
	"testing"
	"time"
	"example.com/backupmesh/internal/service"
)

func TestDedupeRegisterConcurrentSafe(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.DedupeRegister("fp-race", "digest-race"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = svc.DedupeRegister("fp-race", "digest-race")
		}()
	}
	wg.Wait()
	t.Run("refcount-conserved", func(t *testing.T) {
		if n := svc.DedupeRefcount("fp-race"); n != 9 {
			t.Fatalf("refcount = %d, want 9", n)
		}
	})
}
