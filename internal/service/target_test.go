package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/service"
)

func TestDedupeRefcountMatchesIndex(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.DedupeRegister("fp-j", "digest-j"); err != nil {
		t.Fatal(err)
	}
	if err := svc.DedupeRegister("fp-j", "digest-j"); err != nil {
		t.Fatal(err)
	}
	t.Run("refcount-reflects-both-registrations", func(t *testing.T) {
		if n := svc.DedupeRefcount("fp-j"); n != 2 {
			t.Fatalf("refcount = %d, want 2", n)
		}
	})
}
