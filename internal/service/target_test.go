package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/service"
)

func TestBandwidthBurstCapEnforced(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.AllowTransfer(1 << 30); err != nil {
		t.Fatal(err)
	}
	t.Run("over-burst-rejected", func(t *testing.T) {
		if err := svc.AllowTransfer(1); err == nil {
			t.Fatal("over-burst transfer must fail")
		}
	})
	t.Run("rejection-does-not-consume", func(t *testing.T) {
		if err := svc.AllowTransfer(0); err != nil {
			t.Fatalf("rejected request consumed budget: %v", err)
		}
		if used := svc.BandwidthUsed(); used != 1<<30 {
			t.Fatalf("used = %d, want %d", used, 1<<30)
		}
	})
}
