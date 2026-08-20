package service_test

import (
	"context"
	"testing"
	"time"
	"example.com/backupmesh/internal/service"
)

func TestCompactionCancelledNoMerge(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if _, err := svc.CompactionAdd("base-c"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	t.Run("cancelled-returns-error", func(t *testing.T) {
		if _, err := svc.MergeSnapshot(ctx, "base-c", "delta-c"); err == nil {
			t.Fatal("cancelled context must fail")
		}
	})
	t.Run("cancelled-does-not-merge", func(t *testing.T) {
		base, ok := svc.CompactionBase("base-c")
		if !ok || base.Merged {
			t.Fatalf("base merged despite cancelled context: %+v ok=%v", base, ok)
		}
	})
}
