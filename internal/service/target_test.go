package service_test

import (
	"context"
	"testing"
	"time"
	"example.com/backupmesh/internal/service"
)

func TestCompactionMergeAtomicAcrossStores(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if _, err := svc.CompactionAdd("base-x"); err != nil {
		t.Fatal(err)
	}
	t.Run("corrupt-delta-returns-error", func(t *testing.T) {
		if _, err := svc.MergeSnapshot(context.Background(), "base-x", "corrupt"); err == nil {
			t.Fatal("corrupt delta must fail")
		}
	})
	t.Run("failed-merge-keeps-old-base", func(t *testing.T) {
		if _, ok := svc.CompactionBase("base-x"); !ok {
			t.Fatal("old base must remain after a failed merge")
		}
	})
}
