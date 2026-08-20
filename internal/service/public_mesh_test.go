package service_test

import (
	"context"
	"testing"
	"time"

	"example.com/backupmesh/internal/coverage"
	"example.com/backupmesh/internal/model"
	"example.com/backupmesh/internal/notify"
	"example.com/backupmesh/internal/service"
)

func TestDedupePublic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.DedupeRegister("fp-a", "digest-a"); err != nil {
		t.Fatal(err)
	}
	if svc.DedupeRefcount("fp-a") != 1 {
		t.Fatalf("refcount = %d, want 1", svc.DedupeRefcount("fp-a"))
	}
	if fingerprints := svc.DedupeFingerprints(); len(fingerprints) != 1 || fingerprints[0] != "fp-a" {
		t.Fatalf("fingerprints = %v", fingerprints)
	}
}

func TestCoveragePublic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if !svc.CoverageRegister(coverage.Policy{ID: "policy-a", Target: "target-a", RetentionDays: 7}) {
		t.Fatal("register should succeed")
	}
	if _, ok := svc.CoveragePolicyFor("policy-a"); !ok {
		t.Fatal("policy should be found")
	}
	if svc.CoverageProtected(model.Snapshot{ID: "snap-s", Generation: 1, State: model.SnapshotStaged}) {
		t.Fatal("staged snapshot must not be protected")
	}
	if !svc.CoverageProtected(model.Snapshot{ID: "snap-v", Generation: 1, State: model.SnapshotVerified}) {
		t.Fatal("verified snapshot must be protected")
	}
}

func TestCompactionPublic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if _, err := svc.CompactionAdd("base-p"); err != nil {
		t.Fatal(err)
	}
	merged, err := svc.MergeSnapshot(context.Background(), "base-p", "delta-p")
	if err != nil {
		t.Fatal(err)
	}
	if merged.Parent != "base-p" {
		t.Fatalf("merged parent = %s", merged.Parent)
	}
	base, ok := svc.CompactionBase("base-p")
	if !ok || !base.Merged {
		t.Fatalf("old base after merge = %+v ok=%v", base, ok)
	}
}

// TestCompactionMergeCorruptDeltaLeavesBase reproduces the regression where a
// failed merge dropped the old baseline from the chain. A corrupt delta must
// fail without touching any chain state: the old baseline stays, is not marked
// merged, and no half-written merged baseline is left behind.
func TestCompactionMergeCorruptDeltaLeavesBase(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if _, err := svc.CompactionAdd("base-p"); err != nil {
		t.Fatal(err)
	}
	sizeBefore := svc.CompactionChainSize()

	if _, err := svc.MergeSnapshot(context.Background(), "base-p", "corrupt"); err == nil {
		t.Fatal("merging a corrupt delta must fail")
	}

	base, ok := svc.CompactionBase("base-p")
	if !ok {
		t.Fatal("old baseline must still exist after a failed merge")
	}
	if base.Merged {
		t.Fatal("old baseline must not be marked merged by a failed merge")
	}
	if _, ok := svc.CompactionBase("base-base-p-corrupt"); ok {
		t.Fatal("merged baseline must not exist after a failed merge")
	}
	if size := svc.CompactionChainSize(); size != sizeBefore {
		t.Fatalf("chain size = %d, want %d (unchanged)", size, sizeBefore)
	}
}

func TestBandwidthPublic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.AllowTransfer(1 << 30); err != nil {
		t.Fatal(err)
	}
	if err := svc.AllowTransfer(1); err == nil {
		t.Fatal("over-budget transfer must fail")
	}
}

func TestNotifyPublic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if !svc.NotifyRegister(notify.Subscriber{ID: "sub-a", Topic: "topic-a"}) {
		t.Fatal("register should succeed")
	}
	if err := svc.NotifyDispatch("topic-a", "event-a", ""); err != nil {
		t.Fatal(err)
	}
	if deliveries := svc.NotifyDeliveries(); len(deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(deliveries))
	}
}
