package compaction_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backupmesh/internal/compaction"
)

var mergeNow = time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)

// chainSnapshot captures the observable state of a chain so a test can assert
// that a failed merge left it byte-for-byte unchanged.
type chainSnapshot struct {
	bases       []compaction.Base
	chainSize   int
	basePresent map[string]bool
	baseMerged  map[string]bool
}

func snapshotChain(c *compaction.Chain, ids ...string) chainSnapshot {
	s := chainSnapshot{
		bases:       c.Bases(),
		basePresent: make(map[string]bool, len(ids)),
		baseMerged:  make(map[string]bool, len(ids)),
	}
	s.chainSize = len(s.bases)
	for _, id := range ids {
		base, ok := c.Base(id)
		s.basePresent[id] = ok
		s.baseMerged[id] = ok && base.Merged
	}
	return s
}

func countZeroBases(bases []compaction.Base) int {
	n := 0
	for _, b := range bases {
		if b.ID == "" {
			n++
		}
	}
	return n
}

// TestMergeSuccessProducesMergedBaseline is the happy-path anchor: a valid
// delta folds onto a base, the new baseline appears, and the old base remains
// marked as merged.
func TestMergeSuccessProducesMergedBaseline(t *testing.T) {
	c := compaction.NewChain()
	if _, err := c.Add("base-a", mergeNow); err != nil {
		t.Fatal(err)
	}

	merged, err := c.Merge(context.Background(), "base-a", "delta-a", mergeNow)
	if err != nil {
		t.Fatalf("merge = %v, want nil", err)
	}
	if merged.ID != "base-base-a-delta-a" {
		t.Fatalf("merged ID = %q", merged.ID)
	}
	if merged.Parent != "base-a" {
		t.Fatalf("merged parent = %q", merged.Parent)
	}

	base, ok := c.Base("base-a")
	if !ok {
		t.Fatal("old base must still exist after a successful merge")
	}
	if !base.Merged {
		t.Fatal("old base must be marked merged after a successful merge")
	}
	if _, ok := c.Base(merged.ID); !ok {
		t.Fatal("merged baseline must be present in the chain")
	}
	if got := len(c.Bases()); got != 2 {
		t.Fatalf("chain size = %d, want 2", got)
	}
}

// TestMergeCorruptDeltaLeavesChainUnchanged reproduces the regression: when a
// corrupt delta is merged, the call fails but the chain must be untouched.
func TestMergeCorruptDeltaLeavesChainUnchanged(t *testing.T) {
	c := compaction.NewChain()
	if _, err := c.Add("base-a", mergeNow); err != nil {
		t.Fatal(err)
	}
	before := snapshotChain(c, "base-a", "base-base-a-corrupt")

	_, err := c.Merge(context.Background(), "base-a", "corrupt", mergeNow)
	if !errors.Is(err, compaction.ErrInvalidDelta) {
		t.Fatalf("merge err = %v, want ErrInvalidDelta", err)
	}

	after := snapshotChain(c, "base-a", "base-base-a-corrupt")
	if !after.basePresent["base-a"] {
		t.Fatal("old baseline disappeared from the chain after a failed merge")
	}
	if after.baseMerged["base-a"] {
		t.Fatal("old baseline must not be marked merged by a failed merge")
	}
	if after.basePresent["base-base-a-corrupt"] {
		t.Fatal("merged baseline must not exist after a failed merge")
	}
	if after.chainSize != before.chainSize {
		t.Fatalf("chain size = %d, want %d (unchanged)", after.chainSize, before.chainSize)
	}
	if n := countZeroBases(after.bases); n != 0 {
		t.Fatalf("chain has %d phantom zero-value baselines after a failed merge", n)
	}
}

// TestMergeEmptyDeltaLeavesChainUnchanged covers the other invalid-delta path
// (empty delta id); it too must not touch the chain.
func TestMergeEmptyDeltaLeavesChainUnchanged(t *testing.T) {
	c := compaction.NewChain()
	if _, err := c.Add("base-a", mergeNow); err != nil {
		t.Fatal(err)
	}
	before := snapshotChain(c, "base-a")

	_, err := c.Merge(context.Background(), "base-a", "", mergeNow)
	if !errors.Is(err, compaction.ErrInvalidDelta) {
		t.Fatalf("merge err = %v, want ErrInvalidDelta", err)
	}

	after := snapshotChain(c, "base-a")
	if !after.basePresent["base-a"] {
		t.Fatal("old baseline disappeared from the chain after a failed merge")
	}
	if after.baseMerged["base-a"] {
		t.Fatal("old baseline must not be marked merged by a failed merge")
	}
	if after.chainSize != before.chainSize {
		t.Fatalf("chain size = %d, want %d (unchanged)", after.chainSize, before.chainSize)
	}
	if n := countZeroBases(after.bases); n != 0 {
		t.Fatalf("chain has %d phantom zero-value baselines after a failed merge", n)
	}
}

// TestMergeConflictLeavesChainUnchanged asserts that re-merging an already
// merged base fails with ErrMergeConflict and changes nothing.
func TestMergeConflictLeavesChainUnchanged(t *testing.T) {
	c := compaction.NewChain()
	if _, err := c.Add("base-a", mergeNow); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Merge(context.Background(), "base-a", "delta-a", mergeNow); err != nil {
		t.Fatal(err)
	}
	before := snapshotChain(c, "base-a", "base-base-a-delta-a", "base-base-a-delta-b")

	_, err := c.Merge(context.Background(), "base-a", "delta-b", mergeNow)
	if !errors.Is(err, compaction.ErrMergeConflict) {
		t.Fatalf("merge err = %v, want ErrMergeConflict", err)
	}

	after := snapshotChain(c, "base-a", "base-base-a-delta-a", "base-base-a-delta-b")
	if !after.basePresent["base-a"] {
		t.Fatal("old baseline disappeared from the chain after a conflicting merge")
	}
	if !after.baseMerged["base-a"] {
		t.Fatal("old baseline must stay merged after a conflicting merge")
	}
	if after.basePresent["base-base-a-delta-b"] {
		t.Fatal("second merged baseline must not exist after a conflicting merge")
	}
	if after.chainSize != before.chainSize {
		t.Fatalf("chain size = %d, want %d (unchanged)", after.chainSize, before.chainSize)
	}
	if n := countZeroBases(after.bases); n != 0 {
		t.Fatalf("chain has %d phantom zero-value baselines after a conflicting merge", n)
	}
}

// TestMergeMissingBaseReturnsEmptyChain asserts the missing-base path errors
// and leaves the chain empty.
func TestMergeMissingBaseReturnsEmptyChain(t *testing.T) {
	c := compaction.NewChain()

	_, err := c.Merge(context.Background(), "missing", "delta-a", mergeNow)
	if !errors.Is(err, compaction.ErrEmptyChain) {
		t.Fatalf("merge err = %v, want ErrEmptyChain", err)
	}
	if got := len(c.Bases()); got != 0 {
		t.Fatalf("chain size = %d, want 0", got)
	}
}

// TestFailedMergeDoesNotBlockSubsequentMerge verifies that after a failed
// merge the chain is not corrupted: the same base can still be merged with a
// valid delta and produces the expected result.
func TestFailedMergeDoesNotBlockSubsequentMerge(t *testing.T) {
	c := compaction.NewChain()
	if _, err := c.Add("base-a", mergeNow); err != nil {
		t.Fatal(err)
	}

	if _, err := c.Merge(context.Background(), "base-a", "corrupt", mergeNow); !errors.Is(err, compaction.ErrInvalidDelta) {
		t.Fatalf("first merge err = %v, want ErrInvalidDelta", err)
	}

	merged, err := c.Merge(context.Background(), "base-a", "delta-a", mergeNow)
	if err != nil {
		t.Fatalf("second merge = %v, want nil", err)
	}
	if merged.Parent != "base-a" {
		t.Fatalf("merged parent = %q, want base-a", merged.Parent)
	}

	base, ok := c.Base("base-a")
	if !ok || !base.Merged {
		t.Fatalf("old base after recovery merge = %+v ok=%v", base, ok)
	}
	if got := len(c.Bases()); got != 2 {
		t.Fatalf("chain size = %d, want 2", got)
	}
	if n := countZeroBases(c.Bases()); n != 0 {
		t.Fatalf("chain has %d phantom zero-value baselines after recovery", n)
	}
}
