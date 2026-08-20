package compaction

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrEmptyChain    = errors.New("compaction: chain is empty")
	ErrMergeConflict = errors.New("compaction: merge conflict")
	ErrInvalidDelta  = errors.New("compaction: invalid delta")
)

// Base is one compacted baseline in a snapshot chain.
type Base struct {
	ID         string
	Parent     string
	Generation uint64
	MergedAt   time.Time
	Merged     bool
}

// Chain tracks compacted baselines and folds deltas into new bases.
type Chain struct {
	mu      sync.Mutex
	bases   map[string]Base
	ordered []string
	next    uint64
}

func NewChain() *Chain {
	return &Chain{bases: make(map[string]Base), next: 1}
}

// Add places a fresh baseline into the chain.
func (c *Chain) Add(id string, now time.Time) (Base, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id == "" {
		return Base{}, ErrInvalidDelta
	}
	if _, exists := c.bases[id]; exists {
		return Base{}, ErrMergeConflict
	}
	base := Base{ID: id, Parent: "", Generation: c.next, MergedAt: now.UTC()}
	c.next++
	c.bases[id] = base
	c.ordered = append(c.ordered, id)
	return base, nil
}

// Merge folds a delta onto a base and produces a new merged baseline. The
// delta is validated before any chain state changes. The caller's context is
// consulted before any state mutation: a cancelled context leaves the chain
// untouched and returns the context error, so the caller cannot mistake a
// cancelled compaction for a completed one.
func (c *Chain) Merge(ctx context.Context, baseID, deltaID string, now time.Time) (Base, error) {
	if err := ctx.Err(); err != nil {
		return Base{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	base, exists := c.bases[baseID]
	if !exists {
		return Base{}, ErrEmptyChain
	}
	if !validDelta(deltaID) {
		return Base{}, ErrInvalidDelta
	}
	if base.Merged {
		return Base{}, ErrMergeConflict
	}
	generation := c.next
	c.next++
	merged := Base{
		ID:         "base-" + baseID + "-" + deltaID,
		Parent:     baseID,
		Generation: generation,
		MergedAt:   now.UTC(),
	}
	c.bases[merged.ID] = merged
	c.ordered = append(c.ordered, merged.ID)
	base.Merged = true
	c.bases[baseID] = base
	return merged, nil
}

func validDelta(deltaID string) bool {
	return deltaID != "" && deltaID != "corrupt"
}

func (c *Chain) Base(id string) (Base, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	base, exists := c.bases[id]
	return base, exists
}

func (c *Chain) Bases() []Base {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([]Base, 0, len(c.ordered))
	for _, id := range c.ordered {
		result = append(result, c.bases[id])
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Generation < result[j].Generation })
	return result
}
