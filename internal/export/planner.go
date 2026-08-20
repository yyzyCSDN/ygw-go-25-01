package export

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrExportConflict = errors.New("export: snapshot already being exported")
	ErrExportFenced   = errors.New("export: stale export generation")
)

// Plan is one sealed export of a snapshot chain.
type Plan struct {
	ID           string
	SnapshotID   string
	Generation   uint64
	SealedAt     time.Time
	ManifestHash string
}

// Planner prevents two concurrent exports of the same snapshot and seals an
// export manifest with a monotonic export generation.
type Planner struct {
	mu        sync.Mutex
	active    map[string]uint64
	sealed    map[string]Plan
	ordered   []string
	generator uint64
}

func NewPlanner() *Planner {
	return &Planner{
		active:  make(map[string]uint64),
		sealed:  make(map[string]Plan),
	}
}

// Begin starts an export for snapshotID and returns an export generation.
func (p *Planner) Begin(snapshotID string, now time.Time) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.active[snapshotID]; exists {
		return 0, ErrExportConflict
	}
	p.generator++
	p.active[snapshotID] = p.generator
	return p.generator, nil
}

// Seal records the sealed export manifest only when generation is current.
func (p *Planner) Seal(snapshotID string, generation uint64, manifestHash string, now time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	current, exists := p.active[snapshotID]
	if !exists || current != generation {
		return ErrExportFenced
	}
	if _, already := p.sealed[snapshotID]; already {
		return ErrExportConflict
	}
	plan := Plan{
		ID:           snapshotID + "-export",
		SnapshotID:   snapshotID,
		Generation:   generation,
		SealedAt:     now.UTC(),
		ManifestHash: manifestHash,
	}
	p.sealed[snapshotID] = plan
	p.ordered = append(p.ordered, snapshotID)
	delete(p.active, snapshotID)
	return nil
}

func (p *Planner) Plan(snapshotID string) (Plan, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	plan, exists := p.sealed[snapshotID]
	return plan, exists
}

func (p *Planner) Snapshot() []Plan {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := make([]Plan, 0, len(p.ordered))
	for _, snapshotID := range p.ordered {
		result = append(result, p.sealed[snapshotID])
	}
	sort.Slice(result, func(i, j int) bool { return result[i].SnapshotID < result[j].SnapshotID })
	return result
}

func (p *Planner) Active() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]string, 0, len(p.active))
	for snapshotID := range p.active {
		ids = append(ids, snapshotID)
	}
	sort.Strings(ids)
	return ids
}

func (p *Planner) Sealable(snapshotID string, generation uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	current, exists := p.active[snapshotID]
	return exists && current == generation
}

// IsActive reports whether an export for the snapshot is still in flight.
func (p *Planner) IsActive(snapshotID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, exists := p.active[snapshotID]
	return exists
}
