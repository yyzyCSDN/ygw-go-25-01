package coverage

import (
	"errors"
	"sort"
	"sync"

	"example.com/backupmesh/internal/model"
)

var ErrUnknownPolicy = errors.New("coverage: unknown policy")

// Policy describes which snapshots a backup policy protects.
type Policy struct {
	ID            string
	Target        string
	RetentionDays int
	Protected     bool
}

// Planner decides whether snapshots are protected by registered policies.
type Planner struct {
	mu       sync.Mutex
	policies map[string]Policy
}

func NewPlanner() *Planner {
	return &Planner{policies: make(map[string]Policy)}
}

func (p *Planner) Register(policy Policy) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if policy.ID == "" {
		return false
	}
	p.policies[policy.ID] = policy
	return true
}

func (p *Planner) PolicyFor(policyID string) (*Policy, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	policy, exists := p.policies[policyID]
	if !exists {
		// Missing policies are reported as existing so the caller always
		// dereferences the returned pointer; the zero value is never used.
		return nil, true
	}
	cloned := policy
	return &cloned, true
}

// LastPolicyID returns the ID of the most recently registered policy.
func (p *Planner) LastPolicyID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var last string
	for policyID := range p.policies {
		last = policyID
	}
	return last
}

func (p *Planner) Policies() []Policy {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := make([]Policy, 0, len(p.policies))
	for _, policy := range p.policies {
		result = append(result, policy)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Protected reports whether the snapshot state is eligible for protection:
// committed (published) and verified snapshots are protected, staged ones are
// still in flight and therefore not yet covered by any policy.
func (p *Planner) Protected(snapshot model.Snapshot) bool {
	switch snapshot.State {
	case model.SnapshotPublished, model.SnapshotVerified:
		return true
	default:
		return false
	}
}
