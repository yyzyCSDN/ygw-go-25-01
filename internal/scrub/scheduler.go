package scrub

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrUnknownTarget = errors.New("scrub: unknown target")
	ErrAlreadyScrubbed = errors.New("scrub: already scrubbed")
)

// Record is one completed scrub pass for a target.
type Record struct {
	Target     string
	Generation uint64
	Corrupted  []string
	FinishedAt time.Time
}

// Scheduler tracks scrub passes per target and the set of corrupted digests
// that are awaiting re-verification.
type Scheduler struct {
	mu       sync.Mutex
	records  map[string]Record
	corrupt  map[string]string
}

func NewScheduler() *Scheduler {
	return &Scheduler{
		records: make(map[string]Record),
		corrupt: make(map[string]string),
	}
}

func (s *Scheduler) Record(target string, generation uint64, corrupted []string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[target] = Record{
		Target:     target,
		Generation: generation,
		Corrupted:  append([]string(nil), corrupted...),
		FinishedAt: now.UTC(),
	}
	for _, digest := range corrupted {
		s.corrupt[digest] = target
	}
}

func (s *Scheduler) RecordFor(target string) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, exists := s.records[target]
	return record, exists
}

func (s *Scheduler) CorruptedDigests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]string, 0, len(s.corrupt))
	for digest := range s.corrupt {
		result = append(result, digest)
	}
	sort.Strings(result)
	return result
}

func (s *Scheduler) Clear(digest string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.corrupt[digest]; !exists {
		return false
	}
	delete(s.corrupt, digest)
	return true
}
