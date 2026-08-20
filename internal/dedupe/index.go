package dedupe

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrUnknownFingerprint = errors.New("dedupe: unknown fingerprint")
	ErrAlreadyRegistered  = errors.New("dedupe: fingerprint already registered with a different digest")
)

// ChunkRecord is one deduplicated chunk registration.
type ChunkRecord struct {
	Fingerprint string
	Digest      string
	Refs        int
	Registered  time.Time
}

// Index tracks chunk fingerprints and their reference counts. The counts
// map is a shadow view updated only when a fingerprint is first registered.
type Index struct {
	mu      sync.Mutex
	records map[string]ChunkRecord
	counts  map[string]int
}

func New() *Index {
	return &Index{
		records: make(map[string]ChunkRecord),
		counts:  make(map[string]int),
	}
}

// Register adds a reference for the fingerprint, creating the record on first
// use. The same fingerprint must always map to the same digest.
func (x *Index) Register(fingerprint, digest string, now time.Time) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	record, exists := x.records[fingerprint]
	if exists && record.Digest != digest {
		return ErrAlreadyRegistered
	}
	if !exists {
		record = ChunkRecord{Fingerprint: fingerprint, Digest: digest, Registered: now.UTC()}
		x.counts[fingerprint] = 1
	} else {
		record.Refs++
	}
	x.records[fingerprint] = record
	return nil
}

func (x *Index) Refcount(fingerprint string) int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.counts[fingerprint]
}

// RecordCount returns the number of distinct registered fingerprints.
func (x *Index) RecordCount() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(x.records)
}

func (x *Index) Fingerprints() []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	result := make([]string, 0, len(x.records))
	for fingerprint := range x.records {
		result = append(result, fingerprint)
	}
	sort.Strings(result)
	return result
}

func (x *Index) Release(fingerprint string) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	record, exists := x.records[fingerprint]
	if !exists {
		return ErrUnknownFingerprint
	}
	record.Refs--
	if record.Refs <= 0 {
		delete(x.records, fingerprint)
		return nil
	}
	x.records[fingerprint] = record
	return nil
}
