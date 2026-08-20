package attest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Entry is one tamper-evident attestation in the per-snapshot hash chain.
type Entry struct {
	SnapshotID string
	Sequence   uint64
	Digest     string
	RecordedAt time.Time
	Previous   string
	Hash       string
}

// Ledger keeps a hash-chained attestation history per snapshot.
type Ledger struct {
	mu       sync.Mutex
	next     uint64
	entries  []Entry
}

func New() *Ledger {
	return &Ledger{next: 1}
}

func (l *Ledger) Append(snapshotID, digest string, now time.Time) Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	previous := ""
	for index := len(l.entries) - 1; index >= 0; index-- {
		if l.entries[index].SnapshotID == snapshotID {
			previous = l.entries[index].Hash
			break
		}
	}
	entry := Entry{
		SnapshotID: snapshotID,
		Sequence:   l.next,
		Digest:     digest,
		RecordedAt: now.UTC(),
		Previous:   previous,
	}
	entry.Hash = hash(entry)
	l.next++
	l.entries = append(l.entries, entry)
	return entry
}

func (l *Ledger) Entries(snapshotID string) []Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	result := make([]Entry, 0)
	for _, entry := range l.entries {
		if entry.SnapshotID == snapshotID {
			result = append(result, entry)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Sequence < result[j].Sequence })
	return result
}

func (l *Ledger) Latest(snapshotID string) (Entry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var latest Entry
	found := false
	for _, entry := range l.entries {
		if entry.SnapshotID == snapshotID && (!found || entry.Sequence > latest.Sequence) {
			latest, found = entry, true
		}
	}
	return latest, found
}

// Restore appends attestations exactly as recovered from durable storage,
// preserving their recorded sequence, hashes and previous links.
func (l *Ledger) Restore(entries []Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, entry := range entries {
		if entry.Sequence >= l.next {
			l.next = entry.Sequence + 1
		}
		l.entries = append(l.entries, entry)
	}
	return nil
}

func (l *Ledger) Verify(snapshotID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	previous := ""
	for _, entry := range l.entries {
		if entry.SnapshotID != snapshotID {
			continue
		}
		if entry.Previous != previous || entry.Hash != hash(entry) {
			return false
		}
		previous = entry.Hash
	}
	return true
}

func hash(entry Entry) string {
	value := fmt.Sprintf("%s|%d|%s|%s|%s", entry.SnapshotID, entry.Sequence, entry.Digest, entry.RecordedAt.UTC().Format(time.RFC3339Nano), entry.Previous)
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
