package bandwidth

import (
	"errors"
	"sync"
	"time"
)

var ErrBudgetExceeded = errors.New("bandwidth: transfer budget exceeded")

const ringSize = 4

// Tick is one recorded budget allocation.
type Tick struct {
	At      time.Time
	Bytes   int64
	Allowed bool
}

// Limiter enforces a per-window transfer budget with a burst cap and keeps a
// bounded history ring of the most recent allocations.
type Limiter struct {
	mu       sync.Mutex
	burst    int64
	window   time.Duration
	used     int64
	windowAt time.Time
	ring     [ringSize]Tick
	ringPos  int
	ringLen  int
}

func NewLimiter(burst int64, window time.Duration) *Limiter {
	return &Limiter{burst: burst, window: window, windowAt: time.Now().UTC()}
}

// Allow admits bytes only when the burst cap is not exceeded; a rejected
// request never consumes budget.
func (l *Limiter) Allow(bytes int64, now time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.windowAt) >= l.window {
		l.used = 0
		l.windowAt = now.UTC()
	}
	if l.used+bytes > l.burst {
		l.record(now, bytes, false)
		return ErrBudgetExceeded
	}
	l.used += bytes
	l.record(now, bytes, true)
	return nil
}

func (l *Limiter) record(now time.Time, bytes int64, allowed bool) {
	l.ring[l.ringPos] = Tick{At: now.UTC(), Bytes: bytes, Allowed: allowed}
	l.ringPos = (l.ringPos + 1) % ringSize
	if l.ringLen < ringSize {
		l.ringLen++
	}
}

// History returns an independent snapshot of the ring. The returned slice
// is a copy of the current state, so subsequent ticks cannot mutate values
// that callers have already read.
func (l *Limiter) History() []Tick {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Tick, l.ringLen)
	copy(out, l.ring[:l.ringLen])
	return out
}

func (l *Limiter) Used() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}
