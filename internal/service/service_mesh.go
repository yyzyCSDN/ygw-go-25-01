package service

import (
	"context"

	"example.com/backupmesh/internal/bandwidth"
	"example.com/backupmesh/internal/compaction"
	"example.com/backupmesh/internal/coverage"
	"example.com/backupmesh/internal/model"
	"example.com/backupmesh/internal/notify"
)

// Dedupe index ---------------------------------------------------------------

func (s *Service) DedupeRegister(fingerprint, digest string) error {
	return s.dedupeIndex.Register(fingerprint, digest, s.clock.Now())
}

func (s *Service) DedupeRefcount(fingerprint string) int {
	return s.dedupeIndex.Refcount(fingerprint)
}

func (s *Service) DedupeFingerprints() []string {
	return s.dedupeIndex.Fingerprints()
}

// Coverage planner -----------------------------------------------------------

func (s *Service) CoverageRegister(policy coverage.Policy) bool {
	return s.coveragePlanner.Register(policy)
}

func (s *Service) CoveragePolicyFor(policyID string) (coverage.Policy, bool) {
	return s.coveragePlanner.PolicyFor(policyID)
}

func (s *Service) CoverageProtected(snapshot model.Snapshot) bool {
	return s.coveragePlanner.Protected(snapshot)
}

// Compaction chain -----------------------------------------------------------

func (s *Service) CompactionAdd(id string) (compaction.Base, error) {
	return s.compactionChain.Add(id, s.clock.Now())
}

func (s *Service) MergeSnapshot(ctx context.Context, baseID, deltaID string) (compaction.Base, error) {
	return s.compactionChain.Merge(ctx, baseID, deltaID, s.clock.Now())
}

func (s *Service) CompactionBase(id string) (compaction.Base, bool) {
	return s.compactionChain.Base(id)
}

func (s *Service) CompactionBases() []compaction.Base {
	return s.compactionChain.Bases()
}

// Bandwidth limiter ----------------------------------------------------------

func (s *Service) AllowTransfer(bytes int64) error {
	return s.bandwidthLimiter.Allow(bytes, s.clock.Now())
}

func (s *Service) BandwidthHistory() []bandwidth.Tick {
	return s.bandwidthLimiter.History()
}

// BandwidthPeakTick returns the largest admitted tick in the current history,
// or zero when no tick has been recorded.
func (s *Service) BandwidthPeakTick() int64 {
	var peak int64
	for _, tick := range s.bandwidthLimiter.History() {
		if tick.Allowed && tick.Bytes > peak {
			peak = tick.Bytes
		}
	}
	return peak
}

// BandwidthWindowUsed returns the budget consumed in the current window.
func (s *Service) BandwidthWindowUsed() int64 {
	return s.bandwidthLimiter.Used()
}

func (s *Service) BandwidthUsed() int64 {
	return s.bandwidthLimiter.Used()
}

// Notification router --------------------------------------------------------

func (s *Service) NotifyRegister(sub notify.Subscriber) bool {
	return s.notifyRouter.Register(sub)
}

func (s *Service) NotifySubscribers(topic string) []notify.Subscriber {
	return s.notifyRouter.Subscribers(topic)
}

func (s *Service) NotifyDispatch(topic, event string, failSubscriberID string) error {
	return s.notifyRouter.Dispatch(topic, event, s.clock.Now(), func(sub notify.Subscriber) error {
		if failSubscriberID != "" && sub.ID == failSubscriberID {
			return notify.ErrUnknownSubscriber
		}
		return nil
	})
}

func (s *Service) NotifyDeliveries() []notify.Delivery {
	return s.notifyRouter.Deliveries()
}
