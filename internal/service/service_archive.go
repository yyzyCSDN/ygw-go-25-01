package service

import (
	"context"
	"fmt"

	"example.com/backupmesh/internal/archive"
	"example.com/backupmesh/internal/attest"
	"example.com/backupmesh/internal/export"
	"example.com/backupmesh/internal/journal"
	"example.com/backupmesh/internal/model"
	"example.com/backupmesh/internal/scrub"
	"example.com/backupmesh/internal/syncpoint"
)

// Export planning ------------------------------------------------------------

func (s *Service) BeginExport(snapshotID string) (uint64, error) {
	return s.exportPlanner.Begin(snapshotID, s.clock.Now())
}

func (s *Service) SealExport(ctx context.Context, snapshotID string, generation uint64, manifestHash string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.exportPlanner.Seal(snapshotID, generation, manifestHash, s.clock.Now()); err != nil {
		return err
	}
	s.audit.Record("export-sealed", snapshotID, manifestHash, s.clock.Now())
	return nil
}

func (s *Service) ExportPlan(snapshotID string) (export.Plan, bool) {
	return s.exportPlanner.Plan(snapshotID)
}

func (s *Service) ExportPlans() []export.Plan {
	return s.exportPlanner.Snapshot()
}

func (s *Service) ExportActive() []string {
	return s.exportPlanner.Active()
}

// Attestation ledger ---------------------------------------------------------

func (s *Service) AppendAttestation(snapshotID, digest string) attest.Entry {
	entry := s.attestation.Append(snapshotID, digest, s.clock.Now())
	s.audit.Record("attestation", snapshotID, digest, s.clock.Now())
	return entry
}

func (s *Service) Attestations(snapshotID string) []attest.Entry {
	return s.attestation.Entries(snapshotID)
}

func (s *Service) LatestAttestation(snapshotID string) (attest.Entry, bool) {
	return s.attestation.Latest(snapshotID)
}

func (s *Service) VerifyAttestations(snapshotID string) bool {
	return s.attestation.Verify(snapshotID)
}

func (s *Service) RestoreAttestations(entries []attest.Entry) error {
	return s.attestation.Restore(entries)
}

// Archive tiers --------------------------------------------------------------

func (s *Service) PromoteChunk(digest string, snapshot model.Snapshot) error {
	if s.exportPlanner.IsActive(snapshot.ID) {
		return archive.ErrPromotionConflict
	}
	current, currentExists := s.catalog.Snapshot(snapshot.ID)
	if err := s.archiveTier.Promote(digest, snapshot, current, currentExists, s.clock.Now()); err != nil {
		return err
	}
	s.audit.Record("chunk-promoted", digest, snapshot.ID, s.clock.Now())
	return nil
}

func (s *Service) DemoteChunk(digest string) error {
	return s.archiveTier.Demote(digest)
}

func (s *Service) ArchiveTier(digest string) (string, bool) {
	return s.archiveTier.Tier(digest)
}

func (s *Service) ColdChunks() []string {
	return s.archiveTier.Snapshot()
}

// Scrub scheduler ------------------------------------------------------------

func (s *Service) RecordScrub(target string, generation uint64, corrupted []string) error {
	if _, err := s.journal.Append(journal.Entry{
		Generation: generation,
		Kind:       "scrub",
		SnapshotID: target,
		Operation:  "record-scrub",
		Detail:     fmt.Sprintf("%v", corrupted),
	}); err != nil {
		return err
	}
	s.scrubber.Record(target, generation, corrupted, s.clock.Now())
	return nil
}

func (s *Service) ScrubRecord(target string) (scrub.Record, bool) {
	return s.scrubber.RecordFor(target)
}

func (s *Service) CorruptedDigests() []string {
	return s.scrubber.CorruptedDigests()
}

func (s *Service) ClearCorrupt(digest string) bool {
	return s.scrubber.Clear(digest)
}

// Sync checkpoints -----------------------------------------------------------

func (s *Service) AdvanceSyncpoint(target string, offset, generation uint64) error {
	if err := s.syncpoints.Advance(target, offset, generation, s.clock.Now()); err != nil {
		return err
	}
	if _, err := s.journal.Append(journal.Entry{
		Generation: generation,
		Kind:       "syncpoint",
		SnapshotID: target,
		Operation:  "advance-syncpoint",
		Detail:     "checkpoint",
	}); err != nil {
		return err
	}
	return nil
}

func (s *Service) AdvanceSyncpoints(requests []syncpoint.AdvanceRequest) error {
	if err := s.syncpoints.AdvanceBatch(requests, s.clock.Now()); err != nil {
		return err
	}
	for _, request := range requests {
		if _, err := s.journal.Append(journal.Entry{
			Generation: request.Generation,
			Kind:       "syncpoint",
			SnapshotID: request.Target,
			Operation:  "advance-syncpoints",
			Detail:     "batch checkpoint",
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) Syncpoint(target string) (syncpoint.Point, bool) {
	return s.syncpoints.Point(target)
}

func (s *Service) Syncpoints() []syncpoint.Point {
	return s.syncpoints.Snapshot()
}
