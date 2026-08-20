package service_test

import (
	"context"
	"testing"
	"time"

	"example.com/backupmesh/internal/service"
)

func TestExportSealPublic(t *testing.T) {
	now := time.Date(2026, 8, 20, 10, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	generation, err := svc.BeginExport("snap-e")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.SealExport(context.Background(), "snap-e", generation, "hash-1"); err != nil {
		t.Fatal(err)
	}
	plan, ok := svc.ExportPlan("snap-e")
	if !ok || plan.ManifestHash != "hash-1" {
		t.Fatalf("plan = %+v ok=%v", plan, ok)
	}
}

func TestAttestationChainPublic(t *testing.T) {
	now := time.Date(2026, 8, 20, 10, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	svc.AppendAttestation("snap-a", "d1")
	svc.AppendAttestation("snap-a", "d2")
	if !svc.VerifyAttestations("snap-a") {
		t.Fatal("attestation chain should verify")
	}
	if len(svc.Attestations("snap-a")) != 2 {
		t.Fatalf("attestations = %d", len(svc.Attestations("snap-a")))
	}
}

func TestArchiveTierPublic(t *testing.T) {
	now := time.Date(2026, 8, 20, 10, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	handle, err := svc.BeginCapture(context.Background(), "snap-t", "node-a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.StageChunk(handle, 1, []byte("alpha")); err != nil {
		t.Fatal(err)
	}
	snapshot, err := svc.CommitCapture(handle, "", true, map[string]string{})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Chunks) == 0 {
		t.Fatal("snapshot has no chunks")
	}
	digest := snapshot.Chunks[0].Digest
	if err := svc.PromoteChunk(digest, snapshot); err != nil {
		t.Fatal(err)
	}
	if tier, _ := svc.ArchiveTier(digest); tier != "cold" {
		t.Fatalf("tier = %s", tier)
	}
}

func TestScrubRecordPublic(t *testing.T) {
	now := time.Date(2026, 8, 20, 10, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.RecordScrub("target-a", 1, []string{"c1"}); err != nil {
		t.Fatal(err)
	}
	record, ok := svc.ScrubRecord("target-a")
	if !ok || len(record.Corrupted) != 1 {
		t.Fatalf("record = %+v ok=%v", record, ok)
	}
	if digests := svc.CorruptedDigests(); len(digests) != 1 || digests[0] != "c1" {
		t.Fatalf("corrupted = %v", digests)
	}
}

func TestSyncpointPublic(t *testing.T) {
	now := time.Date(2026, 8, 20, 10, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	if err := svc.AdvanceSyncpoint("target-s", 10, 1); err != nil {
		t.Fatal(err)
	}
	point, ok := svc.Syncpoint("target-s")
	if !ok || point.Offset != 10 {
		t.Fatalf("point = %+v ok=%v", point, ok)
	}
}
