package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/model"
	"example.com/backupmesh/internal/service"
)

func TestCoverageUsesCommittedState(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	t.Run("published-snapshot-protected", func(t *testing.T) {
		snapshot := model.Snapshot{ID: "snap-p", Generation: 1, State: model.SnapshotPublished}
		if !svc.CoverageProtected(snapshot) {
			t.Fatal("published snapshot must be protected")
		}
	})
	t.Run("verified-snapshot-protected", func(t *testing.T) {
		snapshot := model.Snapshot{ID: "snap-v", Generation: 1, State: model.SnapshotVerified}
		if !svc.CoverageProtected(snapshot) {
			t.Fatal("verified snapshot must be protected")
		}
	})
}
