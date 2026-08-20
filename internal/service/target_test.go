package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/coverage"
	"example.com/backupmesh/internal/service"
)

func TestCoverageUnknownPolicyNoPanic(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	t.Run("unknown-policy-no-panic", func(t *testing.T) {
		defer func() {
			if recovered := recover(); recovered != nil {
				t.Fatalf("CoveragePolicyFor panicked for an unknown policy: %v", recovered)
			}
		}()
		_, ok := svc.CoveragePolicyFor("never-registered")
		if ok {
			t.Fatal("unknown policy must not report a record")
		}
	})
	t.Run("registered-policy-ok", func(t *testing.T) {
		if !svc.CoverageRegister(coverage.Policy{ID: "policy-a", Target: "target-a", RetentionDays: 7}) {
			t.Fatal("register should succeed")
		}
		policy, ok := svc.CoveragePolicyFor("policy-a")
		if !ok || policy.ID != "policy-a" {
			t.Fatalf("policy = %+v ok=%v", policy, ok)
		}
	})
}
