package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/service"
)

func TestBandwidthHistoryNoAlias(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	for _, bytes := range []int64{10, 20, 30, 40} {
		if err := svc.AllowTransfer(bytes); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("retained-history-not-mutated", func(t *testing.T) {
		first := svc.BandwidthHistory()
		if err := svc.AllowTransfer(50); err != nil {
			t.Fatal(err)
		}
		if len(first) != 4 || first[0].Bytes != 10 || first[1].Bytes != 20 || first[2].Bytes != 30 || first[3].Bytes != 40 {
			t.Fatalf("retained history mutated by later tick: %+v", first)
		}
	})
}
