package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/notify"
	"example.com/backupmesh/internal/service"
)

func TestNotifyDispatchPropagatesError(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	svc.NotifyRegister(notify.Subscriber{ID: "sub-fail", Topic: "topic-f"})
	svc.NotifyRegister(notify.Subscriber{ID: "sub-ok", Topic: "topic-f"})
	t.Run("handler-error-propagates", func(t *testing.T) {
		if err := svc.NotifyDispatch("topic-f", "e1", "sub-fail"); err == nil {
			t.Fatal("subscriber handler error must propagate")
		}
	})
	t.Run("no-delivery-recorded-for-failure", func(t *testing.T) {
		if deliveries := svc.NotifyDeliveries(); len(deliveries) != 0 {
			t.Fatalf("deliveries recorded despite handler failure: %+v", deliveries)
		}
	})
}
