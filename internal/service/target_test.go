package service_test

import (
	"testing"
	"time"
	"example.com/backupmesh/internal/notify"
	"example.com/backupmesh/internal/service"
)

func TestNotifyMultiSubscriberNoDeadlock(t *testing.T) {
	now := time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)
	svc := service.New(4, fixedClock{now: now})
	svc.NotifyRegister(notify.Subscriber{ID: "sub-s1", Topic: "topic-s"})
	svc.NotifyRegister(notify.Subscriber{ID: "sub-s2", Topic: "topic-s"})
	done := make(chan error, 1)
	go func() {
		done <- svc.NotifyDispatch("topic-s", "e", "")
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("NotifyDispatch deadlocked on the second subscriber")
	}
	t.Run("both-subscribers-delivered", func(t *testing.T) {
		if deliveries := svc.NotifyDeliveries(); len(deliveries) != 2 {
			t.Fatalf("deliveries = %d, want 2", len(deliveries))
		}
	})
}
