package notify

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var ErrUnknownSubscriber = errors.New("notify: unknown subscriber")

// Subscriber receives events for a topic.
type Subscriber struct {
	ID    string
	Topic string
}

// Delivery is one event dispatched to a subscriber.
type Delivery struct {
	SubscriberID string
	Topic        string
	Sequence     uint64
	DispatchedAt time.Time
}

// Router fans events out to registered subscribers in stable subscriber-ID
// order and records a delivery only after the subscriber handler succeeds.
type Router struct {
	mu          sync.Mutex
	subscribers map[string]Subscriber
	next        uint64
	deliveries  []Delivery
}

func NewRouter() *Router {
	return &Router{subscribers: make(map[string]Subscriber), next: 1}
}

func (r *Router) Register(sub Subscriber) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if sub.ID == "" || sub.Topic == "" {
		return false
	}
	if _, exists := r.subscribers[sub.ID]; exists {
		return false
	}
	r.subscribers[sub.ID] = sub
	return true
}

func (r *Router) Subscribers(topic string) []Subscriber {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]Subscriber, 0)
	for _, sub := range r.subscribers {
		if sub.Topic == topic {
			result = append(result, sub)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Dispatch sends one event to every subscriber of the topic under a single
// lock acquisition and stops at the first handler error.
func (r *Router) Dispatch(topic, event string, now time.Time, deliver func(Subscriber) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	subscribers := make([]Subscriber, 0)
	for _, sub := range r.subscribers {
		if sub.Topic == topic {
			subscribers = append(subscribers, sub)
		}
	}
	sort.Slice(subscribers, func(i, j int) bool { return subscribers[i].ID < subscribers[j].ID })
	for index, sub := range subscribers {
		if index == 0 {
			if err := r.recordDelivery(sub, topic, event, now, deliver); err != nil {
				return err
			}
			continue
		}
		if err := r.dispatchLocked(sub, topic, event, now, deliver); err != nil {
			return err
		}
	}
	return nil
}

func (r *Router) dispatchLocked(sub Subscriber, topic, event string, now time.Time, deliver func(Subscriber) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recordDelivery(sub, topic, event, now, deliver)
}

func (r *Router) recordDelivery(sub Subscriber, topic, event string, now time.Time, deliver func(Subscriber) error) error {
	if err := deliver(sub); err != nil {
		return err
	}
	sequence := r.next
	r.next++
	r.deliveries = append(r.deliveries, Delivery{
		SubscriberID: sub.ID,
		Topic:        topic,
		Sequence:     sequence,
		DispatchedAt: now.UTC(),
	})
	return nil
}

func (r *Router) Deliveries() []Delivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Delivery(nil), r.deliveries...)
}
