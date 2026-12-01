// Package eventbus implements the typed, bounded, non-blocking fan-out bus
// described in PROJECT.md §7.4.6.
//
// Design notes:
//
//   - A single Bus carries heterogeneous event types. Type safety comes from
//     typed Topic[E] handles: you cannot publish a FrameEvent to an Intent
//     topic, because the compile-time types would not match.
//   - Every subscriber owns its own buffered channel, so publishing fans out a
//     copy to each subscriber. A shared channel would load-balance instead.
//   - Publish never blocks. When a subscriber's buffer is full the event is
//     dropped for that subscriber and counted; the publisher continues.
//   - Subscriber channels are closed only by the bus (Bus.Close) or by the
//     subscriber itself (Subscription.Close). Consumers must never close them.
package eventbus

import (
	"sync"
	"sync/atomic"
)

// Topic is a typed handle for a named stream of events. Create topics once with
// NewTopic and share the value; it is immutable. Two topics with the same name
// and different element types are a programming error.
type Topic[E any] struct {
	name string
}

// NewTopic creates a topic handle. Names must be unique per bus and should be
// package-level constants to avoid accidental collisions.
func NewTopic[E any](name string) Topic[E] {
	if name == "" {
		panic("eventbus: topic name must not be empty")
	}
	return Topic[E]{name: name}
}

// Name returns the topic's wire name. Useful for metrics and logging.
func (t Topic[E]) Name() string { return t.name }

// subscriber is one live subscription: a buffered channel plus the delivery
// closure that type-asserts and performs the non-blocking send.
type subscriber struct {
	topic   string
	deliver func(any) bool
	closeFn func()
	once    sync.Once
}

// topicState groups every subscriber of one topic together with the drop
// counter for that topic.
type topicState struct {
	subs    map[*subscriber]struct{} // set keyed by identity
	dropped atomic.Uint64
}

// Bus is the fan-out hub. The zero value is not usable; call New.
type Bus struct {
	mu     sync.RWMutex
	topics map[string]*topicState
	closed bool
}

// New returns an empty bus ready for subscriptions.
func New() *Bus {
	return &Bus{topics: make(map[string]*topicState)}
}

// Subscription is a receive-only view of a topic. Read from C; call Close to
// detach early. After Close the channel is closed and drains any buffered
// events.
type Subscription[E any] struct {
	C   <-chan E
	bus *Bus
	sub *subscriber
}

// Subscribe attaches a new subscriber to t with a buffer of buf events and
// returns its receive channel. Subscribing to a closed bus yields an
// already-closed channel so consumers exit immediately.
func Subscribe[E any](b *Bus, t Topic[E], buf int) *Subscription[E] {
	if buf < 0 {
		panic("eventbus: negative subscription buffer")
	}

	ch := make(chan E, buf)

	sub := &subscriber{
		topic: t.name,
		deliver: func(ev any) bool {
			typed, ok := ev.(E)
			if !ok {
				// Only reachable if two topics share a name but not a type.
				return false
			}
			select {
			case ch <- typed:
				return true
			default:
				return false // full: drop rather than block
			}
		},
		closeFn: func() { close(ch) },
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		sub.once.Do(sub.closeFn)
		return &Subscription[E]{C: ch, bus: b, sub: sub}
	}

	ts := b.topics[t.name]
	if ts == nil {
		ts = &topicState{subs: make(map[*subscriber]struct{})}
		b.topics[t.name] = ts
	}
	ts.subs[sub] = struct{}{}

	return &Subscription[E]{C: ch, bus: b, sub: sub}
}

// PublishResult reports what happened during a single publish.
type PublishResult struct {
	Delivered int // subscribers that accepted the event
	Dropped   int // subscribers whose buffer was full
}

// Publish fans ev out to every subscriber of t. It never blocks. Publishers may
// ignore the result; Bus accounting surfaces drops in the RunSummary.
func Publish[E any](b *Bus, t Topic[E], ev E) PublishResult {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return PublishResult{}
	}
	ts := b.topics[t.name]
	if ts == nil {
		return PublishResult{}
	}

	var result PublishResult
	for sub := range ts.subs {
		if sub.deliver(ev) {
			result.Delivered++
		} else {
			result.Dropped++
			ts.dropped.Add(1)
		}
	}
	return result
}

// Dropped returns the number of events dropped for t because a subscriber's
// buffer was full. Read it at the end of a run to populate RunSummary.
func Dropped[E any](b *Bus, t Topic[E]) uint64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if ts := b.topics[t.name]; ts != nil {
		return ts.dropped.Load()
	}
	return 0
}

// Subscribers reports the current number of subscribers on t. Intended for
// tests and diagnostics.
func Subscribers[E any](b *Bus, t Topic[E]) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if ts := b.topics[t.name]; ts != nil {
		return len(ts.subs)
	}
	return 0
}

// Close detaches every subscriber and closes their channels. It is idempotent.
// Drop counters are retained so a RunSummary can be built after shutdown.
func (b *Bus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return
	}
	b.closed = true

	for _, ts := range b.topics {
		for sub := range ts.subs {
			sub.once.Do(sub.closeFn)
		}
		ts.subs = nil
	}
}

// Close detaches this subscription and closes its channel. It is safe to call
// more than once and safe to call after Bus.Close.
func (s *Subscription[E]) Close() {
	if s.bus == nil {
		return
	}
	s.bus.mu.Lock()
	defer s.bus.mu.Unlock()
	s.bus.removeLocked(s.sub)
}

func (b *Bus) removeLocked(sub *subscriber) {
	ts := b.topics[sub.topic]
	if ts == nil {
		return
	}
	if _, ok := ts.subs[sub]; !ok {
		return
	}
	delete(ts.subs, sub)
	sub.once.Do(sub.closeFn)
}
