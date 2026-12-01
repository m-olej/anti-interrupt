package eventbus

import (
	"sync"
	"testing"
	"time"
)

type testEvent struct{ n int }

var (
	topicA = NewTopic[testEvent]("a")
	topicB = NewTopic[testEvent]("b")
)

func TestPublishFansOutToAllSubscribers(t *testing.T) {
	b := New()
	defer b.Close()

	first := Subscribe(b, topicA, 4)
	second := Subscribe(b, topicA, 4)

	res := Publish(b, topicA, testEvent{n: 1})
	if res.Delivered != 2 || res.Dropped != 0 {
		t.Fatalf("expected 2 delivered, got %+v", res)
	}

	for i, sub := range []*Subscription[testEvent]{first, second} {
		select {
		case ev := <-sub.C:
			if ev.n != 1 {
				t.Fatalf("subscriber %d got %+v", i, ev)
			}
		case <-time.After(time.Second):
			t.Fatalf("subscriber %d received nothing", i)
		}
	}
}

func TestPublishIsTopicScoped(t *testing.T) {
	b := New()
	defer b.Close()

	onA := Subscribe(b, topicA, 1)
	onB := Subscribe(b, topicB, 1)

	Publish(b, topicA, testEvent{n: 7})

	select {
	case ev := <-onA.C:
		if ev.n != 7 {
			t.Fatalf("topic A got %+v", ev)
		}
	default:
		t.Fatal("topic A subscriber received nothing")
	}

	select {
	case ev := <-onB.C:
		t.Fatalf("topic B subscriber unexpectedly received %+v", ev)
	default:
	}
}

func TestPublishNeverBlocksAndCountsDrops(t *testing.T) {
	b := New()
	defer b.Close()

	// Buffer of one, no consumer: the second publish must be dropped.
	sub := Subscribe(b, topicA, 1)

	if res := Publish(b, topicA, testEvent{n: 1}); res.Delivered != 1 {
		t.Fatalf("first publish: %+v", res)
	}

	done := make(chan PublishResult, 1)
	go func() { done <- Publish(b, topicA, testEvent{n: 2}) }()

	select {
	case res := <-done:
		if res.Dropped != 1 || res.Delivered != 0 {
			t.Fatalf("second publish: %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("Publish blocked on a full buffer")
	}

	if got := Dropped(b, topicA); got != 1 {
		t.Fatalf("expected 1 drop recorded, got %d", got)
	}

	// Drain and confirm the first event is intact.
	if ev := <-sub.C; ev.n != 1 {
		t.Fatalf("expected buffered event 1, got %+v", ev)
	}
}

func TestCloseClosesSubscriberChannels(t *testing.T) {
	b := New()
	sub := Subscribe(b, topicA, 1)
	Publish(b, topicA, testEvent{n: 1})

	b.Close()
	b.Close() // idempotent

	// Buffered event is still drainable, then the channel is closed.
	if ev, ok := <-sub.C; !ok || ev.n != 1 {
		t.Fatalf("expected buffered event then closed, got %+v ok=%v", ev, ok)
	}
	if _, ok := <-sub.C; ok {
		t.Fatal("expected closed channel")
	}

	// Publishing after close must not panic or deliver.
	if res := Publish(b, topicA, testEvent{n: 2}); res.Delivered != 0 {
		t.Fatalf("publish after close: %+v", res)
	}

	// Subscribing to a closed bus yields a closed channel.
	late := Subscribe(b, topicA, 1)
	if _, ok := <-late.C; ok {
		t.Fatal("expected late subscription to be closed")
	}
}

func TestSubscriptionCloseDetaches(t *testing.T) {
	b := New()
	defer b.Close()

	sub := Subscribe(b, topicA, 1)
	if got := Subscribers(b, topicA); got != 1 {
		t.Fatalf("expected 1 subscriber, got %d", got)
	}

	sub.Close()
	sub.Close() // idempotent

	if got := Subscribers(b, topicA); got != 0 {
		t.Fatalf("expected 0 subscribers after close, got %d", got)
	}
	if _, ok := <-sub.C; ok {
		t.Fatal("expected closed channel")
	}

	if res := Publish(b, topicA, testEvent{n: 1}); res.Delivered != 0 {
		t.Fatalf("publish after unsubscribe: %+v", res)
	}
}

// TestConcurrentLifecycle exercises subscribe/publish/close from many
// goroutines; run with -race to catch send-on-closed and map races.
func TestConcurrentLifecycle(t *testing.T) {
	b := New()

	var wg sync.WaitGroup

	// Publishers.
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				Publish(b, topicA, testEvent{n: i})
				Publish(b, topicB, testEvent{n: i})
			}
		}()
	}

	// Consumers that subscribe, drain briefly and unsubscribe.
	for c := 0; c < 4; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sub := Subscribe(b, topicA, 8)
			defer sub.Close()
			deadline := time.After(50 * time.Millisecond)
			for {
				select {
				case _, ok := <-sub.C:
					if !ok {
						return
					}
				case <-deadline:
					return
				}
			}
		}()
	}

	time.AfterFunc(40*time.Millisecond, b.Close)
	wg.Wait()
}
