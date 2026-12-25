package phx

import (
	"net/url"
	"sync"
	"testing"
	"time"
)

func newTestChannel() *Channel {
	endPoint, _ := url.Parse("ws://localhost/socket")
	return NewSocket(endPoint).Channel("topic", nil)
}

func TestACallbackGetsEventsInOrder(t *testing.T) {
	c := newTestChannel()
	const n = 5000
	var got []int
	done := make(chan struct{})
	c.On("event", func(payload any) {
		got = append(got, payload.(int))
		if len(got) == n {
			close(done)
		}
	})
	for i := 0; i < n; i++ {
		c.trigger("event", 0, i)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("not every event arrived")
	}
	for i, v := range got {
		if v != i {
			t.Fatalf("event %d came at place %d", v, i)
		}
	}
}

// A callback that takes long holds up neither the others nor the reader.
func TestASlowCallbackHoldsUpOnlyItself(t *testing.T) {
	c := newTestChannel()
	release := make(chan struct{})
	defer close(release)
	c.On("event", func(any) { <-release })
	var fast sync.WaitGroup
	fast.Add(2)
	c.On("event", func(any) { fast.Done() })
	c.trigger("event", 0, 1)
	c.trigger("event", 0, 2)
	done := make(chan struct{})
	go func() { fast.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a slow callback held up another")
	}
}
