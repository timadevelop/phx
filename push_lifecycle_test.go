package phx

import (
	"errors"
	"net/url"
	"sync"
	"testing"
	"time"
)

type heldTransport struct {
	fakeTransport
	entered chan struct{}
	release chan struct{}
	err     error
}

func (f *heldTransport) Send([]byte) error {
	f.entered <- struct{}{}
	<-f.release
	return f.err
}

func heldPush(t *testing.T, timeout time.Duration) (*Push, *heldTransport) {
	t.Helper()
	socket := NewSocket(&url.URL{Scheme: "ws", Host: "example.com"})
	transport := &heldTransport{
		fakeTransport: fakeTransport{state: ConnectionOpen},
		entered:       make(chan struct{}, 1), release: make(chan struct{}),
	}
	socket.Transport = transport
	push := NewPush(socket.Channel("test", nil), "event", nil, timeout)
	t.Cleanup(func() { push.reset() })
	return push, transport
}

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("operation did not complete")
	}
}

func TestTimeoutDuringSendDoesNotLeaveBinding(t *testing.T) {
	push, transport := heldPush(t, 20*time.Millisecond)
	timedOut := make(chan struct{}, 1)
	push.Receive("timeout", func(any) { timedOut <- struct{}{} })
	sent := make(chan struct{})
	go func() { _ = push.Send(); close(sent) }()
	await(t, transport.entered)
	await(t, timedOut)
	close(transport.release)
	await(t, sent)
	if got := channelBindingsCount(push.channel); got != 2 {
		t.Fatalf("timeout left reply binding: got %d bindings, want 2 channel handlers", got)
	}
	late := make(chan struct{}, 1)
	push.Receive("timeout", func(any) { late <- struct{}{} })
	await(t, late)
}

func TestReplyDuringSendIsDelivered(t *testing.T) {
	push, transport := heldPush(t, time.Hour)
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(transport.release) }) }
	defer release()
	replied := make(chan struct{}, 1)
	push.Receive("ok", func(any) { replied <- struct{}{} })
	sent := make(chan struct{})
	go func() { _ = push.Send(); close(sent) }()
	await(t, transport.entered)
	push.channel.trigger(string(ReplyEvent), push.Ref, map[string]any{"status": "ok", "response": "reply"})
	await(t, replied)
	release()
	await(t, sent)
}

func TestOldCompletionDoesNotRetireResend(t *testing.T) {
	push, transport := heldPush(t, time.Hour)
	close(transport.release)
	if err := push.Send(); err != nil {
		t.Fatal(err)
	}
	await(t, transport.entered)
	oldRef := push.Reference()
	if err := push.Send(); err != nil {
		t.Fatal(err)
	}
	currentRef := push.Reference()
	push.complete(oldRef, map[string]any{"status": "timeout", "response": nil})
	push.complete(oldRef, map[string]any{"status": "ok", "response": "old"})
	if got := channelBindingsCount(push.channel); got != 3 {
		t.Fatalf("stale completion removed new binding: %d", got)
	}
	reply := make(chan any, 1)
	push.Receive("ok", func(value any) { reply <- value })
	push.complete(currentRef, map[string]any{"status": "ok", "response": "new"})
	select {
	case value := <-reply:
		if value != "new" {
			t.Fatalf("reply = %v", value)
		}
	case <-time.After(time.Second):
		t.Fatal("resend reply lost")
	}
}

func TestReceiveRacesWithCompletion(t *testing.T) {
	for i := 0; i < 100; i++ {
		push, transport := heldPush(t, time.Hour)
		close(transport.release)
		if err := push.Send(); err != nil {
			t.Fatal(err)
		}
		ref := push.Reference()
		start := make(chan struct{})
		called := make(chan struct{}, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			push.Receive("ok", func(any) {
				// Callback code may reenter the push without deadlocking.
				push.IsSent()
				push.Receive("error", func(any) {})
				called <- struct{}{}
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			push.complete(ref, map[string]any{"status": "ok", "response": nil})
		}()
		close(start)
		wg.Wait()
		await(t, called)
		push.complete(ref, map[string]any{"status": "timeout", "response": nil})
		if got := channelBindingsCount(push.channel); got != 2 {
			t.Fatalf("retained %d bindings", got)
		}
	}
}

func TestJoinRefAndSentDuringResend(t *testing.T) {
	socket := NewSocket(&url.URL{Scheme: "ws", Host: "example.com"})
	socket.Transport = &fakeTransport{state: ConnectionOpen}
	channel := socket.Channel("test", nil)
	push := NewPush(channel, "phx_join", nil, time.Hour)
	channel.setJoinPush(push)
	defer push.reset()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			_ = push.Send()
		}
	}()
	for i := 0; i < 1000; i++ {
		channel.JoinRef()
		push.IsSent()
	}
	await(t, done)
}

func TestFailedSendRemovesReplyBinding(t *testing.T) {
	push, transport := heldPush(t, time.Hour)
	transport.err = errors.New("write failed")
	close(transport.release)
	if err := push.Send(); !errors.Is(err, transport.err) {
		t.Fatalf("send error = %v", err)
	}
	if got := channelBindingsCount(push.channel); got != 2 {
		t.Fatalf("failed send retained reply binding: %d", got)
	}
}
