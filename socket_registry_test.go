package phx

import (
	"fmt"
	"net/url"
	"sync"
	"testing"
	"time"
)

func openSocket(t *testing.T) *Socket {
	t.Helper()
	socket := NewSocket(&url.URL{Scheme: "ws", Host: "example.com"})
	socket.Transport = &fakeTransport{state: ConnectionOpen}
	return socket
}

// Run with -race. A Channel registers socket callbacks and adds itself to the
// channel map, and callers do that from an OnOpen callback, which the socket
// dispatches while it is still ranging over that same map.
func TestChannelCreationDuringDispatch(t *testing.T) {
	socket := openSocket(t)
	for i := 0; i < 200; i++ {
		socket.OnOpen(func() {})
		socket.OnClose(func() {})
		socket.OnError(func(error) {})
		socket.OnMessage(func(Message) {})
	}

	var workers sync.WaitGroup
	start := make(chan struct{})
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			<-start
			for i := 0; i < 200; i++ {
				socket.Channel(fmt.Sprintf("topic:%d:%d", worker, i), nil)
			}
		}(worker)
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 100; i++ {
			socket.onConnOpen()
			socket.onConnClose()
			socket.callErrorCallbacks(nil)
			socket.onConnMessage([]byte(`["1","1","topic:0:0","phx_reply",{"status":"ok","response":{}}]`))
		}
	}()

	close(start)
	workers.Wait()
}

// Two callers asking for the same topic have to get the same channel: the
// second one would otherwise replace a channel the first is already joining.
func TestConcurrentChannelForSameTopicIsShared(t *testing.T) {
	for attempt := 0; attempt < 100; attempt++ {
		socket := openSocket(t)
		const topic = "car:telemetry:1"
		start := make(chan struct{})
		results := make(chan *Channel, 4)
		var callers sync.WaitGroup
		for caller := 0; caller < 4; caller++ {
			callers.Add(1)
			go func() {
				defer callers.Done()
				<-start
				results <- socket.Channel(topic, nil)
			}()
		}
		close(start)
		callers.Wait()
		close(results)

		first := <-results
		for channel := range results {
			if channel != first {
				t.Fatal("concurrent callers built separate channels for one topic")
			}
		}
		if registered, ok := socket.getChannel(topic); !ok || registered != first {
			t.Fatal("registered channel is not the one callers received")
		}
	}
}

// Run with -race. The heartbeat goroutine writes the outstanding ref, the
// transport goroutine replaces the heartbeat state on every open and close,
// and the reader goroutine reads both to route replies. Closing the message
// channel under that reader used to panic outright.
func TestHeartbeatStateAcrossReconnects(t *testing.T) {
	socket := openSocket(t)
	socket.HeartbeatInterval = time.Millisecond
	heartbeat := []byte(`["","1","phoenix","phx_reply",{"status":"ok","response":{}}]`)

	var workers sync.WaitGroup
	start := make(chan struct{})
	workers.Add(1)
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 300; i++ {
			socket.onConnOpen()
			socket.onConnClose()
		}
	}()
	for reader := 0; reader < 3; reader++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for i := 0; i < 300; i++ {
				socket.onConnMessage(heartbeat)
			}
		}()
	}

	close(start)
	workers.Wait()
	if ref := socket.heartbeatRef(); ref != 0 {
		t.Fatalf("stopped heartbeat left ref %v outstanding", ref)
	}
}
