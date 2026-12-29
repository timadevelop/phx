package phx

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type countingConn struct {
	net.Conn
	written *atomic.Int64
}

func (c countingConn) Write(b []byte) (int, error) {
	// Counted first: the peer may have the message before Write returns.
	c.written.Add(int64(len(b)))
	return c.Conn.Write(b)
}

// sendCompressed sends message at level on two connections, the second after a reconnect, and returns the bytes each
// took on the wire. The peer must get the message as it was sent.
func sendCompressed(t *testing.T, level int, message string) (sizes [2]int64) {
	t.Helper()
	got := make(chan string, 1)
	upgrader := websocket.Upgrader{EnableCompression: true}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			got <- string(data)
		}
	}))
	t.Cleanup(server.Close)
	endPoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	socket := NewSocket(endPoint)
	socket.Logger = NewNoopLogger()
	socket.ReconnectAfterFunc = func(int) time.Duration { return time.Millisecond }
	opened := make(chan struct{}, 2)
	socket.OnOpen(func() { opened <- struct{}{} })
	var written atomic.Int64
	ws := NewWebsocket(socket)
	ws.CompressionLevel = level
	ws.Dialer = &websocket.Dialer{EnableCompression: true, NetDial: func(network, address string) (net.Conn, error) {
		conn, err := net.Dial(network, address)
		return countingConn{conn, &written}, err
	}}
	socket.Transport = ws
	if err := socket.Connect(); err != nil {
		t.Fatal(err)
	}
	for i := range sizes {
		select {
		case <-opened:
		case <-time.After(5 * time.Second):
			t.Fatalf("connection %d did not open", i+1)
		}
		before := written.Load()
		if err := ws.Send([]byte(message)); err != nil {
			t.Fatal(err)
		}
		select {
		case data := <-got:
			if data != message {
				t.Fatalf("level %d: the peer got %d bytes that differ from the %d sent", level, len(data), len(message))
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("level %d: the message did not arrive", level)
		}
		sizes[i] = written.Load() - before
		if i == 0 {
			if err := socket.Reconnect(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return sizes
}

// The level holds on every connection, a reconnect's too. Without one, or with one flate does not have, messages go as
// they did.
func TestCompressionLevel(t *testing.T) {
	var records strings.Builder
	for i := 0; i < 60; i++ {
		fmt.Fprintf(&records, `{"id":%d,"time":"2026-10-21T10:00:%02d.%06dZ","motion":{"speed":%d,"rpm":%d},"power":{"amps":%d}},`, i, i, i*7919, i*3%130, i*977%9000, i*31%400)
	}
	message := records.String()
	unset := sendCompressed(t, 0, message)
	six := sendCompressed(t, 6, message)
	if six[0] >= unset[0] || six[1] >= unset[1] {
		t.Errorf("level 6 took %d bytes, the default %d: want fewer on both connections", six, unset)
	}
	if invalid := sendCompressed(t, 42, message); invalid != unset {
		t.Errorf("level 42 took %d bytes, want the default's %d", invalid, unset)
	}
	t.Logf("%d bytes: %d by default, %d at level 6", len(message), unset, six)
}
