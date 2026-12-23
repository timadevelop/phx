package phx

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// connectOnce opens a Websocket to a peer that runs serve on the first
// connection and refuses every later one, and tells closed when it ends.
func connectOnce(t *testing.T, writeTimeout time.Duration, serve func(*websocket.Conn)) (ws *Websocket, closed chan struct{}) {
	t.Helper()
	first := make(chan struct{}, 1)
	first <- struct{}{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-first:
		default:
			http.Error(w, "no link", http.StatusBadGateway)
			return
		}
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.UnderlyingConn().(*net.TCPConn).SetReadBuffer(4096)
		serve(conn)
	}))
	t.Cleanup(server.Close)

	endPoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	socket := NewSocket(endPoint)
	socket.Logger = NewNoopLogger()
	ws = NewWebsocket(socket)
	// Small buffers, so that a write waits for the peer soon. Not the default
	// dialer: it is shared, and dial writes to it.
	ws.Dialer = &websocket.Dialer{NetDial: func(network, address string) (net.Conn, error) {
		conn, err := net.Dial(network, address)
		if err == nil {
			_ = conn.(*net.TCPConn).SetWriteBuffer(4096)
		}
		return conn, err
	}}
	ws.writeTimeout = writeTimeout
	socket.Transport = ws
	closed = make(chan struct{}, 1)
	socket.OnClose(func() {
		select {
		case closed <- struct{}{}:
		default:
		}
	})
	if err := socket.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Disconnect() })
	for deadline := time.Now().Add(5 * time.Second); !ws.IsConnected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never connected")
		}
	}
	return ws, closed
}

// A peer that takes nothing, the link having stalled without closing: no
// Send waits for it, the ones that cannot be queued say so, the connection is
// given up, and the queue is empty for the joins on the next one.
func TestStalledConnectionNeverBlocksSendAndIsGivenUp(t *testing.T) {
	release := make(chan struct{})
	ws, closed := connectOnce(t, 500*time.Millisecond, func(*websocket.Conn) { <-release })
	defer close(release)

	message := make([]byte, 64*1024)
	refused := 0
	started := time.Now()
	for i := 0; i < messageQueueLength+500; i++ {
		if err := ws.Send(message); errors.Is(err, ErrQueueFull) {
			refused++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(started); took > 400*time.Millisecond {
		t.Fatalf("sending took %s: a Send waited for the stalled link", took)
	}
	if refused == 0 {
		t.Fatal("no Send was refused with the queue full")
	}

	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("the stalled connection was never given up")
	}
	if queued := len(ws.send); queued != 0 {
		t.Fatalf("%d messages still queued after the connection ended", queued)
	}
}

// slowConn takes every write, after a pause, and honours the deadline as a
// socket does.
type slowConn struct {
	net.Conn
	pause    time.Duration
	deadline time.Time
}

func (c *slowConn) SetWriteDeadline(t time.Time) error {
	c.deadline = t
	return nil
}

func (c *slowConn) Write(p []byte) (int, error) {
	time.Sleep(c.pause)
	if !c.deadline.IsZero() && time.Now().After(c.deadline) {
		return 0, os.ErrDeadlineExceeded
	}
	return c.Conn.Write(p)
}

// A slow link that keeps taking data is not a stalled one, however long a
// message takes: giving it up would send the same message again, for ever.
func TestSlowConnectionFinishesAMessageLongerThanTheTimeout(t *testing.T) {
	type result struct {
		size int
		err  error
	}
	got := make(chan result, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, data, err := conn.ReadMessage()
		got <- result{len(data), err}
	}))
	defer server.Close()
	conn, _, err := (&websocket.Dialer{NetDial: func(network, address string) (net.Conn, error) {
		conn, err := net.Dial(network, address)
		return &slowConn{Conn: conn, pause: 100 * time.Millisecond}, err
	}}).Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 16 chunks at 100 ms each, more than three times the timeout.
	ws := &Websocket{conn: conn, started: true, writeTimeout: 500 * time.Millisecond}
	message := make([]byte, 16*writeChunk)
	started := time.Now()
	if err := ws.writeToConn(message); err != nil {
		t.Fatalf("given up after %s: %v", time.Since(started), err)
	}
	if took := time.Since(started); took < 2*ws.writeTimeout {
		t.Fatalf("took %s, too fast to prove anything", took)
	}
	if r := <-got; r.err != nil || r.size != len(message) {
		t.Fatalf("got %d of %d bytes, %v", r.size, len(message), r.err)
	}
}

// A connection reset while messages wait fails the read and the write at the
// same moment. The socket goes on to the next connection either way.
func TestConnectionResetWhileSendingIsSurvived(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_, _, _ = conn.ReadMessage()
		_ = conn.UnderlyingConn().(*net.TCPConn).SetLinger(0)
		_ = conn.Close()
	}))
	defer server.Close()
	endPoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	socket := NewSocket(endPoint)
	socket.Logger = NewNoopLogger()
	socket.ReconnectAfterFunc = func(int) time.Duration { return time.Millisecond }
	ws := NewWebsocket(socket)
	ws.Dialer = &websocket.Dialer{}
	socket.Transport = ws
	opened := make(chan struct{}, 1000)
	socket.OnOpen(func() { opened <- struct{}{} })
	if err := socket.Connect(); err != nil {
		t.Fatal(err)
	}
	defer socket.Disconnect()

	message := make([]byte, 16*1024)
	for connection := 1; connection <= 10; connection++ {
		select {
		case <-opened:
		case <-time.After(10 * time.Second):
			t.Fatalf("no connection %d", connection)
		}
		for i := 0; i < 50; i++ {
			_ = ws.Send(message)
		}
	}
}
