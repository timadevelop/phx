package phx

import (
	"errors"
	"fmt"
	"github.com/gorilla/websocket"
	"net"
	"net/http"
	"net/url"
	"path"
	"sync"
	"time"
)

// ErrQueueFull is Send's error while the connection takes messages slower than they come. The message was not queued.
var ErrQueueFull = errors.New("send queue is full")

// Websocket is a Transport that connects to the server via Websockets. It is based on
// [gorilla.Websocket](https://pkg.go.dev/github.com/gorilla/websocket). The Dialer defaults to websocket.DefaultDialer.
type Websocket struct {
	Dialer  *websocket.Dialer
	Handler TransportHandler
	// CompressionLevel is the compress/flate level of the messages sent, on a connection that compresses them (see
	// Dialer.EnableCompression). 0, or a level flate does not have, leaves gorilla's default. Set it before Connect.
	CompressionLevel int

	conn            *websocket.Conn
	endPoint        *url.URL
	requestHeader   http.Header
	connectTimeout  time.Duration
	writeTimeout    time.Duration
	done            chan any
	close           chan bool
	reconnect       chan bool
	closeMsg        chan bool
	send            chan []byte
	connectionTries int
	mu              sync.RWMutex
	started         bool
	closing         bool
	reconnecting    bool
	waitingForClose bool
}

func NewWebsocket(handler TransportHandler) *Websocket {
	return &Websocket{
		Dialer:       websocket.DefaultDialer,
		Handler:      handler,
		writeTimeout: defaultWriteTimeout,
	}
}

// implements Transport

func (w *Websocket) Connect(endPoint *url.URL, requestHeader http.Header, connectTimeout time.Duration) error {
	if w.isStarted() {
		return errors.New("connect was already called")
	}

	// Copy the passed in endpoint so we can modify it
	newEndpoint := *endPoint

	newEndpoint.Path = path.Join(newEndpoint.Path, "websocket")

	if newEndpoint.Scheme == "" {
		if newEndpoint.Port() == "443" {
			newEndpoint.Scheme = "wss"
		} else {
			newEndpoint.Scheme = "ws"
		}
	} else if newEndpoint.Scheme == "http" {
		newEndpoint.Scheme = "ws"
	} else if newEndpoint.Scheme == "https" {
		newEndpoint.Scheme = "wss"
	}

	if newEndpoint.Scheme != "ws" && newEndpoint.Scheme != "wss" {
		return errors.New("invalid scheme for websocket transport, must be 'ws://' or 'wss://'")
	}

	w.endPoint = &newEndpoint
	w.requestHeader = requestHeader
	w.connectTimeout = connectTimeout

	w.startup()
	return nil
}

func (w *Websocket) Disconnect() error {
	if !w.isStarted() {
		return errors.New("not connected")
	}

	if w.connIsSet() {
		w.sendClose()
	} else {
		w.shutdown()
	}
	return nil
}

func (w *Websocket) Reconnect() error {
	if !w.isStarted() {
		return errors.New("not connected")
	}

	w.sendReconnect()
	return nil
}

func (w *Websocket) IsConnected() bool {
	return w.connIsReady()
}

func (w *Websocket) ConnectionState() ConnectionState {
	if w.connIsReady() {
		return ConnectionOpen
	} else if !w.isStarted() {
		return ConnectionClosed
	} else if w.isClosing() {
		return ConnectionClosing
	} else {
		return ConnectionConnecting
	}
}

func (w *Websocket) Send(msg []byte) error {
	if w.isClosing() {
		return errors.New("cannot Send when closing connection")
	}

	if !w.isStarted() {
		return errors.New("cannot Send when not connected or connecting")
	}

	// Never wait for room: on a stalled link that blocks the caller for as long
	// as the stall lasts, when it could keep the message instead.
	select {
	case w.send <- msg:
		return nil
	default:
		return ErrQueueFull
	}
}

func (w *Websocket) startup() {
	w.connectionTries = 0

	w.done = make(chan any)
	w.close = make(chan bool)
	w.closeMsg = make(chan bool)
	w.reconnect = make(chan bool)
	w.send = make(chan []byte, messageQueueLength)

	w.setReconnecting(false)
	w.setClosing(false)

	go w.connectionManager()
	go w.connectionWriter()
	go w.connectionReader()

	w.setStarted(true)
}

func (w *Websocket) shutdown() {
	//fmt.Println("shutdown")

	// Tell the goroutines to exit
	close(w.done)
	close(w.close)
	close(w.closeMsg)
	close(w.reconnect)
	close(w.send)

	w.setStarted(false)
	w.setReconnecting(false)
	w.setClosing(false)
}

func (w *Websocket) dial() error {
	w.Dialer.HandshakeTimeout = w.connectTimeout
	conn, _, err := w.Dialer.Dial(w.endPoint.String(), w.requestHeader)
	if err != nil {
		return err
	}
	//w.socket.Logger.Debugf("Connected conn: %+v\n\n", conn)
	//w.socket.Logger.Debugf("Connected resp: %+v\n", resp)

	if w.CompressionLevel != 0 {
		// An error is a level flate does not have: the connection keeps its default and works as before.
		_ = conn.SetCompressionLevel(w.CompressionLevel)
	}

	w.setConn(conn)
	w.setReconnecting(false)
	w.Handler.onConnOpen()

	return nil
}

func (w *Websocket) closeConn() {
	//fmt.Println("closeConn")

	// One copy throughout: the reader clears w.conn when a read fails, which can be in the middle of this.
	conn := w.currentConn()

	if conn != nil {
		// attempt to gracefully close the connection by sending a close websocket message
		data := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
		deadline := time.Now().Add(2 * time.Second)
		w.setWaitingForClose(true)
		err := conn.WriteControl(websocket.CloseMessage, data, deadline)
		if err == nil {
			// Wait for a close message to be received by `connectionReader`, or time out after 2 seconds
			w.setWaitingForClose(true)
			select {
			case <-w.closeMsg:
			case <-time.After(2 * time.Second):
			}
		}
		w.setWaitingForClose(false)
	}

	if conn != nil {
		err := conn.Close()
		// The reader closes a connection it failed to read from.
		if err != nil && !errors.Is(err, net.ErrClosed) {
			w.Handler.onConnError(err)
		}

		w.setConn(nil)
	}

	w.dropQueued()
	w.Handler.onConnClose()
	w.setClosing(false)
}

// dropQueued empties the send queue of a connection that ended. The server
// left the channels those messages are for with it, so it would refuse them on
// the next one, and a full queue would refuse the joins.
func (w *Websocket) dropQueued() {
	for {
		select {
		case <-w.send:
		default:
			return
		}
	}
}

func (w *Websocket) writeToConn(data []byte) error {
	if !w.connIsReady() {
		return errors.New("connection is not open")
	}
	conn := w.currentConn()
	if conn == nil {
		return errors.New("connection is not open")
	}

	// A link that stalls without closing blocks the write once the kernel's
	// buffer is full. The deadline moves on with every chunk, so it ends a
	// link that takes nothing, not a slow one that is still taking a message.
	progress := func() { _ = conn.SetWriteDeadline(time.Now().Add(w.writeTimeout)) }
	progress()
	writer, err := conn.NextWriter(websocket.TextMessage)
	if err != nil {
		return err
	}
	for len(data) > 0 {
		n := len(data)
		if n > writeChunk {
			n = writeChunk
		}
		progress()
		if _, err := writer.Write(data[:n]); err != nil {
			return err
		}
		data = data[n:]
	}
	progress()
	return writer.Close()
}

func (w *Websocket) readFromConn() ([]byte, error) {
	if !w.connIsReady() {
		return nil, errors.New("connection is not open")
	}

	conn := w.currentConn()
	if conn == nil {
		return nil, errors.New("connection is not open")
	}

	messageType, data, err := conn.ReadMessage()
	if err != nil {
		// Closed at once, so a write still waiting on it ends now, not while the next connection is up.
		_ = conn.Close()
		return nil, err
	}
	if messageType != websocket.TextMessage {
		return nil, errors.New(fmt.Sprint("Got unsupported websocket message type", messageType))
	}

	return data, nil
}

func (w *Websocket) connectionManager() {
	//fmt.Println("connectionManager started")
	//defer fmt.Println("connectionManager stopped")

	for {
		// Check if we have been told to finish
		select {
		case <-w.done:
			return
		default:
		}

		if !w.isClosing() && !w.connIsSet() {
			err := w.dial()
			if err != nil {
				w.Handler.onConnError(err)
				w.setReconnecting(true)
				w.connectionTries++
				delay := w.Handler.reconnectAfter(w.connectionTries)
				select {
				case <-w.done:
				case <-time.After(delay):
				}
				continue
			}
		}

		select {
		case <-w.done:
			return
		case <-w.close:
			w.closeConn()
			w.shutdown()
		case <-w.reconnect:
			w.closeConn()
		}
	}
}

func (w *Websocket) connectionWriter() {
	//fmt.Println("connectionWriter started")
	//defer fmt.Println("connectionWriter stopped")

	for {
		// Check if we have been told to finish
		select {
		case <-w.done:
			return
		default:
		}

		if !w.connIsReady() {
			time.Sleep(busyWait)
			continue
		}

		select {
		case <-w.done:
			return
		case data := <-w.send:
			// If there is a message to send, but we're not connected, then wait until we are.
			if !w.connIsReady() {
				time.Sleep(busyWait)
				continue
			}

			// Send the message
			err := w.writeToConn(data)

			// If there were any errors sending, then tell the connectionManager to reconnect
			if err != nil {
				w.Handler.onWriteError(err)
				w.sendReconnect()
				time.Sleep(busyWait)
				continue
			}
		}
	}
}

func (w *Websocket) connectionReader() {
	//fmt.Println("connectionReader started")
	//defer fmt.Println("connectionReader stopped")

	for {
		// Check if we have been told to finish
		select {
		case <-w.done:
			//fmt.Println("connectionReader stopping")
			return
		default:
		}

		// Wait until we're connected
		if !w.connIsReady() {
			time.Sleep(busyWait)
			continue
		}

		// Read the next message from the websocket. This blocks until there is a message or error
		data, err := w.readFromConn()

		// If there were any errors, tell the connectionManager to reconnect
		if err != nil {
			//fmt.Printf("read error %e %v\n", err, err)
			if websocket.IsCloseError(err, 1000) && w.isWaitingForClose() {
				// tell the connectionManager that we got the close message
				w.closeMsg <- true
			} else {
				w.Handler.onReadError(err)
				w.setConn(nil)
				w.sendReconnect()
			}

			time.Sleep(busyWait)
			continue
		}

		w.Handler.onConnMessage(data)
	}
}

func (w *Websocket) currentConn() *websocket.Conn {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.conn
}

func (w *Websocket) setStarted(started bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.started = started
}

func (w *Websocket) isStarted() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.started
}

func (w *Websocket) setClosing(closing bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closing = closing
}

func (w *Websocket) isClosing() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.closing
}

func (w *Websocket) sendClose() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closing == true {
		return
	}

	w.closing = true
	w.close <- true
}

func (w *Websocket) setReconnecting(reconnecting bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.reconnecting = reconnecting
}

func (w *Websocket) isReconnecting() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.reconnecting
}

func (w *Websocket) sendReconnect() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.reconnecting || w.closing {
		return
	}

	w.reconnecting = true
	w.reconnect <- true
}

func (w *Websocket) setConn(conn *websocket.Conn) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.conn = conn
}

func (w *Websocket) connIsSet() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.conn != nil
}

func (w *Websocket) connIsReady() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.started && !w.closing && !w.reconnecting && w.conn != nil
}

func (w *Websocket) setWaitingForClose(waitingForClose bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.waitingForClose = waitingForClose
}

func (w *Websocket) isWaitingForClose() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.waitingForClose
}
