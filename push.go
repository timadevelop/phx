package phx

import (
	"sync"
	"time"
)

type pushCallback func(response any)

type pushBinding struct {
	status   string
	callback pushCallback
}

// Push allows you to send an Event to the server and easily monitor for replies, errors or timeouts.
// A Push is typically created by Channel.Join, Channel.Leave and Channel.Push.
type Push struct {
	// Event is the string event you want to push to the server.
	Event string

	// Payload is whatever payload you want to attach to the push. Must be JSON serializable.
	Payload any

	// Timeout is the time to wait for a reply before triggering a "timeout" event.
	Timeout time.Duration

	sendMu       sync.Mutex
	mu           sync.RWMutex
	channel      *Channel
	Ref          Ref
	timeoutTimer *time.Timer
	callbacks    []*pushBinding
	sent         bool
	bindingRef   Ref
	reply        any
}

// NewPush gets a new Push ready to send and allows you to attach event handlers for replies, errors, timeouts.
func NewPush(channel *Channel, event string, payload any, timeout time.Duration) *Push {
	return &Push{
		channel:   channel,
		Event:     event,
		Payload:   payload,
		Timeout:   timeout,
		Ref:       0,
		callbacks: make([]*pushBinding, 0, 3),
	}
}

// Send will actually push the event to the server.
func (p *Push) Send() error {
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	p.mu.Lock()
	p.resetLocked()
	ref := p.channel.socket.MakeRef()
	p.Ref = ref
	// Install the reply binding before the transport can deliver a response.
	// Both completion paths belong to this attempt, not a later rejoin.
	p.bindingRef = p.channel.OnRef(ref, string(ReplyEvent), func(payload any) {
		p.complete(ref, payload)
	})
	p.timeoutTimer = time.AfterFunc(p.Timeout, func() {
		p.complete(ref, map[string]any{"status": "timeout", "response": nil})
	})
	p.mu.Unlock()

	err := p.channel.socket.PushMessage(Message{
		Topic:   p.channel.topic,
		Event:   p.Event,
		Payload: p.Payload,
		Ref:     ref,
		JoinRef: p.channel.JoinRef(),
	})
	if err != nil {
		p.complete(ref, nil)
		return err
	}
	p.mu.Lock()
	if p.Ref == ref {
		p.sent = true
	}
	p.mu.Unlock()

	return nil
}

func (p *Push) IsSent() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.sent
}

// Reference returns the current send reference safely during a rejoin.
func (p *Push) Reference() Ref {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.Ref
}

// Receive registers the given event handler for the given status.
// Built in Events such as Join, Leave will respond with "ok", "error" and "timeout".
// Custom event handlers (handle_in/3) in your Channel on the server can respond with any string event they want.
// If a custom event handler (handle_in/3) does not reply (returns :noreply) then the only events that will trigger
// here are "error" and "timeout".
func (p *Push) Receive(status string, callback pushCallback) {
	p.mu.Lock()
	p.callbacks = append(p.callbacks, &pushBinding{status: status, callback: callback})
	replyStatus, response, ok := p.deconstructPayload(p.reply)
	p.mu.Unlock()
	if ok && replyStatus == status {
		callback(response)
	}
}

func (p *Push) deconstructPayload(payload any) (status string, response any, ok bool) {
	m, ok := payload.(map[string]any)
	if !ok {
		return
	}
	statusRaw, ok := m["status"]
	if !ok {
		return
	}
	status, ok = statusRaw.(string)
	if !ok {
		return
	}
	response, ok = m["response"]
	if !ok {
		return
	}

	return
}

func (p *Push) trigger(status string, response any) {
	p.mu.Lock()
	p.reply = map[string]any{"status": status, "response": response}
	callbacks := append([]*pushBinding(nil), p.callbacks...)
	p.mu.Unlock()
	for _, callback := range callbacks {
		if callback.status == status {
			go callback.callback(response)
		}
	}
}

func (p *Push) cancelTimeout() {
	if p.timeoutTimer != nil {
		p.timeoutTimer.Stop()
		p.timeoutTimer = nil
	}
}

// complete accepts at most one reply, timeout or send failure per attempt.
// A stopped timer or queued reply from an older attempt cannot retire a rejoin.
func (p *Push) complete(ref Ref, payload any) {
	p.mu.Lock()
	if p.Ref != ref || p.bindingRef == 0 {
		p.mu.Unlock()
		return
	}
	p.cancelTimeout()
	p.channel.Off(p.bindingRef)
	p.bindingRef = 0
	p.reply = payload
	callbacks := append([]*pushBinding(nil), p.callbacks...)
	p.mu.Unlock()
	status, response, ok := p.deconstructPayload(payload)
	if !ok {
		return
	}
	for _, callback := range callbacks {
		if callback.status == status {
			go callback.callback(response)
		}
	}
}

// reset this push so that it will no longer timeout and won't process messages from the server.
func (p *Push) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resetLocked()
}

func (p *Push) resetLocked() {
	p.cancelTimeout()
	if p.bindingRef != 0 {
		p.channel.Off(p.bindingRef)
	}
	p.bindingRef = 0
	p.Ref = 0
	p.sent = false
	p.reply = nil
}
