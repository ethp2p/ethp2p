package broadcast

import (
	"slices"
	"sync"
)

// outState coalesces desired outbound channel and session control transitions
// plus queued chunk sends for one peer under a single leaf mutex (never held
// across QUIC I/O or channel sends).
type outState struct {
	mu             sync.Mutex
	closed         bool
	channels       map[ChannelID]*channelOut
	sessions       map[sessionKey]*sessionOut
	nextOrder      uint64
	lastChunkOrder uint64
	nextGen        uint64
	ctrlWake       chan struct{} // cap 1
	chunkWake      chan struct{} // cap 1
}

type channelOut struct{ want, announced, retire bool }

type sessionOut struct {
	pendingOpen *peerOpenSession
	openGen     uint64
	opening     bool
	open        bool
	streamReady bool
	routing     []byte
	closeStream bool
	close       bool
	order       uint64 // stable creation order for phase priority & fair chunk RR
	chunks      []peerSendChunk
}

func (o *outState) init() {
	if o.channels == nil {
		o.channels = make(map[ChannelID]*channelOut)
	}
	if o.sessions == nil {
		o.sessions = make(map[sessionKey]*sessionOut)
	}
	if o.ctrlWake == nil {
		o.ctrlWake = make(chan struct{}, 1)
	}
	if o.chunkWake == nil {
		o.chunkWake = make(chan struct{}, 1)
	}
}

func wake(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// syncLocal initializes Hello announcements and queues deltas for channels that
// appeared or disappeared while the peer handshake was in flight.
func (o *outState) syncLocal(announced, local []ChannelID) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	o.init()
	for _, id := range announced {
		if o.channels[id] == nil {
			o.channels[id] = &channelOut{want: true, announced: true}
		}
	}
	woke := false
	for _, id := range local {
		if !slices.Contains(announced, id) {
			o.announceLocked(id, true)
			woke = true
		}
	}
	for _, id := range announced {
		if !slices.Contains(local, id) {
			o.announceLocked(id, false)
			woke = true
		}
	}
	if woke {
		wake(o.ctrlWake)
	}
}

func (o *outState) announce(id ChannelID, present bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	o.init()
	o.announceLocked(id, present)
	wake(o.ctrlWake)
}

func (o *outState) announceLocked(id ChannelID, present bool) {
	c := o.channels[id]
	if c == nil {
		c = &channelOut{}
		o.channels[id] = c
	}
	if present {
		if c.announced && !c.want {
			c.retire = true
		}
		c.want = true
		return
	}
	c.want = false
	for key, session := range o.sessions {
		if key.channelID == id {
			session.routing = nil
		}
	}
}

func (o *outState) sessionLocked(key sessionKey) *sessionOut {
	o.init()
	so := o.sessions[key]
	if so == nil {
		o.nextOrder++
		so = &sessionOut{order: o.nextOrder}
		o.sessions[key] = so
	}
	return so
}

func drainChunkHandles(so *sessionOut) []ChunkHandle {
	if len(so.chunks) == 0 {
		return nil
	}
	removed := make([]ChunkHandle, len(so.chunks))
	for i, c := range so.chunks {
		removed[i] = c.handle
	}
	clear(so.chunks)
	so.chunks = nil
	return removed
}

func (o *outState) openSession(e peerOpenSession) {
	key := sessionKey{channelID: e.channelID, messageID: e.messageID}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	so := o.sessionLocked(key)
	clear(so.chunks)
	so.chunks = nil
	so.streamReady = false
	if so.close {
		// A fresh open replaces the closed generation for this key. If the
		// previous generation reached the writer, handleSessionOpen closes its
		// existing stream before installing the replacement.
		so.closeStream = false
		so.routing = nil
		so.close = false
	}
	so.pendingOpen = new(e)
	wake(o.ctrlWake)
}

func (o *outState) closeSession(key sessionKey) []ChunkHandle {
	o.mu.Lock()
	defer o.mu.Unlock()
	so := o.sessions[key]
	if so == nil {
		return nil
	}
	so.close = true
	so.streamReady = false
	removed := drainChunkHandles(so)
	wake(o.ctrlWake)
	return removed
}

func (o *outState) closeSessionStream(key sessionKey) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	so := o.sessions[key]
	if so == nil || so.close {
		return
	}
	so.closeStream = true
	wake(o.ctrlWake)
}

func (o *outState) setRouting(e peerSendRouting) bool {
	key := sessionKey{channelID: e.channelID, messageID: e.messageID}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return false
	}
	so := o.sessions[key]
	if so == nil {
		return false
	}
	if e.update == nil {
		e.update = []byte{}
	}
	so.routing = e.update
	wake(o.ctrlWake)
	return true
}

// nextCtrl returns the next control transition in 6-phase priority order.
func (o *outState) nextCtrl() (peerCtrlEvent, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return nil, false
	}

	// Phase 1: session closes (elided if the open never left this peer).
	for {
		key, so := o.firstSessionLocked(func(so *sessionOut) bool { return so.close })
		if so == nil {
			break
		}
		if !so.open && !so.opening {
			delete(o.sessions, key)
			continue
		}
		so.close = false
		so.open = false
		so.streamReady = false
		if so.pendingOpen == nil {
			delete(o.sessions, key)
		}
		return peerCloseSession(key), true
	}

	// Phase 2: channel unsubscribes.
	for id, out := range o.channels {
		if !out.want && !out.announced && !out.retire {
			delete(o.channels, id)
			continue
		}
		if out.retire || (!out.want && out.announced) {
			out.announced = false
			out.retire = false
			if !out.want {
				delete(o.channels, id)
			}
			return peerUnsubscribe{channelID: id}, true
		}
	}

	// Phase 3: channel subscribes.
	for id, out := range o.channels {
		if out.want && !out.announced {
			out.announced = true
			return peerSubscribe{channelID: id}, true
		}
	}

	// Phase 4: pending session opens.
	if _, so := o.firstSessionLocked(func(so *sessionOut) bool { return so.pendingOpen != nil }); so != nil {
		evt := *so.pendingOpen
		so.pendingOpen = nil
		so.opening = true
		so.open = true
		o.nextGen++
		so.openGen = o.nextGen
		evt.openGen = so.openGen
		return evt, true
	}

	// Phase 5: session stream closures (keep session entry for outbound chunks).
	if key, so := o.firstSessionLocked(func(so *sessionOut) bool { return so.closeStream && so.open }); so != nil {
		so.closeStream = false
		return peerCloseStream(key), true
	}

	// Phase 6: coalesced routing updates.
	if key, so := o.firstSessionLocked(func(so *sessionOut) bool { return so.routing != nil && so.open }); so != nil {
		evt := peerSendRouting{channelID: key.channelID, messageID: key.messageID, update: so.routing}
		so.routing = nil
		return evt, true
	}

	return nil, false
}

func (o *outState) markOpened(key sessionKey, gen uint64, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	so := o.sessions[key]
	if so == nil {
		return
	}
	so.opening = false
	if so.openGen != gen {
		return
	}
	if !ok {
		so.open = false
		so.streamReady = false
		return
	}
	if so.pendingOpen == nil && !so.close {
		so.streamReady = true
		if len(so.chunks) > 0 {
			wake(o.chunkWake)
		}
	}
}

func (o *outState) enqueueChunk(c peerSendChunk) bool {
	key := sessionKey{channelID: c.channelID, messageID: c.messageID}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return false
	}
	so := o.sessions[key]
	if so == nil || so.close {
		return false
	}
	so.chunks = append(so.chunks, c)
	if so.streamReady {
		wake(o.chunkWake)
	}
	return true
}

// nextChunk pops one chunk in fair round-robin order across ready sessions.
func (o *outState) nextChunk() (peerSendChunk, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || len(o.sessions) == 0 {
		return peerSendChunk{}, false
	}
	var wrappedOut, nextOut *sessionOut
	for _, so := range o.sessions {
		if !so.streamReady || so.opening || so.close || so.pendingOpen != nil || len(so.chunks) == 0 {
			continue
		}
		if wrappedOut == nil || so.order < wrappedOut.order {
			wrappedOut = so
		}
		if so.order > o.lastChunkOrder && (nextOut == nil || so.order < nextOut.order) {
			nextOut = so
		}
	}
	chosen := nextOut
	if chosen == nil {
		chosen = wrappedOut
	}
	if chosen == nil {
		return peerSendChunk{}, false
	}
	chunk := chosen.chunks[0]
	chosen.chunks[0] = peerSendChunk{}
	chosen.chunks = chosen.chunks[1:]
	if len(chosen.chunks) == 0 {
		chosen.chunks = nil
	}
	o.lastChunkOrder = chosen.order
	return chunk, true
}

func (o *outState) cancelChunks(key sessionKey, handles []ChunkHandle) []ChunkHandle {
	o.mu.Lock()
	defer o.mu.Unlock()
	so := o.sessions[key]
	if so == nil || len(so.chunks) == 0 || len(handles) == 0 {
		return nil
	}
	var removed []ChunkHandle
	kept := so.chunks[:0]
	for _, c := range so.chunks {
		if slices.Contains(handles, c.handle) {
			removed = append(removed, c.handle)
		} else {
			kept = append(kept, c)
		}
	}
	clear(so.chunks[len(kept):])
	if len(kept) == 0 {
		so.chunks = nil
	} else {
		so.chunks = kept
	}
	return removed
}

func (o *outState) dropSessionChunks(key sessionKey) []ChunkHandle {
	o.mu.Lock()
	defer o.mu.Unlock()
	so := o.sessions[key]
	if so == nil {
		return nil
	}
	return drainChunkHandles(so)
}

func (o *outState) close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.closed = true
	for _, so := range o.sessions {
		clear(so.chunks)
		so.chunks = nil
	}
	clear(o.sessions)
	clear(o.channels)
}

func (o *outState) counts() (channels, sessions int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.channels), len(o.sessions)
}

func (o *outState) firstSessionLocked(match func(*sessionOut) bool) (sessionKey, *sessionOut) {
	var key sessionKey
	var first *sessionOut
	for candidate, out := range o.sessions {
		if match(out) && (first == nil || out.order < first.order) {
			key, first = candidate, out
		}
	}
	return key, first
}
