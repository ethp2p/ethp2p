package sim

import (
	"sync"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/identity"
)

type sessionKey struct {
	topicID  broadcast.TopicID
	objectID broadcast.ObjectID
}

type roleBytes struct {
	origin int
	relay  int
}

// ChunkStats holds per-node piece reception verdict counts.
type ChunkStats struct {
	Accepted  int
	Redundant int
	Invalid   int
}

// Observer implements broadcast.Observer, tracking bytes sent bucketed by
// session role (origin vs relay) and piece reception verdicts, scoped per object.
type Observer struct {
	mu               sync.RWMutex
	origins          map[sessionKey]bool
	originSent       int
	relaySent        int
	sentByObject     map[broadcast.ObjectID]roleBytes
	verdictsByObject map[broadcast.ObjectID][3]int // indexed by Verdict iota
}

var _ broadcast.Observer = (*Observer)(nil)

func NewObserver() *Observer {
	return &Observer{
		origins:          make(map[sessionKey]bool),
		sentByObject:     make(map[broadcast.ObjectID]roleBytes),
		verdictsByObject: make(map[broadcast.ObjectID][3]int),
	}
}

func (o *Observer) OnPublish(topic broadcast.TopicID, id broadcast.ObjectID, _ int) {
	o.mu.Lock()
	o.origins[sessionKey{topicID: topic, objectID: id}] = true
	o.mu.Unlock()
}

func (o *Observer) OnPieceSent(topic broadcast.TopicID, id broadcast.ObjectID, _ identity.PeerID, _ broadcast.SendOutcome, bytes int) {
	o.mu.Lock()
	isOrigin := o.origins[sessionKey{topicID: topic, objectID: id}]
	rb := o.sentByObject[id]
	if isOrigin {
		o.originSent += bytes
		rb.origin += bytes
	} else {
		o.relaySent += bytes
		rb.relay += bytes
	}
	o.sentByObject[id] = rb
	o.mu.Unlock()
}

func (o *Observer) OnPieceRecv(_ broadcast.TopicID, id broadcast.ObjectID, _ identity.PeerID, verdict broadcast.Verdict, _ int) {
	o.mu.Lock()
	if int(verdict) < len([3]int{}) {
		verdicts := o.verdictsByObject[id]
		verdicts[verdict]++
		o.verdictsByObject[id] = verdicts
	}
	o.mu.Unlock()
}

func (o *Observer) OnDecoded(_ broadcast.TopicID, _ broadcast.ObjectID, _ int) {}

// Stats returns total payload bytes sent as origin and as relay.
func (o *Observer) Stats() (originSent, relaySent int) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.originSent, o.relaySent
}

// Chunks returns piece reception verdict counts aggregated across objects.
func (o *Observer) Chunks() ChunkStats {
	o.mu.RLock()
	defer o.mu.RUnlock()
	var verdicts [3]int
	for _, objVerdicts := range o.verdictsByObject {
		for i, count := range objVerdicts {
			verdicts[i] += count
		}
	}
	return chunkStatsFromVerdicts(verdicts)
}

// ObserverSnapshot holds a point-in-time snapshot of all observer counters.
type ObserverSnapshot struct {
	Chunks     ChunkStats
	OriginSent int
	RelaySent  int
}

// Reset snapshots all counters and zeros them.
func (o *Observer) Reset() ObserverSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	var verdicts [3]int
	for _, objVerdicts := range o.verdictsByObject {
		for i, count := range objVerdicts {
			verdicts[i] += count
		}
	}
	snap := ObserverSnapshot{
		Chunks:     chunkStatsFromVerdicts(verdicts),
		OriginSent: o.originSent,
		RelaySent:  o.relaySent,
	}
	clear(o.verdictsByObject)
	clear(o.sentByObject)
	o.originSent = 0
	o.relaySent = 0
	return snap
}

// ResetObject snapshots and zeros counters for one broadcast object.
func (o *Observer) ResetObject(id broadcast.ObjectID) ObserverSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	rb := o.sentByObject[id]
	snap := ObserverSnapshot{
		Chunks:     chunkStatsFromVerdicts(o.verdictsByObject[id]),
		OriginSent: rb.origin,
		RelaySent:  rb.relay,
	}
	delete(o.verdictsByObject, id)
	delete(o.sentByObject, id)
	o.originSent -= snap.OriginSent
	o.relaySent -= snap.RelaySent
	return snap
}

// ResetMessage snapshots and zeros counters for one simulation message ID.
func (o *Observer) ResetMessage(messageID string) ObserverSnapshot {
	return o.ResetObject(objectIDFromMessageID(messageID))
}

func chunkStatsFromVerdicts(verdicts [3]int) ChunkStats {
	return ChunkStats{
		Accepted:  verdicts[broadcast.VerdictAccepted],
		Redundant: verdicts[broadcast.VerdictRedundant],
		Invalid:   verdicts[broadcast.VerdictInvalid],
	}
}
