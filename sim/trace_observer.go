package sim

import (
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/identity"
)

// TracingObserver implements broadcast.Observer by writing compact
// event tuples to a shared TraceWriter while also tracking stats
// via an embedded Observer.
type TracingObserver struct {
	*Observer
	node int
	tw   *TraceWriter
}

var _ broadcast.Observer = (*TracingObserver)(nil)

func NewTracingObserver(nodeIdx int, tw *TraceWriter) *TracingObserver {
	return &TracingObserver{Observer: NewObserver(), node: nodeIdx, tw: tw}
}

func (o *TracingObserver) OnPublish(topic broadcast.TopicID, id broadcast.ObjectID, size int) {
	o.Observer.OnPublish(topic, id, size)
	o.tw.WriteEvent(time.Now(), o.node, "ss", string(topic), messageIDFromObjectID(id), 0, size)
}

func (o *TracingObserver) OnPieceSent(topic broadcast.TopicID, id broadcast.ObjectID, to identity.PeerID, outcome broadcast.SendOutcome, bytes int) {
	o.Observer.OnPieceSent(topic, id, to, outcome, bytes)
	o.tw.WriteEvent(time.Now(), o.node, "cs", to, string(topic), messageIDFromObjectID(id), bytes, int(outcome))
}

func (o *TracingObserver) OnPieceRecv(topic broadcast.TopicID, id broadcast.ObjectID, from identity.PeerID, verdict broadcast.Verdict, bytes int) {
	o.Observer.OnPieceRecv(topic, id, from, verdict, bytes)
	o.tw.WriteEvent(time.Now(), o.node, "cr", from, string(topic), messageIDFromObjectID(id), int(verdict), bytes)
}

func (o *TracingObserver) OnDecoded(topic broadcast.TopicID, id broadcast.ObjectID, size int) {
	o.Observer.OnDecoded(topic, id, size)
	o.tw.WriteEvent(time.Now(), o.node, "sd", string(topic), messageIDFromObjectID(id), size)
}
