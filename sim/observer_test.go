package sim

import (
	"testing"

	"github.com/ethp2p/ethp2p/broadcast"
)

func TestObserverResetMessageScopesChunkVerdicts(t *testing.T) {
	obs := NewObserver()
	topicID := broadcast.TopicID("broadcast")
	obj0 := objectIDFromMessageID("msg-0")
	obj1 := objectIDFromMessageID("msg-1")

	obs.OnPublish(topicID, obj0, 100)
	obs.OnPieceSent(topicID, obj0, "peer-1", broadcast.SendWritten, 100)
	obs.OnPieceSent(topicID, obj1, "peer-2", broadcast.SendWritten, 50)
	obs.OnPieceRecv(topicID, obj0, "peer-1", broadcast.VerdictAccepted, 100)
	obs.OnPieceRecv(topicID, obj0, "peer-2", broadcast.VerdictInvalid, 100)
	obs.OnPieceRecv(topicID, obj1, "peer-3", broadcast.VerdictRedundant, 50)

	snap := obs.ResetMessage("msg-0")
	if snap.OriginSent != 100 {
		t.Fatalf("OriginSent=%d, want 100", snap.OriginSent)
	}
	if snap.RelaySent != 0 {
		t.Fatalf("RelaySent=%d, want 0", snap.RelaySent)
	}
	if snap.Chunks.Accepted != 1 || snap.Chunks.Invalid != 1 {
		t.Fatalf("msg0 chunks=%+v, want accepted=1 invalid=1", snap.Chunks)
	}
	if snap.Chunks.Redundant != 0 {
		t.Fatalf("msg0 chunks=%+v, want no msg1 verdicts", snap.Chunks)
	}

	remaining := obs.Reset()
	if remaining.OriginSent != 0 {
		t.Fatalf("remaining OriginSent=%d, want 0", remaining.OriginSent)
	}
	if remaining.RelaySent != 50 {
		t.Fatalf("remaining RelaySent=%d, want 50", remaining.RelaySent)
	}
	if remaining.Chunks.Redundant != 1 {
		t.Fatalf("remaining chunks=%+v, want redundant=1", remaining.Chunks)
	}
	if remaining.Chunks.Accepted != 0 || remaining.Chunks.Invalid != 0 {
		t.Fatalf("remaining chunks=%+v, want no msg0 verdicts", remaining.Chunks)
	}
}
