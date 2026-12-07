package broadcast

import (
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/wire"
)

func TestDisplacedReaderCannotReleaseAlternate(t *testing.T) {
	var stopped wire.Code
	primary := &pieceReader{index: 0, cancel: func(code wire.Code) { stopped = code }}
	alternate := &pieceReader{index: 0, wake: make(chan struct{})}
	id := ObjectID{1}
	sess := &objSession{
		id: 1, objID: id, inFlightReaders: 2,
		readers: map[int]*pieceReservation{
			0: {owner: primary, alternate: alternate, until: time.Now().Add(-pieceReaderLease)},
		},
	}
	topic := &Topic{sessions: map[ObjectID]*objSession{id: sess}}
	started, _ := topic.startAlternate(id, sess.id, alternate)
	if !started || stopped != wire.Closing {
		t.Fatalf("takeover = %t, displaced reader code = %v", started, stopped)
	}
	topic.onReaderDone(sess.id, id, primary)
	if !sess.ownsReader(alternate) || sess.inFlightReaders != 1 {
		t.Fatal("late cleanup removed the alternate's reservation")
	}
}
