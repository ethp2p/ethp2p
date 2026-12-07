package broadcast

import "time"

// A local FIN can be buffered before a receiver's transient refusal arrives.
// The grace period permits cumulative hints to confirm the write first.
const writeRecoveryDelay = time.Second

type writeRetry struct {
	object ObjectID
	sessID uint64
	peer   PeerKey
	index  int
}

func (t *Topic) watchWrite(sess *objSession, to PeerKey, header []byte) {
	recovery, ok := sess.schemeSess.(WriteRecovery)
	if !ok {
		return
	}
	index, ok := recovery.PieceIndex(header)
	if !ok || !recovery.WritePending(to, index) {
		return
	}
	if t.writeRetries == nil {
		t.writeRetries = make(map[writeRetry]time.Time)
	}
	retry := writeRetry{sess.objID, sess.id, to, index}
	at := time.Now().Add(writeRecoveryDelay)
	t.writeRetries[retry] = at
	t.noteRetryDeadline(at)
}

func (t *Topic) noteRetryDeadline(at time.Time) {
	if t.nextWriteRetry.IsZero() || at.Before(t.nextWriteRetry) {
		t.nextWriteRetry = at
	}
}

func (t *Topic) retryWrites(now time.Time) {
	if t.nextWriteRetry.IsZero() || now.Before(t.nextWriteRetry) {
		return
	}
	t.nextWriteRetry = time.Time{}
	for retry, at := range t.writeRetries {
		if now.Before(at) {
			t.noteRetryDeadline(at)
			continue
		}
		delete(t.writeRetries, retry)
		sess, p := t.sessions[retry.object], t.members[retry.peer]
		if sess == nil || sess.id != retry.sessID || !sess.serveable || p == nil || sess.peerDone[retry.peer] {
			continue
		}
		if recovery, ok := sess.schemeSess.(WriteRecovery); ok && recovery.RetryWrite(retry.peer, retry.index) {
			p.notifyTopicReady(t)
		}
	}
}
