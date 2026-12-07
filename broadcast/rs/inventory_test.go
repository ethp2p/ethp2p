package rs_test

import (
	"encoding/binary"
	"testing"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
)

func TestRSCumulativeInventorySurvivesLossAndReordering(t *testing.T) {
	scheme, err := rs.NewScheme(rs.Config{DataShards: 3, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	manifest, source, err := scheme.Encode(broadcast.ObjectID{1}, []byte("abc"))
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, source, 3)
	receiver, err := scheme.Open(manifest)
	if err != nil {
		t.Fatal(err)
	}
	routing := receiver.(broadcast.PieceRouting)
	routing.SetPieceBusy(1, true)
	old := routing.Snapshot()
	verified, err := receiver.Verify(shards[0].hdr, shards[0].body)
	if err != nil {
		t.Fatal(err)
	}
	receiver.Add(1, verified)
	_ = routing.Snapshot() // Lost after verifying shard 0.
	routing.SetPieceBusy(1, false)
	routing.SetPieceBusy(2, true)

	const peer = 2
	sendRouting := source.(broadcast.Routing)
	current := routing.Snapshot()
	for i, snapshot := range [][]byte{current, old, current, routing.Snapshot()} {
		if changed, err := sendRouting.Observe(peer, snapshot); err != nil || changed != (i == 0) {
			t.Fatalf("snapshot %d: changed = %t, err = %v", i, changed, err)
		}
	}
	for _, want := range []uint16{1, 2} {
		header, _, ok := source.Next(peer)
		if !ok || binary.BigEndian.Uint16(header) != want {
			t.Fatalf("next shard = %x, want %d", header, want)
		}
		source.Sent(peer, header, broadcast.SendResult{Outcome: broadcast.SendWritten})
	}
	if _, _, ok := source.Next(peer); ok {
		t.Fatal("cumulative inventory lost the verified shard")
	}

	source.Detach(peer)
	for range shards {
		header, _, ok := source.Next(peer)
		if !ok {
			t.Fatal("new attachment inherited the previous inventory")
		}
		source.Sent(peer, header, broadcast.SendResult{Outcome: broadcast.SendWritten})
	}
}

func TestRSInventoryFollowsReceiverSessionReplacement(t *testing.T) {
	scheme, err := rs.NewScheme(rs.Config{DataShards: 2, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	manifest, holder, err := scheme.Encode(broadcast.ObjectID{1}, []byte("abcd"))
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, holder, 2)
	receiverWith := func(index int) broadcast.PieceRouting {
		receiver, err := scheme.Open(manifest)
		if err != nil {
			t.Fatal(err)
		}
		shard := shards[index]
		verified, err := receiver.Verify(shard.hdr, shard.body)
		if err != nil {
			t.Fatal(err)
		}
		receiver.Add(1, verified)
		return receiver.(broadcast.PieceRouting)
	}
	first := receiverWith(0)
	old := first.Snapshot()
	replacement := receiverWith(1)
	const peer = 2
	routing := holder.(broadcast.Routing)
	for _, snapshot := range [][]byte{old, replacement.Snapshot(), first.Snapshot()} {
		if _, err := routing.Observe(peer, snapshot); err != nil {
			t.Fatal(err)
		}
	}
	header, _, ok := holder.Next(peer)
	if !ok || binary.BigEndian.Uint16(header) != 0 {
		t.Fatalf("remaining holder did not offer shard 0 to the replacement: %x", header)
	}
}

func TestRSWriteRecoveryWithoutAnInventoryBitmap(t *testing.T) {
	const pieces = 65
	scheme, err := rs.NewScheme(rs.Config{DataShards: pieces, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	_, holder, err := scheme.Encode(broadcast.ObjectID{1}, make([]byte, pieces))
	if err != nil {
		t.Fatal(err)
	}
	recovery := holder.(broadcast.WriteRecovery)
	if snapshot := recovery.Snapshot(); snapshot != nil {
		t.Fatalf("got inventory bitmap for %d shards", pieces)
	}
	const peer = 1
	for range pieces {
		header, _, ok := holder.Next(peer)
		if !ok {
			t.Fatal("buffered write exhausted the holder too early")
		}
		holder.Sent(peer, header, broadcast.SendResult{Outcome: broadcast.SendWritten})
	}
	if !recovery.WritePending(peer, 64) || !recovery.RetryWrite(peer, 64) {
		t.Fatal("cannot recover an unconfirmed write outside the bitmap")
	}
	header, _, ok := holder.Next(peer)
	if !ok || binary.BigEndian.Uint16(header) != 64 {
		t.Fatalf("retry selected the wrong shard: %x", header)
	}
}

func TestRSLateRedundantCannotRestoreExpiredReceiverInventory(t *testing.T) {
	scheme, err := rs.NewScheme(rs.Config{DataShards: 1, ForwardMultiplier: 1})
	if err != nil {
		t.Fatal(err)
	}
	manifest, holder, err := scheme.Encode(broadcast.ObjectID{1}, []byte("piece"))
	if err != nil {
		t.Fatal(err)
	}
	first, err := scheme.Open(manifest)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := scheme.Open(manifest)
	if err != nil {
		t.Fatal(err)
	}
	const peer = 2
	routing, ok := holder.(interface {
		broadcast.Routing
		ReceiverEpoch(broadcast.PeerKey) uint64
		SentInEpoch(broadcast.PeerKey, []byte, broadcast.SendResult, uint64)
	})
	if !ok {
		t.Fatal("holder cannot fence an outstanding send by receiver epoch")
	}
	observe := func(receiver broadcast.Session, wantChanged bool) {
		t.Helper()
		if changed, err := routing.Observe(peer, receiver.(broadcast.Routing).Snapshot()); err != nil || changed != wantChanged {
			t.Fatalf("observe: changed = %t, err = %v", changed, err)
		}
	}
	observe(first, false)
	epoch := routing.ReceiverEpoch(peer)
	header, _, ok := holder.Next(peer)
	if !ok {
		t.Fatal("no outbound shard")
	}
	observe(replacement, false)
	routing.SentInEpoch(peer, header, broadcast.SendResult{Outcome: broadcast.SendRemoteRedundant}, epoch)
	if _, _, ok := holder.Next(peer); !ok {
		t.Fatal("late Redundant suppressed a shard for the replacement")
	}
}

func TestRSRelayRecoveryReusesTheOnlyForwardCredit(t *testing.T) {
	scheme, err := rs.NewScheme(rs.Config{DataShards: 1, ForwardMultiplier: 1})
	if err != nil {
		t.Fatal(err)
	}
	manifest, origin, err := scheme.Encode(broadcast.ObjectID{1}, []byte("piece"))
	if err != nil {
		t.Fatal(err)
	}
	relay, err := scheme.Open(manifest)
	if err != nil {
		t.Fatal(err)
	}
	header, body, _ := origin.Next(1)
	piece, err := relay.Verify(header, body)
	if err != nil {
		t.Fatal(err)
	}
	relay.Add(1, piece)
	const destination = 2
	if _, _, ok := relay.Next(destination); !ok {
		t.Fatal("relay did not allocate its sole forward")
	}
	relay.Sent(destination, header, broadcast.SendResult{Outcome: broadcast.SendWritten})
	recovery := relay.(broadcast.WriteRecovery)
	if !recovery.RetryWrite(destination, 0) {
		t.Fatal("buffered write stranded the sole relay credit")
	}
	if _, _, ok := relay.Next(3); ok {
		t.Fatal("relay exceeded its fan-out across distinct peers")
	}
	if _, _, ok := relay.Next(destination); !ok {
		t.Fatal("relay could not retry the same destination")
	}
	relay.Sent(destination, header, broadcast.SendResult{Outcome: broadcast.SendFailed})
	if _, _, ok := relay.Next(destination); ok || recovery.RetryWrite(destination, 0) {
		t.Fatal("failed recovery rearmed the payload retry")
	}
}
