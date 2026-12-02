package rs

import (
	"crypto/sha256"
	"math/bits"
)

const (
	merkleLeafTag     byte = 0x00
	merkleInternalTag byte = 0x01
	merklePadTag      byte = 0x02
)

type merkleTree struct {
	nodes  [][sha256.Size]byte
	leaves int
}

func merkleDepth(n int) int {
	if n <= 1 {
		return 0
	}
	return bits.Len(uint(n - 1))
}

func merkleLeafHash(idx int, shard []byte) [sha256.Size]byte {
	h := sha256.New()
	pre := [...]byte{merkleLeafTag, byte(idx >> 8), byte(idx)}
	h.Write(pre[:])
	h.Write(shard)
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func merkleInternalHash(left, right [sha256.Size]byte) [sha256.Size]byte {
	var buf [1 + 2*sha256.Size]byte
	buf[0] = merkleInternalTag
	copy(buf[1:], left[:])
	copy(buf[1+sha256.Size:], right[:])
	return sha256.Sum256(buf[:])
}

func buildMerkleTree(shards [][]byte) merkleTree {
	n := len(shards)
	leaves := 1 << merkleDepth(n)
	nodes := make([][sha256.Size]byte, 2*leaves)
	for i := range n {
		nodes[leaves+i] = merkleLeafHash(i, shards[i])
	}
	for i := n; i < leaves; i++ {
		pad := [...]byte{merklePadTag, byte(i >> 8), byte(i)}
		nodes[leaves+i] = sha256.Sum256(pad[:])
	}
	for j := leaves - 1; j >= 1; j-- {
		nodes[j] = merkleInternalHash(nodes[2*j], nodes[2*j+1])
	}
	return merkleTree{nodes: nodes, leaves: leaves}
}

func (t merkleTree) appendProof(dst []byte, idx int) []byte {
	for pos := t.leaves + idx; pos > 1; pos >>= 1 {
		dst = append(dst, t.nodes[pos^1][:]...)
	}
	return dst
}

// VerifyProof verifies a domain-separated SHA-256 Merkle inclusion proof for
// shard idx out of n shards against root.
func VerifyProof(root [32]byte, idx, n int, shard, proof []byte) bool {
	if n < 1 || n > MaxRSShards || idx < 0 || idx >= n {
		return false
	}
	depth := merkleDepth(n)
	if len(proof) != depth*sha256.Size {
		return false
	}
	cur := merkleLeafHash(idx, shard)
	for lvl := range depth {
		sib := [sha256.Size]byte(proof[lvl*sha256.Size : (lvl+1)*sha256.Size])
		if (idx>>lvl)&1 == 0 {
			cur = merkleInternalHash(cur, sib)
		} else {
			cur = merkleInternalHash(sib, cur)
		}
	}
	return cur == root
}
