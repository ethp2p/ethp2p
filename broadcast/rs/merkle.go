package rs

import (
	"crypto/sha256"
	"math/bits"

	"golang.org/x/crypto/sha3"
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

func (a HashAlgo) leafHash(idx int, shard []byte) [sha256.Size]byte {
	pre := [...]byte{merkleLeafTag, byte(idx >> 8), byte(idx)}
	if a == HashKeccak256 {
		return keccak256(pre[:], shard)
	}
	h := sha256.New()
	h.Write(pre[:])
	h.Write(shard)
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func (a HashAlgo) internalHash(left, right [sha256.Size]byte) [sha256.Size]byte {
	var buf [1 + 2*sha256.Size]byte
	buf[0] = merkleInternalTag
	copy(buf[1:], left[:])
	copy(buf[1+sha256.Size:], right[:])
	return a.sum256(buf[:])
}

func (a HashAlgo) sum256(data []byte) [sha256.Size]byte {
	if a == HashKeccak256 {
		return keccak256(data)
	}
	return sha256.Sum256(data)
}

func keccak256(parts ...[]byte) [sha256.Size]byte {
	h := sha3.NewLegacyKeccak256()
	for _, part := range parts {
		h.Write(part)
	}
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func (a HashAlgo) buildMerkleTree(shards [][]byte) merkleTree {
	n := len(shards)
	leaves := 1 << merkleDepth(n)
	nodes := make([][sha256.Size]byte, 2*leaves)
	for i := range n {
		nodes[leaves+i] = a.leafHash(i, shards[i])
	}
	for i := n; i < leaves; i++ {
		pad := [...]byte{merklePadTag, byte(i >> 8), byte(i)}
		nodes[leaves+i] = a.sum256(pad[:])
	}
	for j := leaves - 1; j >= 1; j-- {
		nodes[j] = a.internalHash(nodes[2*j], nodes[2*j+1])
	}
	return merkleTree{nodes: nodes, leaves: leaves}
}

func (t merkleTree) appendProof(dst []byte, idx int) []byte {
	for pos := t.leaves + idx; pos > 1; pos >>= 1 {
		dst = append(dst, t.nodes[pos^1][:]...)
	}
	return dst
}

// VerifyProof verifies an original SHA-256 Merkle inclusion proof against root.
// Use a scheme's session to verify pieces with the hash selected by its manifest.
func VerifyProof(root [32]byte, idx, n int, shard, proof []byte) bool {
	return HashSHA256.verifyProof(root, idx, n, shard, proof)
}

func (a HashAlgo) verifyProof(root [32]byte, idx, n int, shard, proof []byte) bool {
	if n < 1 || n > MaxRSShards || idx < 0 || idx >= n {
		return false
	}
	depth := merkleDepth(n)
	if len(proof) != depth*sha256.Size {
		return false
	}
	cur := a.leafHash(idx, shard)
	for lvl := range depth {
		sib := [sha256.Size]byte(proof[lvl*sha256.Size : (lvl+1)*sha256.Size])
		if (idx>>lvl)&1 == 0 {
			cur = a.internalHash(cur, sib)
		} else {
			cur = a.internalHash(sib, cur)
		}
	}
	return cur == root
}
