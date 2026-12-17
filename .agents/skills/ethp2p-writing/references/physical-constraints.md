# Physical constraints & performance bounds

*Voice specimen. These selected passages illustrate analytical reasoning, exploration and architectural judgment. The numerical examples are model calculations.*

## Serialization delay

At the 25 Mbps upload rate recommended by [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870#bandwidth) for attesters, a 2 MiB object occupies an otherwise idle uplink for 671 ms.
A dissemination protocol that requires each relay to receive and validate the entire object before forwarding incurs this serialization cost at every hop, in addition to the time spent on propagation, validation and queueing.

We can overlap transmission across successive hops by partitioning the object into independently verifiable pieces.
A relay begins forwarding the first piece while receiving subsequent pieces, allowing the uplinks along the path to operate concurrently.

For an object of size $S$ bits traversing $h$ links of capacity $B$, partitioned into $k$ equal pieces, the first piece incurs $h$ transmission intervals.
Once the pipeline is established, each subsequent piece arrives one interval after its predecessor.
Assuming established connections, negligible processing costs and no competing traffic, the serialization component of the end-to-end delay becomes

$$
T_{\mathrm{ser}} = \frac{S}{B}\left(1+\frac{h-1}{k}\right).
$$

### Choosing the forwarding granularity

| Pieces | Piece size | Serialization time | Excess over one link |
| ---: | ---: | ---: | ---: |
| 1 | 2 MiB | 2,013 ms | 1,342 ms |
| 4 | 512 KiB | 1,007 ms | 336 ms |
| 16 | 128 KiB | 755 ms | 84 ms |
| 32 | 64 KiB | 713 ms | 42 ms |
| 128 | 16 KiB | 682 ms | 10 ms |

*Table 1. Serialization time for a 2 MiB object traversing three consecutive 25 Mbps links. Values are independently rounded.*

The first few subdivisions account for most of the available improvement.
At 16 pieces, the additional serialization cost incurred across both intermediate relays amounts to 84 ms.
Increasing the number of pieces eightfold recovers a further 73 ms.

This diminishing return is one of the considerations governing the choice of piece size.
Each independently transferable piece introduces framing, authentication and scheduling overhead.
Depending on the commitment construction, reducing the piece size may also increase the size of the proof accompanying each piece.

For example, a binary Merkle tree over 16 pieces requires four sibling hashes to authenticate a leaf.
With 32-byte hashes, this amounts to 128 bytes of authentication data per piece.
A tree over 128 pieces requires seven sibling hashes, or 224 bytes per piece.
Across the complete 2 MiB object, the corresponding proof overhead increases from 2 KiB to 28 KiB.

There is also a reason to favor smaller pieces that the linear topology fails to capture.
In a mesh, a receiver can obtain pieces concurrently from neighbors with substantially different upload capacities.
Finer partitioning gives the scheduler greater flexibility in distributing work among those neighbors and reduces the amount of outstanding work associated with a slow transfer.

We are particularly interested in how the optimum changes as the number of contributing peers increases, and whether a single partitioning policy performs adequately across the range of object sizes encountered in Ethereum.

## The value of erasure coding

The preceding analysis requires only that the object admit independent forwarding at a sufficiently fine granularity.
An uncoded partition of the object satisfies this requirement, provided that each piece can be authenticated independently.

A receiver that has acquired 15 of 16 uncoded pieces depends on a peer capable of supplying the particular piece it is missing.
Other neighbors may have substantial upload capacity available, yet hold nothing that can advance the receiver towards completion.

With a systematic $(n,k)$ Reed-Solomon code, any $k$ distinct shards of a valid codeword suffice to recover the original object.
For $k=16$ and $n=32$, a receiver holding 15 distinct shards has 17 possible shard indices that would enable reconstruction, compared with one in the uncoded construction.

The practical value of this additional choice depends on the distribution of shards among neighboring peers.
If all neighbors hold the same subset, coding provides little assistance.
If their holdings differ substantially, the receiver has considerably more freedom to exploit available capacity and recover from slow or interrupted transfers.

## Implications for the architecture

The choice of code determines which combinations of shards are sufficient for reconstruction.
The distribution and selection algorithms determine whether those combinations become available to receivers in time.

A sender can observe the progress of its own transfers, but only the receiver knows which offers it has accepted from other neighbors.
By the time a second copy of a shard arrives, both senders have already spent the bandwidth.
We therefore distinguish the shards a receiver has verified from those it is still receiving.
The distinction lets a sender defer a competing transfer while retaining the option to serve the shard if the first transfer stalls.

The value of that distinction depends on how quickly the information reaches the sender.
To evaluate it, we would measure how many bytes had already left each sender when it learned of a competing transfer.
Counting duplicate shards at the end of verification would omit the bandwidth consumed by transfers cancelled partway through.
