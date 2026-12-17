# Physical constraints & performance bounds

Suppose a local block builder has a 2 MiB object ready to publish.
On the 50 Mbps uplink recommended for that role in [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870#bandwidth), the minimum transmission time for one copy is about 336 ms.

Sending a complete copy to each of eight neighbors occupies the same uplink for a minimum of about 2.68 seconds, even if the builder opens all eight streams at once.

How soon can those neighbors start doing some of the work?
The answer depends on what each neighbor receives first, what it can verify independently and which other peers can use the data it has acquired.

## Time available for delivery

Consider an attester following the [consensus specification's attestation timing rule](https://github.com/ethereum/consensus-specs/blob/master/specs/phase0/validator.md#attesting).
It attests when it receives a valid block for the slot or when the attestation due time arrives, whichever comes first.
A block published late in the slot has already consumed part of the interval in which the attester could receive and validate it.

For a particular duty, let `D` be the time by which the client needs a result and `t₀` the time the publisher makes the object available.
If the receiving client needs another `V` seconds of processing after delivery, the network has at most `D − t₀ − V` seconds.
Only processing that remains after the last required bytes arrive belongs in `V`.
A client that verifies pieces as they arrive can overlap some of that work with reception.

The completion event depends on the workload.
A sampling request can finish when the client has verified the requested column.
A client reconstructing an execution payload needs enough data to recover the entire payload and check it against the expected commitment.
Both may still be receiving bytes after they have obtained everything they need.

## Capacity at the edge

We use the [EIP-7870 role recommendations](https://eips.ethereum.org/EIPS/eip-7870#roles-and-their-recommended-specifications) as reference configurations for analysis and experiments.

| Role | Download | Upload | CPU | Memory |
| --- | ---: | ---: | ---: | ---: |
| Full node | 50 Mbps | 15 Mbps | 4 cores, 8 threads | 32 GB |
| Attester | 50 Mbps | 25 Mbps | 8 cores, 16 threads | 64 GB |
| Local block builder | 100 Mbps | 50 Mbps | 8 cores, 16 threads | 64 GB |

These recommendations describe the host running the client.
The networking stack shares those resources with execution, consensus and other traffic on the access link.
An attester downloading at its recommended rate could forward at most half of the incoming bytes at the same time, even with its entire uplink available.

For an object of `S` bits and a link of capacity `B` bits per second, the serialization time is `S / B`.
The table uses illustrative object sizes, binary units for data and decimal units for link rates.
All times are calculated for an idle link carrying payload alone and rounded to the nearest millisecond.

| Object | 15 Mbps | 25 Mbps | 50 Mbps |
| --- | ---: | ---: | ---: |
| 128 KiB | 70 ms | 42 ms | 21 ms |
| 1 MiB | 559 ms | 336 ms | 168 ms |
| 2 MiB | 1,118 ms | 671 ms | 336 ms |
| 4 MiB | 2,237 ms | 1,342 ms | 671 ms |
| 8 MiB | 4,474 ms | 2,684 ms | 1,342 ms |

For the rest of this note, assume one origin initially holds the object, the receivers have no prior information about its contents, and `S` is the amount of information required after compression.
The 2 MiB example and the topology choices below are model inputs, independent of any Ethereum object size limit.

## What a relay has to wait for

Consider a path with two relays, A → B → C → D.

Give each of the three links a capacity of 25 Mbps, and allow each relay to receive and transmit concurrently.
Assume established connections, no losses or competing traffic, and negligible processing time.

If a relay waits for the entire object before forwarding, each link contributes a full serialization interval to the path.
For 2 MiB the three intervals total 2.013 seconds.
The propagation delay along the path adds to that time.

Now divide the object into 16 equal pieces of 128 KiB each.
Suppose each relay can forward a piece as soon as it receives the last byte of that piece.
Each transmission interval lasts about 42 ms.

```text
Interval       1    2    3    4   ...   16   17   18
A to B         1    2    3    4   ...   16
B to C              1    2    3   ...   15   16
C to D                   1    2   ...   14   15   16
```

The entries are piece indices, with propagation omitted from the diagram.
The first piece crosses all three links in three intervals.
Once it arrives, D receives another piece every interval, finishing after 18 intervals, or 755 ms.

For `h` equal-capacity links, `k` equal pieces and total one-way propagation delay `P`, the ideal completion times are

```text
Whole object    P + h × S / B
Pipelined       P + (h + k − 1) × S / (k × B)
```

The second expression approaches `P + S / B` as pieces get smaller.
The remaining serialization cost above that limit is `(h − 1) × S / (k × B)`.
In our example, doubling the piece count from 16 to 32 can recover only another 42 ms, even before accounting for the additional headers and verification work.

Ordinary partitioning is sufficient to obtain this result.
Erasure coding addresses a separate problem that arises when pieces travel over different paths.

### Verification before forwarding

The calculation assumes B can forward the first piece without seeing the rest of the object.
If B has only a hash of the complete object, it cannot check the first piece against that hash in isolation.

One construction gives B an authenticated Merkle root and a membership proof with each piece.
The application decides whether the evidence for the root justifies relaying data under it.
B can then verify the piece and forward it while the remaining pieces are still arriving.

A membership proof establishes consistency with the root.
It leaves open whether the publisher committed to a valid application object and, for coded data, whether the pieces form a valid codeword.
An application that requires full validation before relaying retains the whole-object dependency, however small the transport frames are.

### Propagation and protocol dependencies

A request sent from D to A before publication can overlap the time A spends preparing the object.
If A waits until publication to ask whether D wants the object, the request and its reply add a round trip before the first payload byte can leave A.

The distinction matters when accounting for negotiation.
A protocol identifier sent with the first payload adds bytes.
Its acknowledgement affects delivery latency only where subsequent work depends on receiving it.

## How much can the rest of the network contribute?

Suppose `N` peers each need a complete copy.
Let `U₀` be the origin's upload capacity, `Uᵢ` each receiver's upload capacity and `Dᵢ` its download capacity.
Assume point-to-point transfers and no other sources of the object.

Three constraints apply simultaneously.

- At least `S` bits of information must leave the origin.
- Every receiver must obtain at least `S` bits through its own downlink.
- Delivering `N` copies requires at least `N × S` bits of aggregate upload.

The time until **all** receivers can reconstruct the object therefore satisfies

```text
T ≥ max( S / U₀,
         S / min(Dᵢ),
         N × S / (U₀ + Σ Uᵢ) )
```

The sum runs over the receivers.
These transfers can overlap, so the largest constraint sets the lower bound.
The model credits every peer with its full upload capacity from the outset, even though a peer initially has nothing to send.
The actual schedule determines how much of that capacity becomes useful and when.

Return to the builder and eight neighbors.
Give the builder a 50 Mbps uplink and each neighbor the attester profile of 50 Mbps down and 25 Mbps up.
Assume the neighbors can exchange data directly.

| Constraint for the 2 MiB publication | Lower bound |
| --- | ---: |
| Origin upload | 336 ms |
| Slowest download | 336 ms |
| Aggregate upload across 250 Mbps | 537 ms |

The builder sending eight copies itself takes a minimum of about 2.68 seconds.
The 537 ms bound tells us how much room there is to improve on that strategy.
It does not establish that a particular mesh or forwarding algorithm can achieve it.

If the neighbors can reach only the builder, all eight copies have to cross its uplink and the 2.68 second bound applies again.
The same machines and access links can support very different delivery times depending on which peers can exchange useful data.
[Mundinger, Weber and Weiss](https://arxiv.org/abs/cs/0606110) analyze how the schedule and division of a file into parts affect minimum dissemination time under explicit upload-sharing assumptions.

## Which bytes help a receiver finish?

Suppose a receiver has obtained 15 of 16 uncoded pieces.
It now depends on a sender that holds the missing piece.
With a Reed-Solomon construction in which any 16 distinct shards suffice, any sender holding a verified shard outside the receiver's current set can supply the last one, provided the publisher encoded the object correctly.

That flexibility has a cost.
Two neighbors may choose the same index while both transfers are in flight.
A receiver that cancels the second transfer can save the unsent portion, but bytes already transmitted have consumed uplink capacity at the sender.

This gives us two separate quantities to measure.
For each receiver, record when it obtained enough distinct verified shards to reconstruct.
Across all senders, count the bytes transmitted up to and beyond that point, including partial transfers, proofs, control messages and retransmissions.
Counting only duplicate shards that finished verification misses the bandwidth spent on cancelled transfers.

## Contention and computation

A 128 KiB transfer already queued ahead of an urgent message on a 25 Mbps uplink can add about 42 ms if the queue drains in order.
A scheduler can change that outcome only while it still controls the queued bytes.
An experiment on prioritization should therefore measure the delay between making a message eligible and transmitting its first byte, including time spent below the application scheduler.

The same reasoning applies to CPU queues.
At 25 Mbps a relay receiving 128 KiB pieces over one saturated path has about 42 ms between arrivals.
A single verification worker taking longer than that per piece cannot sustain the stream.
With concurrent inbound streams, the relevant interval is the time between arrivals across all of them.

For the pipelined design, measure both the time to produce the first authenticated piece at the origin and the verification service rate at relays.
A construction that needs the complete commitment tree before publication can delay the first transmission even when individual proofs are cheap to check.

## Evaluating the design

We can isolate the effects of partitioning and coding by comparing three ways of disseminating the same object on the same mesh.

1. Forward the complete object after validation.
2. Forward independently authenticated, uncoded pieces.
3. Forward independently authenticated Reed-Solomon shards.

The second case isolates the contribution of pipelining.
Comparing it with the third shows what the additional choice of shards buys under unequal path speeds, loss and churn.
Where the relay policies permit different application checks, report those differences alongside the timing results.

For each run, record the publication time, first transmission, first verified piece at each relay, reconstruction, and application acceptance.
Report the fraction of intended recipients ready by the duty deadline, including those that never finished.
Measure upload consumption by role so that a faster result obtained by concentrating work on a few well-connected relays is visible.

The all-receiver bound applies to the last completion.
A percentile or deadline target needs a bound for the corresponding recipient set.
To explain the remaining delay, follow the transfers on which the last required piece depended and identify where they waited for data, verification, a peer response or a free uplink.
Those waits can overlap elsewhere in the mesh.

The design question is which dependency we can remove, what doing so costs the participants, and whether it changes how many of them can complete their duty in time.
