# Overview & architecture

How quickly can an Ethereum node make a newly built block available to the validators that need it?
A local builder can send the first copy only as fast as its uplink allows.
As soon as other nodes receive data they can safely forward, their uplinks can contribute to the same publication.
The point at which a relay has enough evidence to forward a piece of the block is therefore an architectural decision with consequences for the entire network.

`ethp2p` explores how much of the capacity available to Ethereum participants we can use within the time allowed for each consensus duty.
We take the hardware and bandwidth recommendations in [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) as reference configurations.
An important test of the design is how well a node on a residential connection can participate when its own publications, relay traffic and synchronization requests compete for the same uplink.

The client knows when an object becomes useful, when it ceases to matter for a particular duty and what evidence justifies forwarding it.
The networking stack controls which bytes go out next and can stop transfers that have become redundant.
The architecture has to carry those decisions across the boundary between the two while there is still time to act on them.

We begin with the [physical constraints and performance bounds](physical-constraints.md) that govern dissemination.
They give us a way to distinguish the time a workload inherently requires from the time our protocol choices add.
