# ethp2p research tree

This is the approved outline for the two columns of the research website.
The top-level groups organize the notes.
Every entry within a group is a self-contained design note or experimental report, including entries with children.

A parent note explains the common design and its rationale.
Each child covers a particular construction, application or experiment in depth.
For example, *Erasure-coded broadcast* explains how peers coordinate shard transfers, while *Reed-Solomon broadcast* specifies how peers construct and authenticate shards and reconstruct objects.

The [current index](README.md) tracks which notes exist and their implementation status.

## Main tree

```text
ethp2p
│
├── Foundations
│   ├── Overview & architecture
│   ├── Peer identity
│   ├── Node records & addressing
│   ├── Cryptographic profiles
│   ├── Wire framing & protocol identifiers
│   └── Errors & cancellation
│
├── Transport
│   ├── QUIC transport
│   ├── Connection establishment
│   │   ├── Peer authentication
│   │   └── Hybrid key exchange
│   ├── HELLO & protocol intersection
│   ├── Connection management
│   ├── Streams
│   └── Datagrams
│
├── Peering
│   ├── Peer discovery
│   │   └── Discovery v5
│   ├── Peer management & policy
│   ├── Connection planning
│   └── Peer diversity & selection
│
├── Scheduling
│   ├── Consensus time & deadlines
│   ├── Traffic prioritization
│   └── Bandwidth management
│
├── Broadcast
│   ├── Broadcasting objects
│   ├── Full-object broadcast
│   └── Erasure-coded broadcast
│       ├── Reed-Solomon broadcast
│       └── Two-dimensional Reed-Solomon broadcast
│
├── RPC & Sync
│   ├── Request/response protocols
│   └── Set reconciliation
│       └── BCH set reconciliation
│
└── Privacy
    ├── Private information retrieval
    │   └── Multi-server XOR-PIR
    └── Anonymous broadcast
```

## Secondary tree

```text
Adoption & Interoperability
├── Coexistence with libp2p
├── Running libp2p applications over ethp2p
└── Incremental deployment

Ethereum Integration
├── Consensus client integration
│   └── Prysm
├── Execution payload dissemination
├── Data availability sampling
└── Transaction & witness propagation

Experimental Evaluation
├── Experimental methodology
├── Broadcast performance
│   ├── Propagation latency
│   └── Bandwidth efficiency
├── Network resilience
│   ├── Faulty peers
│   └── Packet loss & churn
├── Resource consumption
└── Protocol robustness

Post-Quantum & AI
├── Roadmap
├── Post-quantum identity
├── Post-quantum connection establishment
├── Large proof dissemination
└── Adaptive adversaries
```
