# Behavioral Inventory — Domain 1: Identity & Addressing (`B-001`–`B-007`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-001: Secp256k1-only node identity shared across TLS and ENR
- **Parent / Children:** `None` / `B-002, B-003`
- **Scope & Type:** `External Contract` · `Invariant`
- **Statement:** When generating, parsing, or authenticating node keys, the system accepts exclusively non-zero 32-byte canonical `secp256k1` scalars (`ParsePrivKey`) and 33-byte compressed SEC1 public keys (`ParsePubKey`/`UnmarshalPubKey`), rejecting Ed25519 or other libp2p key types and enforcing low-S canonical ECDSA signatures for ENR v4 hashes (`VerifyHash`) alongside DER SHA-256 signatures for TLS identity bindings (`Verify`).
- **Evidence:** `identity/identity.go:31-170` (`GenPrivKey`, `ParsePrivKey`, `ParsePubKey`, `UnmarshalPubKey`, `SignHash`, `VerifyHash`), `transport/handshake.go:158-169`, `identity/identity_test.go:22-113` (`TestParsePrivKeyRoundTripsAndRejectsNonCanonicalScalars`, `TestUnmarshalPubKeyRejectsOtherKeyTypes`, `TestVerifyHashRejectsHighS`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Essential` — Unifying TLS peer authentication and EIP-778 ENR verification under one secp256k1 identity key is foundational to authenticated peer addressing in Ethereum.
  - Legitimacy: `Verified` — Grounded directly in EIP-778 secp256k1 v4 identity rules and libp2p's `crypto.proto` `Secp256k1` encoding.
  - Design Pressure: `Cross-cutting` — Propagates into `B-002` (TLS cert extension verification), `B-003` (ENR signature verification), and `B-024` (PeerID-keyed connection table).
  - Renegotiability: `Fixed` — Changing identity curves would break EIP-778 compatibility and all PeerID derivations.
  - Counterfactual Dividend: `Local` — Swapping key algorithms would only alter `identity` and certificate codecs without simplifying transport or broadcast concurrency.
- **Disposition:** `Preserve` (Ref: `None`)

### B-002: Libp2p X.509 self-signed TLS 1.3 identity extension & binary inline-multihash PeerID
- **Parent / Children:** `B-001` / `None`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** When establishing any QUIC/TLS 1.3 connection, both peers present a single self-signed ephemeral P-256 X.509 certificate carrying OID `1.3.6.1.4.1.53594.1.1` signed by the secp256k1 identity key over `"libp2p-tls-handshake:" || PKIX(certPubKey)` and derive the authenticated binary `identity.PeerID` as an inline identity multihash (`0x00 || varint(len) || crypto.proto`), rejecting invalid certificates with a TLS `bad_certificate` alert.
- **Evidence:** `transport/cert.go:17-76` (`issueCertificate`, `certLibp2pPubkeyExt`), `transport/handshake.go:54-171` (`newHandshaker`, `authenticate`), `identity/identity.go:128-142` (`PeerID`, `Marshal`), `transport/interop_test.go:175-247` (`TestInteropInboundBadCertificateRejected`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Authenticates peer secp256k1 identities inside TLS 1.3 without an extra post-TLS handshake round trip, while remaining wire-compatible with `go-libp2p`.
  - Legitimacy: `Justified` — Independently validated against the libp2p TLS specification and real `go-libp2p` interop tests (`transport/interop_test.go:42-65`).
  - Design Pressure: `Cross-cutting` — Couples `B-001` identity verification, `B-011` shared libp2p handshakes, and `B-024` connection deduplication keys; certificate validation is fixed per endpoint startup.
  - Renegotiability: `Substitutable` — If `go-libp2p` coexistence (`B-011`) were dropped, a lighter raw-public-key / RFC 7250 TLS 1.3 scheme or custom ECH handshake could replace X.509 ASN.1 certs.
  - Counterfactual Dividend: `Local` — Solo replacement saves only ASN.1/P-256 cert boilerplate; `Substantial` only when bundled in `CF-001` to drop `go-libp2p` compatibility.
- **Disposition:** `Challenge` (Ref: `CF-001`)

### B-003: Strict canonical EIP-778 ENR v4 verification on decode with 300-byte cap and endpoint sanity checks
- **Parent / Children:** `B-001` / `B-004, B-005, B-006, B-007`
- **Scope & Type:** `External Contract` · `Invariant`
- **Statement:** When decoding or signing an ENR (`enr.Decode`, `enr.Sign`), the system enforces a 300-byte maximum, canonical non-redundant RLP, strictly ascending entry keys, `id == "v4"`, valid `secp256k1` entry, valid low-S Keccak-256 signature, and rejects unspecified/multicast IPs, IPv4-mapped IPv6 addresses in `ip6`, and port `0` in both `MarshalValue` and `UnmarshalValue`.
- **Evidence:** `enr/enr.go:56-134,188-202` (`MaxRecordSize`, `Decode`, `Sign`), `enr/entry.go:102-158` (`checkIP`, `marshalPort`, `unmarshalPort`), `enr/rlp.go:31-165`, `enr/enr_test.go:24-150` (`TestEIP778Example`, `TestConsensusLayerQUICRecord`, `TestQUICCandidateFiltering`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Essential` — Prevents unverified, oversized, or non-routable records from entering dial paths or RLP caches.
  - Legitimacy: `Verified` — Matches EIP-778 canonical test vectors and real Consensus Layer Teku Hoodi bootnode records (`enr/enr_test.go:20-64`).
  - Design Pressure: `Local` — Self-contained codec invariant; imposes a 300-byte ceiling on metadata stored inside ENRs.
  - Renegotiability: `Fixed` — Required by EIP-778 wire interoperability across Ethereum clients.
  - Counterfactual Dividend: `Negligible` — Relaxing validation would only introduce invalid dial candidates and signature malleability bugs.
- **Disposition:** `Preserve` (Ref: `None`)

### B-004: Zero-copy ENR buffer aliasing on `Decode` and `Encode`
- **Parent / Children:** `B-003` / `None`
- **Scope & Type:** `Internal Boundary` · `Invariant`
- **Statement:** When `enr.Decode(raw)` constructs a `*Record`, the record retains `raw` directly without copying, and `Record.Encode()` returns that underlying slice directly, requiring callers never to mutate `raw` or the returned slice after decode/encode.
- **Evidence:** `enr/enr.go:33-36,69-71,136-139` (`Decode`, `Encode`, package doc). (Statically Inferred)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Incidental` — Saves a ≤300-byte allocation at the cost of a silent aliasing hazard on an otherwise immutable value object.
  - Legitimacy: `Unfounded` — Only documented as an arbitrary API divergence from `go-ethereum` (`enr/enr.go:33-36`) with no benchmark proving 300-byte cloning is hot-path significant.
  - Design Pressure: `Local` — Affects only callers retaining `raw` buffers or calling `Encode()`.
  - Renegotiability: `Eliminable` — Copying ≤300 bytes in `Decode`/`Encode` preserves all wire and immutability guarantees safely.
  - Counterfactual Dividend: `Negligible` — Eliminates a subtle aliasing footgun for trivial memory cost.
- **Disposition:** `Eliminate` (Ref: `None`)

### B-005: Static local ENR frozen at `Stack.Start()` (no runtime rotation or seq increment)
- **Parent / Children:** `B-003` / `None`
- **Scope & Type:** `Operational` · `Lifecycle`
- **Statement:** When `Stack.Start()` executes, it determines the local ENR once from `Config.ENR` or auto-signs one (`seq=1`) via `localENR(Config.PrivKey, transport.Addr())`, freezes the resulting `HELLO` payload in `control.Control`, and exposes no mechanism to update the local ENR or advertise updated endpoints/seq after startup; if bound to an unspecified wildcard IP, `localENR` omits `ip`/`ip6` entries, yielding a signed record whose `QUIC()` returns empty.
- **Evidence:** `stack.go:160-216` (`Start`, `localENR`, `Record`), `control/session.go:29-35` (`New`), `serve_test.go:132-210` (`TestSelfGeneratedENRAndWildcardBind`). (Observed)
- **Conflicts:** `C-019`
- **Assessments:**
  - Necessity: `Incidental` — Static startup ENR suffices for short-lived tests and fixed-IP Shadow nodes, but cannot represent dynamic NAT/external IP discovery or ENR capability updates in long-lived nodes.
  - Legitimacy: `Assumed` — Introduced in commit `1fb3810` without runtime NAT/discv5 integration specs.
  - Design Pressure: `Cross-cutting` — Shares `A-006` (startup-frozen metadata) with `B-021` and prevents mid-flight `HELLO` or ENR updates across `control` and `Stack`.
  - Renegotiability: `Relaxable` — `Stack` could accept ENR updates or refresh `Control`'s template for future handshakes (or push ENR updates if control supports post-HELLO frames).
  - Counterfactual Dividend: `Local` — Solo relaxation allows dynamic `localENR` updates for new connections; `Substantial` when paired with `B-020`/`B-021` in `CF-004`.
- **Disposition:** `Relax` (Ref: `CF-004`)

### B-006: Monotonic highest-`Seq()` remote ENR retention per admitted peer
- **Parent / Children:** `B-003` / `None`
- **Scope & Type:** `Cross-Service` · `Consistency`
- **Statement:** When an admitted peer has an existing `*enr.Record` (from an earlier connection, `Dial` target, or `HELLO`), `peerConn.updateRecord` atomically replaces it only if the candidate record has a strictly greater `Seq()` (`rec.Seq() > old.Seq()`), preserving the highest-sequence record across connection replacement and duplicate-connection rejection.
- **Evidence:** `conn.go:59-72,123-124,133,157-159` (`updateRecord`, `admit`), `stack.go:410-414,559-568` (`Dial`, `updatePeerRecord`), `connection_test.go:110-119` (`TestConnectRecordsAndSnapshot`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Prevents stale ENRs from overwriting newer network-discovered endpoints or records learned via `Dial`.
  - Legitimacy: `Justified` — Follows EIP-778 monotonic `seq` semantics (`seq` increases on every record mutation), though it assumes `seq` is never reset across node restarts with the same key.
  - Design Pressure: `Local` — Self-contained `atomic.Pointer[enr.Record]` CAS loop inside `peerConn`.
  - Renegotiability: `Relaxable` — Could optionally reconcile equal-`Seq()` mismatches or discard stale records on process restart.
  - Counterfactual Dividend: `Negligible` — Standard EIP-778 behavior with minimal complexity.
- **Disposition:** `Preserve` (Ref: `None`)

### B-007: Sequential IPv4-before-IPv6 endpoint dialing with mandatory TLS PeerID pinning
- **Parent / Children:** `B-003` / `None`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** When `Stack.Dial(ctx, target)` runs against a non-self record containing QUIC endpoints, it queries `target.QUIC()` (IPv4 before IPv6) and attempts `transport.Dial` + `control.Handshake` + `validateHello` sequentially, pinning TLS authentication to `target.PeerID()`, stopping early on `ErrDialLegacyPeer` or caller context cancellation, and joining errors across endpoints if none is admitted.
- **Evidence:** `enr/enr.go:149-165` (`Record.QUIC`), `stack.go:388-479` (`Stack.Dial`), `connection_test.go:207-215`, `transport/ethp2p_test.go:87-109` (`TestEthp2pDialPinsPeerID`). (Observed; multi-endpoint continuation after `ControlViolation`/`NoSharedProtocols` is Statically Inferred)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Prevents MITM/wrong-identity connection admission and handles dual-stack ENRs sequentially without spawning parallel dial races.
  - Legitimacy: `Justified` — TLS PeerID pinning is sound security design; sequential IPv4-before-IPv6 ordering is a reasonable convention, though retrying remaining endpoints after `NoSharedProtocols`/`ControlViolation` on an already-authenticated peer is unnecessary work.
  - Design Pressure: `Local` — Contained inside `Stack.Dial` and `Record.QUIC`.
  - Renegotiability: `Relaxable` — Happy-Eyeballs concurrent IPv4/IPv6 racing or early-abort on authenticated protocol/rejection errors could replace strict sequential iteration without breaking callers.
  - Counterfactual Dividend: `Local` — Happy-Eyeballs could shave handshake latency on broken IPv4 paths, but does not restructure `Stack` or `transport`.
- **Disposition:** `Relax` (Ref: `None`)
