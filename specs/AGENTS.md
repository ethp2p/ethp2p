# Writing engineering notes in `specs/`

Every file under `specs/NN/NN-*.md` is a succinct, protocol-focused engineering design note, not a normative RFC and not a copy of Go source files.
When in doubt about voice, structure, or density, match [HELLO & protocol intersection](01-transport/03-hello.md) and follow the writing standard in `.agents/skills/ethp2p-writing/SKILL.md`.

## Hard rules

- **Two statuses only:** Frontmatter sets `status: shipped` (every claim verified against live code and tests) or `status: proposal` (not built; design or roadmap).
  Optional `requires:` entries use valid relative paths inside `specs/`.
- **Short narrative paragraphs over bullet walls:** Write pragmatic IETF-style engineering prose using `###` subsections and crisp 1–2 sentence paragraphs (`<= 350` characters per prose paragraph, one sentence per line for `rumdl`).
  Do not flatten sections into monotonous `- **Bold lead-in:** ...` bullet lists; reserve tables or short lists strictly for genuine enumerations.
- **No em-dashes in prose or banners:** Do not use em-dashes anywhere in prose, tables, headings, lists, or banners (use `> **Proposal: not implemented.**`).
  Break clauses with periods, colons, or parentheses instead (en-dashes `–` in numeric ranges such as `256 KiB–2 MiB` are fine).
- **Strict protocol vs. implementation separation:** Everything above `## Implementation notes` describes protocol design, wire formats, and first-principles behavior in language-agnostic terms.
  Never mention Go, `quic-go`, `go-libp2p`, `.go` filenames, `uvarint`, Go package paths, Go function/method signatures, or project archaeology ("bake-offs", "historically", `simnet`, baseline diffs, commit hashes) above `## Implementation notes`.
  Quarantine all reference-implementation package mappings, Go/library specifics, and empirical harness commands inside `## Implementation notes` (the benchmark notes in `07-benchmarks/` are the sole exception where harnesses and measured tables are the subject).
- **Calm, neutral IETF narrative (zero polemics, zero hype, zero RFC-2119 boilerplate):** State constraints, mechanisms, trade-offs, and limits factually in 1–2 crisp sentences without attacking other stacks or selling `ethp2p`.
  Avoid loaded or accusatory words (`hidden`, `opaque`, `blind`, `fighting`, `fights`, `burns`, `exhausts`, `collapses`, `legacy baggage`, `split-brain pruning`), self-congratulatory adjectives (`pure`, `clean`, `elegant`, `seamless`, `superior`, `best-in-breed`, `next-generation`, `zero-compromise`, `100×`), and standalone uppercase requirements keywords (`MUST`, `MUST NOT`, `SHOULD`, `SHOULD NOT`, `SHALL`, `MAY`).
  Replace any missing adjective with the concrete mechanism or measurement that creates the trade-off.
- **Plain English terminology:** Avoid buzzword stacks above `## Implementation notes`: write "immediate shard forwarding" instead of "cut-through" (reserving Go identifiers such as `VerifiedCutThrough` strictly for `## Implementation notes`).
  PQAI always means **Post-Quantum & AI**, and never use "agile identity" or "crypto-agile".
  Use sentence case for headings while preserving acronyms, proper nouns, and wire/code identifiers.
- **Hard `<= 62` column cap on fenced blocks:** Every line inside every fenced code block or ASCII diagram fits strictly within `62` columns so zero horizontal scrollbars appear in the `64ch` reading column.
- **Never repeat Go code:** Do not paste `type ... struct` or `type ... interface` definitions, field dumps, goroutine-ownership tables, or exhaustive constant lists.
  Cite only the concrete numbers a protocol engineer needs and list implementing packages in `## Implementation notes`.
- **Explicit honesty:** State real protocol limits, preconditions, and non-goals plainly in `## Limits & caveats`, and keep roadmap items and kill criteria in `## Upcoming work`.

## Precision rules

- **Describe the baseline as it runs:** Do not charge another stack a cost that its optimized path avoids, such as a round trip that libp2p's lazy multistream-select does not take because it sends the protocol id and the first payload bytes in one packet.
- **No unsourced magnitudes:** Every count, rate, or size names a code constant, a cited standard, or a measurement, and an estimate is marked as one or omitted.
- **Separate configuration from computation:** A protocol id is fixed in the registry and assigned once, while the shared set is computed per connection by intersection; do not use one verb for both.
- **Write in the direction of the wire:** State what a peer sends, then what a receiver does with it, and never describe a receiver's local inputs as protocol messages ("each peer sends its own set", not "the wire carries two sets").
- **Name the standard, do not explain it:** For a wire encoding, name the specific one and cite it (`unsigned varint`) instead of explaining how the encoding works.
- **State properties by name:** When a result depends on commutativity, determinism, symmetry, or independence from the initiator role, name the property and say what makes it hold.
- **Use the term of art:** Say protocol id or identifier, not number, and shared set or active set, not table, rather than replacing an established term with a plainer synonym.
- **Review before rewriting:** A pass over the notes starts with findings and applies targeted fixes, and tree, filenames, titles, and section anatomy stay as they are unless the user asks for a structural change.

## Structure & length

- **`shipped` notes (~45–75 lines, hard cap `<= 110` body lines except `07-benchmarks/`):**
  1. `# Title` + 1–2 sentence introduction naming what the layer or protocol does in `ethp2p`.
  2. `## Motivation`: Why Ethereum needs this (factual physical, bandwidth, latency, or adversarial justification; zero drama or archaeology).
  3. `## Technical details`: Optional `<= 62`-column wire grammar or ASCII sketch plus `###` subsections in concise narrative prose (strictly protocol-level and language-agnostic).
  4. `## Limits & caveats`: Honest protocol-level limits, preconditions, and non-goals.
  5. `## Upcoming work`: Optional; include when genuine follow-up work exists, omit if none.
  6. `## Implementation notes`: Concise narrative mapping protocol capabilities to the Go reference packages/files, library-specific caveats, and measured results.
- **`proposal` notes (~35–65 lines, hard cap `<= 80` body lines except `08-pqai/01-roadmap.md`):**
  1. `# Title`
  2. `> **Proposal: not implemented.**` immediately below the title (may include a brief clarifying note).
  3. 1–2 sentence introduction.
  4. `## Motivation`: Why this matters under Ethereum's constraints.
  5. `## Technical details`: Proposed language-agnostic protocol design in `###` narrative subsections (zero fake Go snippets calling nonexistent APIs).
  6. `## Limits & caveats`: Known trade-offs, risks, or failure modes.
  7. `## Upcoming work`: Open questions and empirical kill criteria.
  8. `## Implementation notes`: `Not yet implemented in the reference Go stack.` plus any shipped building blocks it targets.

## Neutral tone calibration (BAD -> GOOD)

See `.agents/skills/ethp2p-writing/SKILL.md` for the full writing standard; key contrasts:

| Pattern | BAD (do not write) | GOOD (write this instead) |
| --- | --- | --- |
| Polemical framing | *"When a networking library runs its own hidden peer policies, Ethereum clients end up fighting the stack."* | *"When both the client and the networking layer manage peers (evicting, scoring, throttling, or retrying dials), their policies can conflict."* |
| Motivational dramatization | *"Opening thousands of short-lived streams per slot leaves no budget for negotiation, burning uplink and exhausting tight slot deadlines."* | *"Every shard and every request opens its own stream, and each stream carries a protocol id; a string id costs tens of bytes per header."* |
| Jargon stacks | *"erasure-coded cut-through forwarding"*, *"store-and-forward serialization"*, *"agile identity"* | *"forwarding each verified shard before full reconstruction"*, *"waiting to receive and validate the whole object at each hop"*, *"identity"* |

## Verification

Before committing edits to `specs/`:

- Run `rumdl check specs/` with zero issues.
- Verify zero em-dashes appear in prose, tables, or banners, every prose paragraph is `<= 350` characters, and every line inside every fenced code block across all 27 notes is `<= 62` columns.
- Confirm zero `"cut-through"`, Go/library symbols, `uvarint`, RFC-2119 keywords, or project archaeology leak above `## Implementation notes` across non-benchmark notes.
- Verify every claim, limit, and command against live code on the current branch, and confirm every relative `.md` link resolves inside `specs/`.
- Run the site content build gate (`ETHP2P_ROOT=<repo> pnpm run build` in `site/`) and keep `specs/README.md` synchronized with the numbered folders and status counts.
