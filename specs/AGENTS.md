# Engineering notes in `specs/`

Use the [ethp2p-writing skill](../.agents/skills/ethp2p-writing/SKILL.md) for outlines, drafting, revision and review.
Its [physical constraints specimen](../.agents/skills/ethp2p-writing/references/physical-constraints.md) sets the standard for sustained prose.

Write a principal engineer's account of a design for skeptical peers.
Each page should give readers enough context to evaluate the decision, understand the behavior and challenge the evidence.
Choose the sections and length the subject requires.
When discussing alternatives, put the detailed comparison last.

## Publication

Every numbered note has a title and a front matter `status` matching the site tree.

- `shipped` describes behavior verified against the current implementation and tests.
  Identify untested cases, derived results and limits of the evidence.
- `proposal` opens with `> **Proposal: not implemented.**` immediately below the title.
  Distinguish existing components from proposed behavior.
  Explain what evidence would justify adopting or abandoning the design.

Optional `requires` entries are relative paths to notes inside `specs/`.
Keep the index, tree, links and status counts consistent when changing the published collection.

## Protocol and implementation

Keep the design language-independent.
Include every choice that changes interoperability, even when a library determines it.
For example, padding that changes a shard commitment belongs with the wire construction.
Put Go names, library versions, source mappings and harness commands in `## Implementation notes` when needed.
Benchmark reports can discuss their harness directly.
Explain the behavior instead of copying Go type declarations.

Use sentence case and established protocol terminology.
PQAI means Post-Quantum & AI.
Avoid em dashes, uppercase RFC 2119 directives, and labels such as “crypto-agile” or “agile identity”.
Write one sentence per Markdown source line and group related sentences into paragraphs.
Keep fenced examples within 62 columns so they fit the reading area.

## Verification

Check the protocol claims, references, measurements and commands against their sources.
Run `rumdl check specs/` at the repository root.
From `site/`, run `pnpm run check` and `ETHP2P_ROOT="$(git rev-parse --show-toplevel)" pnpm run build`.
Review the rendered note for legibility and verify any equations, diagrams and worked examples.
