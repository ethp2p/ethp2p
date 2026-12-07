// The site's tree: two columns of groups, each group a list of leaves, each leaf exactly one
// note under specs/. specs/ is the single source of truth: every numbered specs/NN-*/NN-*.md
// file is a leaf here and nothing else is a page. The content plugin (vite.config.ts) enforces
// that at build time, together with each group's `count`, each note's front-matter `status`,
// and the editorial rules in src/lint.ts (see specs/AGENTS.md).
//
// This module is pure data: vite.config.ts reads it in Node, and the browser only ever sees the
// manifest the plugin derives from it.

/** ● shipped: code and tests on the branch · ○ proposal: not built. Nothing else. */
export type Status = 'shipped' | 'proposal'

/** Which Ethereum a leaf serves. `dual` is the shared core both regimes run (the default);
 *  `pqai` is Post-Quantum & AI-native; `classical` is today's interop and transition path.
 *  The tree marks `pqai` leaves and lets the reader spotlight either regime. */
export type Regime = 'classical' | 'dual' | 'pqai'

export type LeafDef = { slug: string; title: string; status: Status; regime: Regime; file: string }
export type GroupDef = {
  slug: string
  title: string
  side: 'trunk' | 'aside'
  /** [shipped, total], as published; the build fails if the leaves disagree. */
  count: [number, number]
  leaves: LeafDef[]
}

const leaf = (dir: string) => (slug: string, title: string, status: Status, file: string, regime: Regime = 'dual'): LeafDef => ({
  slug,
  title,
  status,
  regime,
  file: `specs/${dir}/${file}`,
})

const F = leaf('00-foundations')
const T = leaf('01-transport')
const P = leaf('02-peering')
const B = leaf('03-broadcast')
const R = leaf('04-rpc-and-sync')
const V = leaf('05-privacy')
const A = leaf('06-adoption')
const M = leaf('07-benchmarks')
const Q = leaf('08-pqai')

export const TREE: GroupDef[] = [
  {
    slug: 'foundations', title: 'Foundations', side: 'trunk', count: [5, 5],
    leaves: [
      F('overview', 'Overview & principles', 'shipped', '01-overview.md'),
      F('identity', 'Identity & profiles', 'shipped', '02-identity-and-profiles.md'),
      F('spans', 'Consensus-timed spans & budgets', 'shipped', '03-spans-and-budgets.md'),
      F('wire', 'Wire framing & outcome codes', 'shipped', '04-wire-and-outcomes.md'),
      F('enr', 'ENR & peer addressing', 'shipped', '05-enr.md'),
    ],
  },
  {
    slug: 'transport', title: 'Transport', side: 'trunk', count: [5, 5],
    leaves: [
      T('quic', 'QUIC, TLS & hybrid key exchange', 'shipped', '01-quic-and-tls.md'),
      T('streams', 'Streams & RFC 9218 priorities', 'shipped', '02-streams-and-priorities.md'),
      T('hello', '`HELLO` & protocol intersection', 'shipped', '03-hello.md'),
      T('lifecycle', 'Connection lifecycle & events', 'shipped', '04-connection-lifecycle.md'),
      T('datagrams', 'RFC 9221 datagrams', 'shipped', '05-datagrams.md'),
    ],
  },
  {
    slug: 'peering', title: 'Peering', side: 'trunk', count: [1, 2],
    leaves: [
      P('peer-book', 'Client-owned book & diversity', 'shipped', '01-peer-book.md'),
      P('discovery-v5', 'Discovery v5 (external seam)', 'proposal', '02-discovery-v5.md'),
    ],
  },
  {
    slug: 'broadcast', title: 'Broadcast', side: 'trunk', count: [2, 3],
    leaves: [
      B('framework', 'Framework & wire protocol', 'shipped', '01-framework-and-protocol.md'),
      B('reed-solomon', 'Reed-Solomon & receiver steering', 'shipped', '02-reed-solomon.md'),
      B('2d-reed-solomon', '2D Reed-Solomon (tensor)', 'proposal', '03-2d-reed-solomon.md', 'pqai'),
    ],
  },
  {
    slug: 'rpc', title: 'RPC & Sync', side: 'trunk', count: [2, 2],
    leaves: [
      R('reqresp', 'Zero-negotiation RPC (`reqresp`)', 'shipped', '01-reqresp.md'),
      R('reconcile', 'GF(2⁶⁴) BCH set reconciliation', 'shipped', '02-reconcile.md', 'pqai'),
    ],
  },
  {
    slug: 'privacy', title: 'Privacy', side: 'trunk', count: [1, 2],
    leaves: [
      V('oblivious-pull', '4-peer XOR-PIR oblivious pull', 'shipped', '01-oblivious-pull.md', 'pqai'),
      V('anonymous-broadcast', 'Anonymous broadcast', 'proposal', '02-anonymous-broadcast.md', 'pqai'),
    ],
  },
  {
    slug: 'adoption', title: 'Adoption & Interop', side: 'aside', count: [2, 4],
    leaves: [
      A('libp2p-coexistence', 'Shared-socket libp2p coexistence', 'shipped', '01-libp2p-coexistence.md', 'classical'),
      A('stackhost-gossipsub', 'Stock GossipSub on `ethp2p.Stack`', 'shipped', '02-stackhost-gossipsub.md', 'classical'),
      A('prysm-shim', 'Prysm zero-diff sync shim', 'proposal', '03-prysm-shim.md', 'classical'),
      A('execution-payloads', 'Execution payloads over RS', 'proposal', '04-execution-payloads.md', 'classical'),
    ],
  },
  {
    slug: 'benchmarks', title: 'Benchmarks & Fault Gates', side: 'aside', count: [2, 3],
    leaves: [
      M('shadow-simnet', '500-node Shadow & Simnet matrix', 'shipped', '01-shadow-and-simnet.md'),
      M('faulty-mesh', '15%-faulty mesh + loss + churn', 'shipped', '02-fault-gates-and-churn.md'),
      M('fuzz-budget', 'Hostile-wire fuzz & B/op budget', 'proposal', '03-fuzz-and-alloc-budget.md'),
    ],
  },
  {
    slug: 'pqai', title: 'Post-Quantum & AI (PQAI)', side: 'aside', count: [0, 1],
    leaves: [Q('roadmap', 'Classical → PQAI threat & roadmap', 'proposal', '01-roadmap.md', 'pqai')],
  },
]

/** Exempt from src/lint.ts's length caps only: the benchmark receipts (tables) and the PQAI
 *  transition table. Anatomy, quarantine and every other rule still apply to them. */
export const LONG_FORM = new Set([
  'specs/07-benchmarks/01-shadow-and-simnet.md',
  'specs/07-benchmarks/02-fault-gates-and-churn.md',
  'specs/08-pqai/01-roadmap.md',
])
