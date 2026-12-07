declare module 'virtual:ethp2p/manifest' {
  /** ● shipped · ○ proposal (src/tree.ts). */
  export type Status = 'shipped' | 'proposal'
  /** classical · dual (shared core) · pqai (src/tree.ts). */
  export type Regime = 'classical' | 'dual' | 'pqai'
  /** One note per leaf; `id` names its doc chunk, `url` is its route. */
  export type Leaf = { slug: string; title: string; status: Status; regime: Regime; url: string; id: string }
  export type Group = { slug: string; title: string; side: 'trunk' | 'aside'; count: [number, number]; leaves: Leaf[] }
  export type Doc = {
    title: string
    /** Rendered at build time (src/render.ts); internal links already point at app routes. */
    html: string
    requires: { title: string; url: string }[]
  }
  export const groups: Group[]
  export const loaders: Record<string, () => Promise<{ default: Doc }>>
}
