import { loaders, type Doc } from 'virtual:ethp2p/manifest'

// One promise per doc, kept, so `use()` sees the same promise on every render and a hover
// preload is the same fetch a click later waits on.
const cache = new Map<string, Promise<Doc>>()

export function docPromise(id: string): Promise<Doc> {
  let p = cache.get(id)
  if (!p) {
    p = loaders[id]().then(m => m.default)
    cache.set(id, p)
  }
  return p
}



export const preload = (id: string) => void docPromise(id)
