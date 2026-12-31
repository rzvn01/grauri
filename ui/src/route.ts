import { createStore, useStore } from './lib/store'

const decoded = (part: string) => {
  try {
    return decodeURIComponent(part)
  } catch {
    return part
  }
}
const read = () => location.hash.replace(/^#\/?/, '').split('/').filter(Boolean).map(decoded)
const now = createStore(read())
addEventListener('hashchange', () => {
  now.set(read())
  scrollTo(0, 0)
})
/** The parts of the address, for example collections, docs, search. */
export const useRoute = () => useStore(now)
export const go = (to: string) => {
  location.hash = to
}
