import { createStore, useStore } from './lib/store'

const read = () => location.hash.replace(/^#\/?/, '').split('/').filter(Boolean).map(decodeURIComponent)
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
