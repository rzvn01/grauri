import { useSyncExternalStore } from 'react'

/** A value outside of React that components can follow: the address, the choices of this browser, what lies over the page. */
export interface Store<T> {
  get: () => T
  set: (next: T) => void
  subscribe: (listener: () => void) => () => void
}
export function createStore<T>(value: T): Store<T> {
  const listeners = new Set<() => void>()
  return {
    get: () => value,
    set(next) {
      value = next
      for (const listener of listeners) listener()
    },
    subscribe(listener) {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
  }
}
export const useStore = <T>(store: Store<T>) => useSyncExternalStore(store.subscribe, store.get)
