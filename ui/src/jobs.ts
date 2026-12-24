// Work of the server that takes long. It goes on when another page is opened, and nothing is started twice.
import { useQuery } from '@tanstack/react-query'
import { call, client, NoAnswerError, SignedOutError } from './api'
import { createStore, useStore } from './lib/store'
import { closeToast, notify, report } from './messages'
import { messageOf, sentence } from './words'

export type Job = 'backup' | 'check' | 'restore'
type Running = Record<Job, boolean>
/** What this page has started, with a text about it. */
const own = createStore<Partial<Record<Job, string>>>({})
const ask = () => call<Running>('GET', '/backups/running')
const refresh = () => Promise.all(['backups', 'running', 'info', 'collections'].map((k) => client.invalidateQueries({ queryKey: [k] })))

let before: Running | null = null
/** What is going on, also when the schedule or somebody else has started it. */
export function useJobs(enabled: boolean): Partial<Record<Job, string>> {
  const mine = useStore(own)
  const { data } = useQuery({
    queryKey: ['running'],
    enabled,
    refetchInterval: (q) => (q.state.data && Object.values(q.state.data).some(Boolean) ? 2000 : 10000),
    queryFn: async () => {
      const now = await ask()
      const ended = before && (Object.keys(now) as Job[]).some((k) => before![k] && !now[k])
      before = now
      if (ended) for (const k of ['backups', 'info', 'collections']) void client.invalidateQueries({ queryKey: [k] })
      return now
    },
  })
  return {
    backup: mine.backup ?? (data?.backup ? 'A backup is being made' : undefined),
    check: mine.check ?? (data?.check ? 'A backup is being checked' : undefined),
    restore: mine.restore ?? (data?.restore ? 'A restore is running' : undefined),
  }
}

/** How the last job ended. It stays on the page, because people look away while a job runs. */
export const outcome = createStore<{ text: string; bad: boolean } | null>(null)
export async function tellEnd<T>(work: Promise<T>, text: (result: T) => string) {
  try {
    const good = text(await work)
    outcome.set({ text: good, bad: false })
    notify(good)
  } catch (e) {
    if (!(e instanceof SignedOutError)) outcome.set({ text: sentence(messageOf(e)), bad: true })
    report(e)
  }
}

const stay = (e: BeforeUnloadEvent) => e.preventDefault()

/** Runs one job of a kind at a time. `tell` changes the text about it. */
export async function start<T>(job: Job, text: string, run: (tell: (text: string) => void) => Promise<T>): Promise<T> {
  if (own.get()[job]) throw Error('This is running already.')
  const tell = (text: string) => own.set({ ...own.get(), [job]: text })
  closeToast()
  outcome.set(null)
  tell(text)
  if (job === 'restore') addEventListener('beforeunload', stay)
  try {
    return await run(tell)
  } catch (e) {
    // A proxy in between may give up earlier than the server.
    if (e instanceof NoAnswerError && (await ask().catch(() => null))?.[job]) throw Error('The connection ended, but the server is still working on it. This page shows when it is done; look at the result then.')
    throw e
  } finally {
    if (job === 'restore') removeEventListener('beforeunload', stay)
    own.set({ ...own.get(), [job]: undefined })
    void refresh()
  }
}
