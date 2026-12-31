import { QueryClient, useQuery } from '@tanstack/react-query'

export type Role = 'admin' | 'editor' | 'reader'
export interface Me { username: string; name: string; role: Role; collections: string[] | null; mustChange: boolean; company: boolean }
/** `company`: name of the accounts from the identity provider, if there is one. */
export interface Session { user: Me | null; open: boolean; users: boolean; company: string | null }
export interface Info { version: string; models: { name: string; size: number }[]; backups: boolean; last_backup: number | null; backup_hours: number | null; leader: boolean | null; own_volumes?: boolean; memory: number | null; instance: string | null; now: number; disk?: { free: number; size: number; reserve: number } | null }
export interface DenseVector { size: number; distance: string; datatype?: string; multivector_config?: object | null; hnsw_config?: object; quantization_config?: object }
export interface Collection {
  points_count: number
  indexed_vectors_count: number
  warnings?: { message: string }[]
  config: { params: { vectors?: DenseVector | Record<string, DenseVector>; sparse_vectors?: Record<string, { modifier?: string }> }; quantization_config?: Record<string, object> | null; [k: string]: unknown }
  payload_schema: Record<string, { data_type: string; params?: { scoring?: unknown } }>
}
export type Id = number | string
export interface Point { id: Id; score?: number; payload?: Record<string, unknown>; vector?: unknown }
/** Why a point is or is not in a result, for every level of a query. */
export interface Failed { at: string; rule: string; condition?: unknown; values?: unknown[]; needs?: number; matched?: number; conditions?: Failed[] }
export interface Why { exists?: boolean; returned?: boolean; place?: number | null; score?: number | null; rank?: number | null; ties?: number; compared?: number; failed?: Failed[]; reason: string | null; message: string }
export interface Snapshot { name: string; size: number; creation_time: string; of: string; path: string; deleted?: boolean }
/** `moment` and `until`: every time between them can be restored. Backups of older versions do not have them. */
export interface BackupEntry { name: string; size: number; collections: Record<string, number>; check: { time: string; result: string; problem: string | null } | null; moment?: string; until?: string }
export interface Limits { role: Role; collections: string[] | null; documents: Record<string, unknown> }
export interface Account extends Limits { username: string; name: string; disabled: boolean; mustChange: boolean; locked: boolean; company: boolean; created: number; lastLogin: number | null }
export interface ApiKey extends Limits { id: string; name: string; by: string; created: number; expires: number | null }

export class SignedOutError extends Error {}
/** The server may have received the request and may still be working on it. */
export class NoAnswerError extends Error {}

/** The dashboard is at `<server>/dashboard/`, so the interface is one step up. */
const at = (path: string) => '..' + path
const head = { 'content-type': 'application/json', 'x-grauri-page': '1' }

export async function call<T>(method: string, path: string, body?: unknown, asText = false): Promise<T> {
  // A browser turns such a part into the address above it, which is something else.
  if (path.split('?')[0]!.split('/').some((p) => p === '.' || p === '..')) throw Error('A name of only dots cannot be used here.')
  let r: Response
  try {
    r = await fetch(at(path), { method, headers: head, body: body === undefined ? undefined : JSON.stringify(body) })
  } catch {
    throw new NoAnswerError('The server does not answer. It may be restarting; try again in a moment.')
  }
  if (asText && r.ok && r.headers.get('content-type') === 'application/octet-stream') {
    void r.body?.cancel()
    return 'The answer is a file.' as T
  }
  const text = await r.text().catch(() => '')
  let v: { result?: T; status?: { error?: string } }
  try {
    v = JSON.parse(text)
  } catch {
    v = {}
  }
  if (r.status === 401 && !path.startsWith('/auth/')) {
    void client.invalidateQueries({ queryKey: ['me'] })
    throw new SignedOutError('You are signed out.')
  }
  if (!r.ok) throw v.status?.error ? Error(v.status.error) : new NoAnswerError(`The server answered ${r.status}.`)
  return asText && v.result === undefined ? (text as T) : (v.result as T)
}

export async function download(path: string, name: string) {
  const r = await fetch(at(path))
  if (!r.ok) throw Error(r.status === 429 ? 'Too many downloads at once. Try again later.' : 'The file could not be read.')
  const url = URL.createObjectURL(await r.blob())
  Object.assign(document.createElement('a'), { href: url, download: name }).click()
  setTimeout(() => URL.revokeObjectURL(url), 60000)
}

export const client = new QueryClient({ defaultOptions: { queries: { retry: 1, staleTime: 5000, refetchOnWindowFocus: true } } })
export const link = (name: string) => '/collections/' + encodeURIComponent(name)

export const useSession = () => useQuery({ queryKey: ['me'], queryFn: () => call<Session>('GET', '/auth/me'), staleTime: 60000 })
/** The time in the name of a backup, in seconds: 20261222T183841Z. */
export const timeOf = (backup: string) => Date.parse(backup.replace(/^(\d{4})(\d\d)(\d\d)T(\d\d)(\d\d)(\d\d)Z$/, '$1-$2-$3T$4:$5:$6Z')) / 1000
export const useInfo = () =>
  useQuery({
    queryKey: ['info'],
    refetchInterval: 15000,
    queryFn: async () => {
      const info = await call<Info>('GET', '/info')
      // Only the leader remembers the last backup; the others look at the list.
      if (info.backups && !info.last_backup) {
        const all = await call<BackupEntry[]>('GET', '/backups').catch(() => [])
        info.last_backup = all.length ? timeOf(all[all.length - 1]!.name) : null
      }
      return info
    },
  })
export const useCollections = () =>
  useQuery({
    queryKey: ['collections'],
    refetchInterval: 15000,
    queryFn: async () => {
      const names = (await call<{ collections: { name: string }[] }>('GET', '/collections')).collections.map((c) => c.name).sort()
      const [infos, aliases] = await Promise.all([
        Promise.all(names.map((n) => call<Collection>('GET', link(n)).catch(() => null))),
        call<{ aliases: { alias_name: string; collection_name: string }[] }>('GET', '/aliases').catch(() => ({ aliases: [] })),
      ])
      return names.map((name, i) => ({ name, info: infos[i] ?? null, aliases: aliases.aliases.filter((a) => a.collection_name === name).map((a) => a.alias_name) }))
    },
  })
export const useCollection = (name: string, enabled = true) => useQuery({ enabled, queryKey: ['collections', name], queryFn: () => call<Collection>('GET', link(name)) })

/** What this person may do. Without an API key on the server, everybody may do everything. */
export function useRights() {
  const { data } = useSession()
  const role: Role = data?.open ? 'admin' : (data?.user?.role ?? 'reader')
  const some = data?.user?.collections ?? null
  return { admin: role === 'admin', edit: role !== 'reader', create: role !== 'reader' && !some, all: !some }
}

export type Vector = { name: string; kind: 'dense' | 'multi' | 'sparse'; size: number; text: string }
export function vectorsOf(info: Collection): Vector[] {
  const { vectors = {}, sparse_vectors = {} } = info.config.params
  const dense = typeof vectors.size === 'number' ? { '': vectors as DenseVector } : (vectors as Record<string, DenseVector>)
  return [
    ...Object.entries(dense).map(([name, v]) => ({ name, kind: v.multivector_config ? ('multi' as const) : ('dense' as const), size: v.size, text: `${name ? name + ': ' : ''}${v.size} × ${v.distance}${v.multivector_config ? ', multi-vector' : ''}` })),
    ...Object.entries(sparse_vectors).map(([name, v]) => ({ name, kind: 'sparse' as const, size: 0, text: `${name}: sparse${v.modifier === 'idf' ? ', IDF' : ''}` })),
  ]
}
