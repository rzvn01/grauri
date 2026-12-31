import { useMutation } from '@tanstack/react-query'
import { useEffect, useState, type SyntheticEvent } from 'react'
import { call, client, link, useCollection, useInfo, useRights, vectorsOf, type Collection, type Id, type Failed, type Info, type Point, type Why } from '@/api'
import { createStore, useStore } from '@/lib/store'
import { ask, notify, report } from '@/messages'
import { Bar, Code, Nothing, PageHeader, Part } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { ErrorText, Field, Input, Select, Textarea } from '@/parts/ui/form'
import { Cell, HeadCell, Row, Table, TableHead } from '@/parts/ui/table'
import { go } from '@/route'
import { count, messageOf, plain, pointsText } from '@/words'

/** A point to look for others like it, from any list. */
const similar = createStore<Id | null>(null)
const idOf = (text: string): Id => (/^\d+$/.test(text) ? Number(text) : text)
function readFilter(text: string): unknown {
  if (!text.trim()) return undefined
  try {
    return JSON.parse(text)
  } catch (e) {
    throw Error('The filter is not valid JSON: ' + messageOf(e))
  }
}

export function CollectionPage({ name, tab }: { name: string; tab: string }) {
  const { data: info, error } = useCollection(name)
  const { data: server } = useInfo()
  if (!info) return <Nothing>{error ? messageOf(error) : 'Loading …'}</Nothing>
  const tabs = [['search', 'Search'], ['points', 'Points'], ['settings', 'Settings']] as const
  return (
    <>
      <PageHeader title={name} from={{ name: 'Collections', to: '#/collections' }} about={`${pointsText(info.points_count)} · ${vectorsOf(info).map((v) => v.text).join(' · ') || 'no vectors'}`} />
      <nav aria-label="Collection" className="flex shrink-0 gap-6 border-b px-(--edge)">
        {tabs.map(([to, text]) => (
          <a key={to} href={`#/collections/${encodeURIComponent(name)}/${to}`} aria-current={tab === to ? 'page' : undefined} className="-mb-px border-b-2 border-transparent py-2 text-muted hover:text-ink aria-[current=page]:border-action aria-[current=page]:font-semibold aria-[current=page]:text-ink">{text}</a>
        ))}
      </nav>
      {tab === 'points' ? <Points name={name} /> : tab === 'settings' ? <Settings name={name} info={info} /> : <Search name={name} info={info} server={server} />}
    </>
  )
}

interface Way { text: string; using: string; query: (text: string) => unknown }
function waysOf(info: Collection, server?: Info): Way[] {
  const vectors = vectorsOf(info)
  const dense = vectors.filter((v) => v.kind === 'dense')
  const within = (n: string) => (n ? ` in ${n}` : '')
  return [
    ...(server?.models ?? []).flatMap((m) => dense.filter((v) => v.size === m.size).map((v) => ({ text: `Meaning${within(v.name)} (${m.name})`, using: v.name, query: (text: string) => ({ text, model: m.name }) }))),
    ...vectors.filter((v) => v.kind === 'sparse').map((v) => ({ text: `Words in ${v.name} (BM25)`, using: v.name, query: (text: string) => ({ text, model: 'qdrant/bm25' }) })),
    ...Object.entries(info.payload_schema).filter(([, s]) => s.data_type === 'text' && s.params?.scoring).map(([f]) => ({ text: `Words in the field ${f}`, using: f, query: (text: string) => ({ text }) })),
    ...vectors.filter((v) => v.kind !== 'sparse' || !dense.length).map((v) => ({ text: `Like the point with this ID${v.name ? ', by ' + v.name : ''}`, using: v.name, query: idOf })),
  ]
}

/** Asks why one point is not in the result that is shown. */
function WhyNot({ name, body }: { name: string; body: object }) {
  const [id, setId] = useState('')
  const why = useMutation({ mutationFn: (id: string) => call<Why>('POST', link(name) + '/points/explain', { ...body, id: idOf(id.trim()) }) })
  const w = why.data
  const facts = w && [
    ['Place in the result', w.place ?? undefined],
    ['Score', w.score?.toFixed(4)],
    ['Exact rank', w.rank ? `${count(w.rank)} of ${count(w.compared ?? 0)}${w.ties ? `, ${count(w.ties)} others have the same score` : ''}` : undefined],
  ].filter(([, v]) => v !== undefined)
  return (
    <details className="border-t px-(--edge) py-3">
      <summary className="w-max text-[13px] text-action underline-offset-3 hover:underline">Why not?</summary>
      <form className="mt-2 flex flex-wrap items-end gap-3" onSubmit={(e) => { e.preventDefault(); if (id.trim()) why.mutate(id) }}>
        <Field name="ID of the point you expected" className="w-96"><Input value={id} onChange={(e) => setId(e.target.value)} required autoComplete="off" /></Field>
        <Button type="submit" aria-disabled={why.isPending || undefined}>Explain</Button>
      </form>
      <div aria-live="polite" className="mt-3 max-w-[110ch]">
        {why.error ? <ErrorText>{messageOf(why.error)}</ErrorText> : w && (
          <>
            <p className="font-semibold">{w.message.charAt(0).toUpperCase() + w.message.slice(1)}.</p>
            <dl className="mt-1 grid grid-cols-[max-content_minmax(0,1fr)] gap-x-4">{facts?.map(([k, v]) => <div key={k} className="contents"><dt className="text-muted">{k}</dt><dd>{v}</dd></div>)}</dl>
            {!!w.failed?.length && <FailedList all={w.failed} />}
          </>
        )}
      </div>
    </details>
  )
}

const FailedList = ({ all }: { all: Failed[] }) => (
  <ul className="mt-2 grid gap-1.5">
    {all.map((f) => (
      <li key={f.at} className="wrap-anywhere">
        <code className="font-mono text-[13px]">{f.at}</code>
        {f.conditions ? ` needs ${f.needs}, and ${f.matched} matched` : f.rule === 'must_not' ? ' must not match, but does' : ' does not match'}
        {f.condition !== undefined && <code className="block font-mono text-[13px] text-muted">{JSON.stringify(f.condition)}</code>}
        {f.values && <span className="block text-muted">The point has {f.values.length ? f.values.map((v) => JSON.stringify(v)).join(', ') : 'no such field'}</span>}
        {f.conditions && <div className="pl-4"><FailedList all={f.conditions} /></div>}
      </li>
    ))}
  </ul>
)

function Search({ name, info, server }: { name: string; info: Collection; server?: Info }) {
  const ways = waysOf(info, server)
  const [text, setText] = useState('')
  const [how, setHow] = useState(0)
  const [limit, setLimit] = useState('10')
  const [filter, setFilter] = useState('')
  const wanted = useStore(similar)
  const run = useMutation({
    mutationFn: async ({ text, way }: { text: string; way: Way }) => {
      const start = performance.now()
      const body = { query: way.query(text.trim()), using: way.using || undefined, limit: Number(limit), with_payload: true, filter: readFilter(filter) }
      const { points } = await call<{ points: Point[] }>('POST', link(name) + '/points/query', body)
      return { points, body, ms: Math.round(performance.now() - start) }
    },
  })
  const byId = ways.findIndex((w) => w.text.startsWith('Like the point'))
  useEffect(() => {
    if (wanted === null) return
    similar.set(null)
    const way = ways[byId]
    if (!way) return
    setText(String(wanted))
    setHow(byId)
    run.mutate({ text: String(wanted), way })
  }, [wanted]) // Only a new wish starts a search.
  const way = ways[Math.min(how, ways.length - 1)]
  const point = way?.text.startsWith('Like the point')
  if (!way) return <Nothing>This collection has no vectors and no text index with scoring, so there is nothing to search with. The points are under Points.</Nothing>
  return (
    <>
      <Bar onSubmit={(e) => { e.preventDefault(); if (text.trim()) run.mutate({ text, way }) }}>
        <Field name={point ? 'Point ID' : 'Search for'} className="min-w-60 flex-1"><Input value={text} onChange={(e) => setText(e.target.value)} required autoComplete="off" autoFocus /></Field>
        <Field name="How" className="w-76"><Select value={Math.min(how, ways.length - 1)} onChange={(e) => setHow(Number(e.target.value))}>{ways.map((w, i) => <option key={w.text} value={i}>{w.text}</option>)}</Select></Field>
        <Field name="Results" className="w-20"><Input type="number" min={1} max={200} required value={limit} onChange={(e) => setLimit(e.target.value)} /></Field>
        <Button type="submit" variant="primary" aria-disabled={run.isPending || undefined}>Search</Button>
        <FilterBox value={filter} onChange={setFilter} />
      </Bar>
      {run.error ? <Nothing>{messageOf(run.error)}</Nothing> : run.data ? (
        <section aria-live="polite" className={run.isPending ? 'opacity-60' : undefined}>
          <p className="px-(--edge) py-2 text-[13px] text-muted">{count(run.data.points.length)} found in {run.data.ms} ms</p>
          <PointList name={name} points={run.data.points} onGone={(id) => run.data.points.splice(run.data.points.findIndex((p) => p.id === id), 1)} />
          <WhyNot key={JSON.stringify(run.data.body)} name={name} body={run.data.body} />
        </section>
      ) : (
        <Nothing>{run.isPending ? 'Searching …' : way.text.startsWith('Meaning') ? 'Describe what you look for, in any language the model knows.' : point ? 'Enter the ID of a point.' : 'Enter what you look for.'}</Nothing>
      )}
    </>
  )
}

const FilterBox = ({ value, onChange }: { value: string; onChange: (v: string) => void }) => (
  <details className="w-full" open={!!value || undefined}>
    <summary className="w-max text-[13px] text-action underline-offset-3 hover:underline">Filter</summary>
    <Textarea aria-label="Filter as JSON" spellCheck={false} className="mt-2 font-mono text-[13px]" placeholder='{"must": [{"key": "language", "match": {"value": "en"}}]}' value={value} onChange={(e) => onChange(e.target.value)} />
  </details>
)

function PointList({ name, points, onGone }: { name: string; points: Point[]; onGone: (id: Id) => void }) {
  if (!points.length) return <Nothing>No points.</Nothing>
  return <ol className="border-t">{points.map((p) => <PointLine key={p.id} name={name} point={p} onGone={() => onGone(p.id)} />)}</ol>
}

function PointLine({ name, point: p, onGone }: { name: string; point: Point; onGone: () => void }) {
  const { edit } = useRights()
  const [vectors, setVectors] = useState<string | null>(null)
  const [gone, setGone] = useState(false)
  // Short values first: a title is easier to find above a long text.
  const fields = Object.entries(p.payload ?? {}).sort((a, b) => Number(plain(a[1]).length > 120) - Number(plain(b[1]).length > 120))
  async function look() {
    if (vectors !== null) return setVectors(null)
    const [full] = await call<Point[]>('POST', link(name) + '/points', { ids: [p.id], with_vector: true, with_payload: false })
    setVectors(JSON.stringify(full?.vector ?? null, null, 1).replace(/\n\s+(?=-?[\d.])/g, ' '))
  }
  async function remove(button: HTMLElement) {
    if (!(await ask({ title: `Delete the point ${p.id}?`, text: 'This cannot be undone.', ok: 'Delete point', danger: true }))) return
    await call('POST', link(name) + '/points/delete?wait=true', { points: [p.id] })
    const row = button.closest('li')
    const next = (row?.nextElementSibling ?? row?.previousElementSibling)?.querySelector<HTMLElement>('[data-delete]') ?? document.getElementById('main')
    setGone(true)
    onGone()
    next?.focus()
    notify('Point deleted')
    await client.invalidateQueries({ queryKey: ['collections'] })
  }
  if (gone) return null
  return (
    <li className="grid gap-x-6 gap-y-1 border-b px-(--edge) py-2.5 hover:bg-hover desk:grid-cols-[210px_minmax(0,1fr)_auto]">
      <p className="font-semibold wrap-anywhere">{String(p.id)}{p.score !== undefined && <span className="ml-3 font-medium text-action" title="Score">{p.score.toFixed(4)}</span>}</p>
      <dl className="grid min-w-0 grid-cols-[max-content_minmax(0,1fr)] gap-x-4 gap-y-0.5">
        {fields.length ? fields.map(([k, v]) => <div key={k} className="contents"><dt className="max-w-40 truncate text-muted" title={k}>{k}</dt><dd className="line-clamp-4 max-w-[130ch] wrap-anywhere whitespace-pre-wrap" title={plain(v).length > 300 ? plain(v) : undefined}>{plain(v)}</dd></div>) : <dt className="col-span-2 text-muted">No payload</dt>}
      </dl>
      <p className="flex items-start gap-3">
        <Button variant="link" onClick={() => { similar.set(p.id); go(`/collections/${encodeURIComponent(name)}/search`) }}>Find similar</Button>
        <Button variant="link" aria-expanded={vectors !== null} onClick={() => void look().catch(report)}>Vectors</Button>
        {edit && <Button variant="link" data-delete onClick={(e) => void remove(e.currentTarget).catch(report)}>Delete</Button>}
      </p>
      {vectors !== null && <Code className="col-span-full max-h-60 border">{vectors}</Code>}
    </li>
  )
}

function Points({ name }: { name: string }) {
  const [id, setId] = useState('')
  const [filter, setFilter] = useState('')
  const [points, setPoints] = useState<Point[] | null>(null)
  const [next, setNext] = useState<Id | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function load(more?: Id) {
    setBusy(true)
    setError('')
    try {
      if (id.trim() && more === undefined) {
        setPoints(await call<Point[]>('POST', link(name) + '/points', { ids: [idOf(id.trim())], with_payload: true }))
        return setNext(null)
      }
      const page = await call<{ points: Point[]; next_page_offset: Id | null }>('POST', link(name) + '/points/scroll', { limit: 25, offset: more, filter: readFilter(filter), with_payload: true })
      setPoints((old) => (more === undefined ? page.points : [...(old ?? []), ...page.points]))
      setNext(page.next_page_offset)
    } catch (e) {
      setError(messageOf(e))
    } finally {
      setBusy(false)
    }
  }
  useEffect(() => void load(), [name]) // The form starts the other ones.
  return (
    <>
      <Bar onSubmit={(e) => { e.preventDefault(); void load() }}>
        <Field name="ID" className="w-96"><Input value={id} onChange={(e) => setId(e.target.value)} placeholder="Empty shows all" autoComplete="off" /></Field>
        <Button type="submit" variant="primary" aria-disabled={busy || undefined}>Show</Button>
        <FilterBox value={filter} onChange={setFilter} />
      </Bar>
      {error && <Nothing>{error}</Nothing>}
      {points && !error && <PointList name={name} points={points} onGone={(gone) => setPoints((all) => all?.filter((p) => p.id !== gone) ?? null)} />}
      {next !== null && <p className="px-(--edge) py-4"><Button aria-disabled={busy || undefined} onClick={() => void load(next)}>Show more</Button></p>}
    </>
  )
}

const kinds = ['keyword', 'integer', 'float', 'bool', 'datetime', 'uuid', 'geo', 'text'] as const
function Settings({ name, info }: { name: string; info: Collection }) {
  const { edit, create } = useRights()
  const [error, setError] = useState('')
  const fields = Object.entries(info.payload_schema)
  const reload = () => client.invalidateQueries({ queryKey: ['collections'] })
  async function add(e: SyntheticEvent<HTMLFormElement>) {
    e.preventDefault()
    const form = e.currentTarget
    const f = new FormData(form)
    const kind = String(f.get('kind'))
    setError('')
    try {
      await call('PUT', link(name) + '/index?wait=true', { field_name: String(f.get('field')).trim(), field_schema: kind === 'text' ? { type: 'text', tokenizer: 'word', ascii_folding: true, scoring: { type: 'bm25' } } : kind })
      form.reset()
      notify('Index added')
      await reload()
    } catch (e) {
      setError(messageOf(e))
    }
  }
  async function removeIndex(field: string) {
    if (!(await ask({ title: `Remove the index on ${field}?`, text: 'Filters on it still work, but slower.', ok: 'Remove index', danger: true }))) return
    await call('DELETE', `${link(name)}/index/${encodeURIComponent(field)}?wait=true`)
    await reload()
  }
  async function remove() {
    if (!(await ask({ title: `Delete ${name}?`, text: `All ${count(info.points_count)} points are deleted. Snapshots and backups stay.`, ok: 'Delete collection', danger: true }))) return
    await call('DELETE', link(name))
    notify(`${name} was deleted`)
    go('/collections')
    await reload()
  }
  return (
    <>
      {info.warnings?.map((w) => <p key={w.message} className="border-b bg-warn-soft px-(--edge) py-2 text-warn">{w.message}</p>)}
      <Part title="Indexes on the payload" about="Filters on large collections are faster with an index. An index of the kind text also ranks by words and ignores accents.">
        {!!fields.length && (
          <div className="border-t">
            <Table>
              <TableHead><HeadCell>Field</HeadCell><HeadCell className="w-40">Kind</HeadCell><HeadCell className="w-32"><span className="sr-only">Actions</span></HeadCell></TableHead>
              <tbody>{fields.map(([f, s]) => <Row key={f}><Cell className="font-semibold">{f}</Cell><Cell className="text-muted">{s.data_type}</Cell><Cell className="text-right">{edit && <Button variant="link" onClick={() => void removeIndex(f).catch(report)}>Remove</Button>}</Cell></Row>)}</tbody>
            </Table>
          </div>
        )}
        {edit && (
          <form className="flex flex-wrap items-end gap-3 border-t px-(--edge) py-3" onSubmit={add}>
            <Field name="Field" className="w-64"><Input name="field" required placeholder="city or address.city" autoComplete="off" /></Field>
            <Field name="Kind" className="w-40"><Select name="kind">{kinds.map((k) => <option key={k}>{k}</option>)}</Select></Field>
            <Button type="submit">Add index</Button>
            <ErrorText>{error}</ErrorText>
          </form>
        )}
      </Part>
      <Part title="Configuration"><Code className="max-h-120">{JSON.stringify(info.config, null, 2)}</Code></Part>
      {create && <Part title="Delete this collection" about="Deletes it with all its points." actions={<Button className="text-late" onClick={() => void remove().catch(report)}>Delete collection</Button>} />}
    </>
  )
}
