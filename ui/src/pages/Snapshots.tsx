import { useMutation, useQuery } from '@tanstack/react-query'
import { Plus } from 'lucide-react'
import { useState } from 'react'
import { call, client, download, link, useCollections, useInfo, useRights, type Collection, type Snapshot } from '@/api'
import { ask, notify, report } from '@/messages'
import { Badge, Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Select } from '@/parts/ui/form'
import { RowActions } from '@/parts/ui/menu'
import { Cell, HeadCell, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { messageOf, pointsText, size, utc } from '@/words'

export function Snapshots() {
  const { data: all } = useCollections()
  const { data: server } = useInfo()
  const { admin, edit, create, all: everything } = useRights()
  const names = all?.map((c) => c.name) ?? []
  const places: [string, string][] = [...(everything ? [['', '/snapshots'] as [string, string]] : []), ...names.map((n) => [n, link(n) + '/snapshots'] as [string, string])]
  const [of, setOf] = useState<string | null>(null)
  const chosen = of ?? places[0]?.[1] ?? ''
  const list = useQuery({
    queryKey: ['snapshots', names.join('\n'), everything],
    enabled: !!all,
    queryFn: async () => {
      const lists = await Promise.all(places.map(async ([n, path]) => (await call<Omit<Snapshot, 'of' | 'path'>[]>('GET', path).catch(() => [])).map((s) => ({ ...s, of: n, path }))))
      const deleted = everything ? await call<(Omit<Snapshot, 'of' | 'path'> & { collection: string })[]>('GET', '/deleted/snapshots').catch(() => []) : []
      return [...lists.flat(), ...deleted.map((s) => ({ ...s, of: s.collection, path: link(s.collection) + '/snapshots', deleted: true }))].sort((a, b) => b.creation_time.localeCompare(a.creation_time))
    },
  })
  const reload = () => client.invalidateQueries({ queryKey: ['snapshots'] })
  const make = useMutation({ mutationFn: () => call<{ name: string }>('POST', chosen), onSuccess: (s) => { notify(`${s.name} was created`); void reload() }, onError: report })
  const recover = useMutation({
    mutationFn: (s: Snapshot) => call('PUT', s.path + '/recover', { location: `file:///snapshots/${s.of ? s.of + '/' : ''}${s.name}`, replace: true }),
    onSuccess: (_, s) => { notify(s.of ? `${s.of} was restored` : 'The collections were restored'); void client.invalidateQueries({ queryKey: ['collections'] }); void reload() },
    onError: report,
  })
  async function restore(s: Snapshot) {
    if (recover.isPending) return
    const exists = async () => !s.of || (await call<{ exists: boolean }>('GET', link(s.of) + '/exists')).exists
    let known: boolean | undefined
    for (let now = await exists(); now !== known; now = await exists()) {
      known = now
      const text = !s.of ? 'Collections of the snapshot replace the present ones with the same name. All their present points are deleted.'
        : now ? `${s.of} exists now with ${pointsText((await call<Collection>('GET', link(s.of))).points_count)}. They are deleted and replaced by those of the snapshot.`
        : `${s.of} does not exist now. It is made again from the snapshot.`
      const title = !s.of ? 'Restore all collections?' : now ? `Replace ${s.of}?` : `Restore ${s.of}?`
      if (!(await ask({ title, text: `${text}\n\n${s.name}`, ok: now ? 'Delete and restore' : 'Restore', danger: now || undefined }))) return
    }
    recover.mutate(s)
  }
  async function remove(s: Snapshot) {
    if (!(await ask({ title: 'Delete this snapshot?', text: s.name, ok: 'Delete snapshot', danger: true }))) return
    await call('DELETE', `${s.path}/${encodeURIComponent(s.name)}`)
    notify('Snapshot deleted')
    await reload()
  }
  return (
    <>
      <PageHeader title="Snapshots" about={`Files next to the data: for moving collections, or before a risky change. They are not a backup, because they are on the same storage.${server?.own_volumes ? ' These are the files of the pod that leads.' : ''}`}>
        {edit && !!places.length && (
          <>
            <Select aria-label="Snapshot of" value={chosen} onChange={(e) => setOf(e.target.value)}>{places.map(([n, p]) => <option key={p} value={p}>{n || 'All collections'}</option>)}</Select>
            <Button variant="primary" aria-disabled={make.isPending || undefined} onClick={() => make.isPending || make.mutate()}><Plus />{make.isPending ? 'Creating …' : 'Create snapshot'}</Button>
          </>
        )}
      </PageHeader>
      {list.data?.length ? (
        <Table>
          <TableHead><HeadCell>File</HeadCell><HeadCell className="w-1/5 max-sm:hidden">Of</HeadCell><HeadCell className="w-44 max-sm:hidden">Created</HeadCell><HeadCell numeric className="w-28 max-sm:w-20">Size</HeadCell><HeadCell className="w-60 max-sm:w-28"><span className="sr-only">Actions</span></HeadCell></TableHead>
          <tbody>
            {list.data.map((s) => (
              <Row key={s.path + s.name}>
                <Cell className="font-semibold" title={s.name}>{s.name}<SecondLine>{s.deleted && 'Deleted, '}{utc(s.creation_time)}</SecondLine></Cell>
                <Cell className="max-sm:hidden">{s.of || 'All collections'}{s.deleted && <span className="ml-2"><Badge>Deleted</Badge></span>}</Cell>
                <Cell className="text-muted max-sm:hidden">{utc(s.creation_time)}</Cell>
                <Cell numeric>{size(s.size)}</Cell>
                <Cell>
                  <RowActions of={s.name} narrow="sm" all={[
                    (s.of ? create : admin) && { name: recover.isPending && recover.variables === s ? 'Restoring …' : 'Restore', run: () => void restore(s).catch(report) },
                    { name: 'Download', run: () => void download(`${s.path}/${encodeURIComponent(s.name)}`, s.name).catch(report) },
                    edit && { name: 'Delete', run: () => void remove(s).catch(report) },
                  ]} />
                </Cell>
              </Row>
            ))}
          </tbody>
        </Table>
      ) : (
        <Nothing>{list.data ? 'There are no snapshots.' : list.error ? messageOf(list.error) : 'Loading …'}</Nothing>
      )}
    </>
  )
}
