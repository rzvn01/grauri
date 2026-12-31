import { useMutation, useQuery } from '@tanstack/react-query'
import { Download, Plus } from 'lucide-react'
import { useState } from 'react'
import { call, client, download, link, useCollections, useRights, type Snapshot } from '@/api'
import { ask, notify, report } from '@/messages'
import { Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Select } from '@/parts/ui/form'
import { Cell, HeadCell, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { messageOf, size, utc } from '@/words'

export function Snapshots() {
  const { data: all } = useCollections()
  const { edit, all: everything } = useRights()
  const names = all?.map((c) => c.name) ?? []
  const places: [string, string][] = [...(everything ? [['', '/snapshots'] as [string, string]] : []), ...names.map((n) => [n, link(n) + '/snapshots'] as [string, string])]
  const [of, setOf] = useState<string | null>(null)
  const chosen = of ?? places[0]?.[1] ?? ''
  const list = useQuery({
    queryKey: ['snapshots', names.join('\n'), everything],
    enabled: !!all,
    queryFn: async () => {
      const lists = await Promise.all(places.map(async ([n, path]) => (await call<Omit<Snapshot, 'of' | 'path'>[]>('GET', path).catch(() => [])).map((s) => ({ ...s, of: n, path }))))
      return lists.flat().sort((a, b) => b.creation_time.localeCompare(a.creation_time))
    },
  })
  const reload = () => client.invalidateQueries({ queryKey: ['snapshots'] })
  const create = useMutation({ mutationFn: () => call<{ name: string }>('POST', chosen), onSuccess: (s) => { notify(`${s.name} was created`); void reload() }, onError: report })
  async function remove(s: Snapshot) {
    if (!(await ask({ title: 'Delete this snapshot?', text: s.name, ok: 'Delete snapshot', danger: true }))) return
    await call('DELETE', `${s.path}/${encodeURIComponent(s.name)}`)
    notify('Snapshot deleted')
    await reload()
  }
  return (
    <>
      <PageHeader title="Snapshots" about="Files next to the data: for moving collections, or before a risky change. They are not a backup, because they are on the same storage.">
        {edit && !!places.length && (
          <>
            <Select aria-label="Snapshot of" value={chosen} onChange={(e) => setOf(e.target.value)}>{places.map(([n, p]) => <option key={p} value={p}>{n || 'All collections'}</option>)}</Select>
            <Button variant="primary" aria-disabled={create.isPending || undefined} onClick={() => create.isPending || create.mutate()}><Plus />{create.isPending ? 'Creating …' : 'Create snapshot'}</Button>
          </>
        )}
      </PageHeader>
      {list.data?.length ? (
        <Table>
          <TableHead><HeadCell>File</HeadCell><HeadCell className="w-1/5 max-sm:hidden">Of</HeadCell><HeadCell className="w-44 max-sm:hidden">Created</HeadCell><HeadCell numeric className="w-28">Size</HeadCell><HeadCell className="w-44"><span className="sr-only">Actions</span></HeadCell></TableHead>
          <tbody>
            {list.data.map((s) => (
              <Row key={s.path + s.name}>
                <Cell className="font-semibold" title={s.name}>{s.name}<SecondLine>{utc(s.creation_time)}</SecondLine></Cell>
                <Cell className="max-sm:hidden">{s.of || 'All collections'}</Cell>
                <Cell className="text-muted max-sm:hidden">{utc(s.creation_time)}</Cell>
                <Cell numeric>{size(s.size)}</Cell>
                <Cell><span className="flex justify-end gap-3"><Button variant="link" onClick={() => void download(`${s.path}/${encodeURIComponent(s.name)}`, s.name).catch(report)}><Download />Download</Button>{edit && <Button variant="link" onClick={() => void remove(s).catch(report)}>Delete</Button>}</span></Cell>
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
