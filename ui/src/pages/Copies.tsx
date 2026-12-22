import { useMutation, useQuery } from '@tanstack/react-query'
import { Download, Plus } from 'lucide-react'
import { useState } from 'react'
import { call, client, download, link, useCollections, useInfo, useRights, type BackupEntry, type Snapshot } from '@/api'
import { ask, notify, report } from '@/messages'
import { Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Select } from '@/parts/ui/form'
import { Cell, HeadCell, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { backupTime, count, messageOf, size, utc } from '@/words'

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
    if (!(await ask({ title: 'Delete this snapshot?', text: s.name, ok: 'Delete snapshot' }))) return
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

export function Backups() {
  const { data: info } = useInfo()
  const { create: may, all, admin } = useRights()
  const list = useQuery({ queryKey: ['backups'], enabled: !!info?.backups && all, queryFn: async () => (await call<BackupEntry[]>('GET', '/backups')).reverse() })
  const refresh = () => Promise.all([client.invalidateQueries({ queryKey: ['backups'] }), client.invalidateQueries({ queryKey: ['info'] })])
  const run = useMutation({ mutationFn: () => call<{ name: string; uploaded: number }>('POST', '/backups'), onSuccess: (b) => { notify(`Backup done, ${size(b.uploaded)} uploaded`); void refresh() }, onError: report })
  async function restore(b: BackupEntry) {
    const names = Object.keys(b.collections)
    const answer = await ask({ title: 'Restore this backup?', text: `Of ${backupTime(b.name)}: ${names.join(', ')}. Collections that exist are kept, unless you choose to replace them.`, ok: 'Restore', fields: [{ name: 'replace', label: 'Replace collections that exist', type: 'checkbox' }] })
    if (!answer) return
    notify('Restoring. This can take some minutes.')
    const done = await call<{ collections: string[] }>('POST', '/backups/restore', { backup: b.name, replace: answer.replace === 'on' })
    notify(`Restored: ${done.collections.join(', ')}`)
    await client.invalidateQueries({ queryKey: ['collections'] })
  }
  const text = !all ? 'Your account is limited to some collections, and a backup holds all of them.' : info && !info.backups ? 'Backups to S3 are not set up. The settings start with GRAURI_BACKUP.' : list.error ? messageOf(list.error) : list.data ? 'There is no backup yet.' : 'Loading …'
  return (
    <>
      <PageHeader title="Backups" about="Copies of all collections in S3, on their own schedule. Only new data is uploaded, so frequent backups cost little.">
        {may && info?.backups && <Button variant="primary" aria-disabled={run.isPending || undefined} onClick={() => run.isPending || run.mutate()}>{run.isPending ? 'Backing up …' : 'Back up now'}</Button>}
      </PageHeader>
      {list.data?.length ? (
        <Table>
          <TableHead><HeadCell className="w-52">Made</HeadCell><HeadCell>Collections</HeadCell><HeadCell numeric className="w-36 max-sm:hidden">Points</HeadCell><HeadCell numeric className="w-28">Size</HeadCell><HeadCell className="w-28"><span className="sr-only">Actions</span></HeadCell></TableHead>
          <tbody>
            {list.data.map((b) => (
              <Row key={b.name}>
                <Cell className="font-semibold" title={b.name}>{backupTime(b.name)}</Cell>
                <Cell className="text-muted" title={Object.keys(b.collections).join(', ')}>{Object.keys(b.collections).join(', ') || 'None'}</Cell>
                <Cell numeric className="max-sm:hidden">{count(Object.values(b.collections).reduce((a, n) => a + n, 0))}</Cell>
                <Cell numeric>{size(b.size)}</Cell>
                <Cell className="text-right">{admin && <Button variant="link" onClick={() => void restore(b).catch(report)}>Restore</Button>}</Cell>
              </Row>
            ))}
          </tbody>
        </Table>
      ) : (
        <Nothing>{text}</Nothing>
      )}
    </>
  )
}
