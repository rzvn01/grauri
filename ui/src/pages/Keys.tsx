import { useQuery } from '@tanstack/react-query'
import { useState, type SyntheticEvent } from 'react'
import { call, client, type ApiKey } from '@/api'
import { ask, notify, report } from '@/messages'
import { Badge, Nothing, PageHeader, Part, ShownOnce } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Dialog } from '@/parts/ui/dialog'
import { ErrorText, Field, Input, Select } from '@/parts/ui/form'
import { Cell, HeadCell, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { day, messageOf } from '@/words'
import { Access, collectionsText, roleNames, RulesDialog, useAccess } from './roles'

export function Keys() {
  const { data, error } = useQuery({ queryKey: ['keys'], queryFn: () => call<{ keys: ApiKey[] }>('GET', '/keys') })
  const [fresh, setFresh] = useState<{ name: string; key: string } | null>(null)
  const [editing, setEditing] = useState<ApiKey | null>(null)
  const [reading, setReading] = useState<ApiKey | null>(null)
  const reload = () => client.invalidateQueries({ queryKey: ['keys'] })
  async function create(body: { name: string }) {
    const { key } = await call<{ key: string }>('POST', '/keys', body)
    setFresh({ name: body.name, key })
    await reload()
  }
  async function change(k: ApiKey, body: object) {
    await call('PATCH', '/keys/' + encodeURIComponent(k.id), body)
    notify('Key changed')
    setEditing(null)
    await reload()
  }
  async function remove(k: ApiKey) {
    if (!(await ask({ title: `Delete the key "${k.name}"?`, text: 'Applications that use it stop working at once.', ok: 'Delete key', danger: true }))) return
    await call('DELETE', '/keys/' + encodeURIComponent(k.id))
    notify('Key deleted')
    await reload()
  }
  const past = (k: ApiKey) => !!k.expires && k.expires * 1000 < Date.now()
  return (
    <>
      <PageHeader title="API keys" about="One key for each application, sent as api-key. The clients of Qdrant work with them, over REST and gRPC." />
      <div className="pt-4">{fresh && <ShownOnce name={'Key for ' + fresh.name} secret={fresh.key} note="Shown once. Store it where the application reads its secrets." onCopy={() => notify('Copied')} />}</div>
      <div className="px-(--edge)"><ErrorText>{error ? messageOf(error) : ''}</ErrorText></div>
      {data?.keys.length ? (
        <div className="border-y">
          <Table>
            <TableHead>
              <HeadCell>Name</HeadCell>
              <HeadCell className="w-32 max-sm:hidden">Role</HeadCell>
              <HeadCell className="max-sm:hidden">Collections</HeadCell>
              <HeadCell className="w-44 max-desk:hidden">Created by</HeadCell>
              <HeadCell className="w-32 max-desk:hidden">Created</HeadCell>
              <HeadCell className="w-32 max-sm:hidden">Expires</HeadCell>
              <HeadCell className="w-40 max-sm:w-28"><span className="sr-only">Actions</span></HeadCell>
            </TableHead>
            <tbody>
              {data.keys.map((k) => (
                <Row key={k.id}>
                  <Cell className="font-semibold" title={k.name}>{k.name}<SecondLine>{roleNames[k.role]}, {past(k) ? 'expired' : k.expires ? 'until ' + day(k.expires) : 'no end'}</SecondLine></Cell>
                  <Cell className="max-sm:hidden">{roleNames[k.role]}</Cell>
                  <Cell className="text-muted max-sm:hidden" title={collectionsText(k)}>{collectionsText(k)}</Cell>
                  <Cell className="max-desk:hidden">{k.by}</Cell>
                  <Cell className="text-muted max-desk:hidden">{day(k.created)}</Cell>
                  <Cell className="max-sm:hidden">{past(k) ? <Badge tone="bad">Expired</Badge> : day(k.expires)}</Cell>
                  <Cell>
                    <span className="flex flex-wrap justify-end gap-x-3">
                      {!!Object.keys(k.documents).length && <Button variant="link" aria-label={'Rules of the key ' + k.name} onClick={() => setReading(k)}>Rules</Button>}
                      <Button variant="link" aria-label={'Edit the key ' + k.name} onClick={() => setEditing(k)}>Edit</Button>
                      <Button variant="link" aria-label={'Delete the key ' + k.name} onClick={() => void remove(k).catch(report)}>Delete</Button>
                    </span>
                  </Cell>
                </Row>
              ))}
            </tbody>
          </Table>
        </div>
      ) : (
        data && <Nothing>No keys yet. Applications can use the main API key of the server, but then all of them have full access.</Nothing>
      )}
      <Part title="Create a key">
        <KeyForm onSave={create} />
      </Part>
      {reading && <RulesDialog of={`the key "${reading.name}"`} documents={reading.documents} onClose={() => setReading(null)} />}
      {editing && (
        <Dialog aria-label={'Edit the key ' + editing.name} className="max-w-[820px] rounded-control" onClose={() => setEditing(null)}>
          <h2 className="px-(--edge) pt-5 text-lg font-semibold wrap-anywhere">Edit the key {editing.name}</h2>
          <p className="px-(--edge) pb-2 text-muted">The key itself and its end stay as they are. Changes count from the next request on.</p>
          <KeyForm old={editing} onCancel={() => setEditing(null)} onSave={(body) => change(editing, body)} />
        </Dialog>
      )}
    </>
  )
}

function KeyForm({ old, onSave, onCancel }: { old?: ApiKey; onSave: (body: { name: string }) => Promise<unknown>; onCancel?: () => void }) {
  const [name, setName] = useState(old?.name ?? '')
  const access = useAccess(old)
  const [days, setDays] = useState('365')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function submit(e: SyntheticEvent) {
    e.preventDefault()
    if (busy) return
    setBusy(true)
    setError('')
    try {
      const limits = await access.body('This key')
      if (!limits) return
      await onSave({ name, ...limits, ...(old ? {} : { days: days ? Number(days) : null }) })
      if (!old) {
        setName('')
        access.clear()
      }
    } catch (e) {
      setError(messageOf(e))
    } finally {
      setBusy(false)
    }
  }
  return (
    <form className="flex flex-wrap items-start gap-3 px-(--edge) pt-2 pb-6" onSubmit={submit} onChange={() => setError('')}>
      <Field name="Name" hint="For example the application." className="w-64"><Input value={name} onChange={(e) => setName(e.target.value)} required maxLength={120} autoComplete="off" /></Field>
      {!old && (
        <Field name="Valid for" className="w-36">
          <Select value={days} onChange={(e) => setDays(e.target.value)}>
            <option value="30">30 days</option><option value="90">90 days</option><option value="365">1 year</option><option value="">No end</option>
          </Select>
        </Field>
      )}
      <Access access={access} noAdmin />
      <div className="w-full"><ErrorText>{error}</ErrorText></div>
      <div className="flex w-full gap-2">
        <Button type="submit" variant="primary" aria-disabled={busy || undefined}>{old ? 'Save' : 'Create key'}</Button>
        {onCancel && <Button onClick={onCancel}>Cancel</Button>}
      </div>
    </form>
  )
}
