import { useQuery } from '@tanstack/react-query'
import { useState, type SyntheticEvent } from 'react'
import { call, client, useCollections, type ApiKey, type Role } from '@/api'
import { ask, notify, report } from '@/messages'
import { Badge, Nothing, PageHeader, Part, ShownOnce } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { ErrorText, Field, Input, Select } from '@/parts/ui/form'
import { Cell, HeadCell, Row, Table, TableHead } from '@/parts/ui/table'
import { day, messageOf } from '@/words'
import { Access, roleNames } from './roles'

export function Keys() {
  const { data, error } = useQuery({ queryKey: ['keys'], queryFn: () => call<{ keys: ApiKey[] }>('GET', '/keys') })
  const names = useCollections().data?.map((c) => c.name) ?? []
  const [fresh, setFresh] = useState<{ name: string; key: string } | null>(null)
  const [name, setName] = useState('')
  const [role, setRole] = useState<Role>('reader')
  const [chosen, setChosen] = useState<string[]>([])
  const [days, setDays] = useState('365')
  const [failed, setFailed] = useState('')
  const reload = () => client.invalidateQueries({ queryKey: ['keys'] })
  async function create(e: SyntheticEvent) {
    e.preventDefault()
    setFailed('')
    try {
      const { key } = await call<{ key: string }>('POST', '/keys', { name, role, collections: chosen.length ? chosen : null, days: days ? Number(days) : null })
      setFresh({ name, key })
      setName('')
      setChosen([])
      await reload()
    } catch (e) {
      setFailed(messageOf(e))
    }
  }
  async function remove(k: ApiKey) {
    if (!(await ask({ title: `Delete the key "${k.name}"?`, text: 'Applications that use it stop working at once.', ok: 'Delete key' }))) return
    await call('DELETE', '/keys/' + k.id)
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
              <HeadCell className="w-32">Role</HeadCell>
              <HeadCell className="max-sm:hidden">Collections</HeadCell>
              <HeadCell className="w-44 max-desk:hidden">Created by</HeadCell>
              <HeadCell className="w-32 max-desk:hidden">Created</HeadCell>
              <HeadCell className="w-32">Expires</HeadCell>
              <HeadCell className="w-24"><span className="sr-only">Actions</span></HeadCell>
            </TableHead>
            <tbody>
              {data.keys.map((k) => (
                <Row key={k.id}>
                  <Cell className="font-semibold" title={k.name}>{k.name}</Cell>
                  <Cell>{roleNames[k.role]}</Cell>
                  <Cell className="text-muted max-sm:hidden" title={k.collections?.join(', ')}>{k.collections?.join(', ') ?? 'All'}</Cell>
                  <Cell className="max-desk:hidden">{k.by}</Cell>
                  <Cell className="text-muted max-desk:hidden">{day(k.created)}</Cell>
                  <Cell>{past(k) ? <Badge tone="bad">Expired</Badge> : day(k.expires)}</Cell>
                  <Cell className="text-right"><Button variant="link" aria-label={'Delete the key ' + k.name} onClick={() => void remove(k).catch(report)}>Delete</Button></Cell>
                </Row>
              ))}
            </tbody>
          </Table>
        </div>
      ) : (
        data && <Nothing>No keys yet. Applications can use the main API key of the server, but then all of them have full access.</Nothing>
      )}
      <Part title="Create a key">
        <form className="flex flex-wrap items-start gap-3 px-(--edge) pt-2 pb-6" onSubmit={create}>
          <Field name="Name" hint="For example the application." className="w-64"><Input value={name} onChange={(e) => setName(e.target.value)} required maxLength={120} autoComplete="off" /></Field>
          <Access role={role} setRole={setRole} chosen={chosen} setChosen={setChosen} names={names} noAdmin />
          <Field name="Valid for" className="w-36">
            <Select value={days} onChange={(e) => setDays(e.target.value)}>
              <option value="30">30 days</option><option value="90">90 days</option><option value="365">1 year</option><option value="">No end</option>
            </Select>
          </Field>
          <Button type="submit" variant="primary" className="mt-6">Create key</Button>
          <div className="w-full"><ErrorText>{failed}</ErrorText></div>
        </form>
      </Part>
    </>
  )
}
