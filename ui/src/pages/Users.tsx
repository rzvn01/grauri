import { useQuery } from '@tanstack/react-query'
import { useState, type SyntheticEvent } from 'react'
import { call, client, useSession, type Account } from '@/api'
import { ask, notify, report } from '@/messages'
import { Badge, Nothing, PageHeader, Part, ShownOnce } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Dialog } from '@/parts/ui/dialog'
import { ErrorText, Field, Input } from '@/parts/ui/form'
import { Cell, HeadCell, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { ago, messageOf, moment } from '@/words'
import { Access, collectionsText, roleNames, RulesDialog, useAccess } from './roles'

const statusOf = (u: Account) => (u.disabled ? 'Disabled' : u.locked ? 'Locked' : u.mustChange ? 'Temporary password' : 'Active')

export function Users() {
  const { data: session } = useSession()
  const { data, error } = useQuery({ queryKey: ['users'], queryFn: () => call<{ users: Account[] }>('GET', '/users') })
  const [fresh, setFresh] = useState<{ username: string; password: string } | null>(null)
  const [editing, setEditing] = useState<Account | null>(null)
  const [reading, setReading] = useState<Account | null>(null)
  async function change(body: Record<string, unknown> & { username: string }, told: string) {
    const { password } = await call<{ password?: string }>('POST', '/users', body)
    setFresh(password ? { username: body.username, password } : null)
    notify(told)
    await client.invalidateQueries({ queryKey: ['users'] })
    await client.invalidateQueries({ queryKey: ['me'] })
  }
  const act = (u: Account, body: object, told: string) => void change({ action: 'update', username: u.username, ...body }, told).catch(report)
  const reset = async (u: Account) => {
    if (await ask({ title: `Give ${u.username} a new temporary password?`, text: 'The current password stops working, and open sessions end.', ok: 'Reset password' })) await change({ action: 'reset', username: u.username }, 'Password reset')
  }
  const remove = async (u: Account) => {
    const text = u.company ? 'They are signed out at once, but can sign in again with the company account. Disable the user to keep them out.' : 'They are signed out at once.'
    if (await ask({ title: `Delete ${u.username}?`, text, ok: 'Delete user', danger: true })) await change({ action: 'delete', username: u.username }, 'User deleted')
  }
  const own = session?.user?.username
  return (
    <>
      <PageHeader title="Users" about="People who sign in to this dashboard. Applications use API keys." />
      {session?.open && <p className="border-b bg-warn-soft px-(--edge) py-2 text-warn">This server has no API key, so everybody who reaches it has full access without signing in. Set GRAURI_API_KEY first.</p>}
      <div className="pt-4">{fresh && <ShownOnce name={'Temporary password for ' + fresh.username} secret={fresh.password} note="Shown once. Pass it on securely; it is replaced at the first sign-in." onCopy={() => notify('Copied')} />}</div>
      <div className="px-(--edge)"><ErrorText>{error ? messageOf(error) : ''}</ErrorText></div>
      {data?.users.length ? (
        <div className="border-y">
          <Table>
            <TableHead>
              <HeadCell>User name</HeadCell>
              <HeadCell className="max-desk:hidden">Name</HeadCell>
              <HeadCell className="w-36">Role</HeadCell>
              <HeadCell className="max-desk:hidden">Collections</HeadCell>
              <HeadCell className="w-44 max-sm:hidden">Status</HeadCell>
              <HeadCell className="w-36 max-desk:hidden">Last sign-in</HeadCell>
              <HeadCell className="w-100 max-desk:w-56 max-sm:w-44"><span className="sr-only">Actions</span></HeadCell>
            </TableHead>
            <tbody>
              {data.users.map((u) => (
                <Row key={u.username}>
                  <Cell className="font-semibold" title={u.username}>{u.username}<SecondLine>{statusOf(u)}{u.company && ', company account'}</SecondLine></Cell>
                  <Cell className="max-desk:hidden" title={u.name}>{u.name || '–'}</Cell>
                  <Cell>{roleNames[u.role]}</Cell>
                  <Cell className="text-muted max-desk:hidden" title={collectionsText(u)}>{collectionsText(u)}</Cell>
                  <Cell className="max-sm:hidden"><Badge tone={u.disabled || u.locked ? 'bad' : u.mustChange ? 'warn' : 'good'}>{statusOf(u)}</Badge>{u.company && <span className="ml-2 text-muted">Company</span>}</Cell>
                  <Cell className="text-muted max-desk:hidden" title={moment(u.lastLogin)}>{ago(u.lastLogin)}</Cell>
                  <Cell>
                    <span className="flex flex-wrap justify-end gap-x-3">
                      {u.locked && <Button variant="link" onClick={() => act(u, { unlock: true }, 'User unlocked')}>Unlock</Button>}
                      {!!Object.keys(u.documents).length && <Button variant="link" aria-label={'Rules of ' + u.username} onClick={() => setReading(u)}>Rules</Button>}
                      {!u.company && <Button variant="link" onClick={() => setEditing(u)}>Edit</Button>}
                      {u.username !== own && (
                        <>
                          {!u.company && <Button variant="link" onClick={() => void reset(u).catch(report)}>Reset password</Button>}
                          <Button variant="link" onClick={() => act(u, { disabled: !u.disabled }, u.disabled ? 'User enabled' : 'User disabled')}>{u.disabled ? 'Enable' : 'Disable'}</Button>
                          <Button variant="link" onClick={() => void remove(u).catch(report)}>Delete</Button>
                        </>
                      )}
                    </span>
                  </Cell>
                </Row>
              ))}
            </tbody>
          </Table>
        </div>
      ) : (
        data && <Nothing>No users yet. Add yourself as an administrator, and then sign in with that account.</Nothing>
      )}
      <Part title="Add a user" about="They get a temporary password that is replaced at the first sign-in.">
        <UserForm onSave={(body) => change({ action: 'create', ...body }, 'User added')} />
      </Part>
      {reading && <RulesDialog of={reading.username} documents={reading.documents} onClose={() => setReading(null)} />}
      {editing && (
        <Dialog aria-label={'Edit ' + editing.username} className="max-w-[820px] rounded-control" onClose={() => setEditing(null)}>
          <h2 className="px-(--edge) pt-5 text-lg font-semibold">Edit {editing.username}</h2>
          <UserForm user={editing} onCancel={() => setEditing(null)} onSave={(body) => change({ action: 'update', ...body }, 'User changed').then(() => setEditing(null))} />
        </Dialog>
      )}
    </>
  )
}

function UserForm({ user, onSave, onCancel }: { user?: Account; onSave: (body: { username: string; name: string }) => Promise<unknown>; onCancel?: () => void }) {
  const [username, setUsername] = useState(user?.username ?? '')
  const [name, setName] = useState(user?.name ?? '')
  const access = useAccess(user)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  async function submit(e: SyntheticEvent) {
    e.preventDefault()
    if (busy) return
    setBusy(true)
    setError('')
    try {
      const limits = await access.body(username.trim().toLowerCase())
      if (!limits) return
      await onSave({ username: username.trim().toLowerCase(), name, ...limits })
      if (!user) {
        setUsername('')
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
      {!user && <Field name="User name" className="w-52"><Input value={username} onChange={(e) => setUsername(e.target.value)} required maxLength={64} pattern="[A-Za-z0-9._@\-]+" autoComplete="off" /></Field>}
      <Field name="Name" className="w-52"><Input value={name} onChange={(e) => setName(e.target.value)} maxLength={120} autoComplete="off" /></Field>
      <Access access={access} />
      <div className="w-full"><ErrorText>{error}</ErrorText></div>
      <div className="flex w-full gap-2">
        <Button type="submit" variant="primary" aria-disabled={busy || undefined}>{user ? 'Save' : 'Add user'}</Button>
        {onCancel && <Button onClick={onCancel}>Cancel</Button>}
      </div>
    </form>
  )
}
