import { useMutation } from '@tanstack/react-query'
import { useState, type ReactNode, type SyntheticEvent } from 'react'
import { call, client, type Me } from '@/api'
import { messageOf } from '@/words'

const field = (form: HTMLFormElement, name: string) => String(new FormData(form).get(name) ?? '')

function Card({ title, line, children }: { title: string; line?: string; children: ReactNode }) {
  return (
    <main className="boot">
      <div className="sky" aria-hidden="true">
        <i className="orb o1" /><i className="orb o2" /><i className="orb o3" />
        <div className="mesh" />
      </div>
      <div className="boot-card">
        <img className="mark" src="./mark.svg" alt="" />
        <h1 className="boot-name">{title}</h1>
        {line && <p className="boot-line">{line}</p>}
        {children}
      </div>
    </main>
  )
}

export function SignIn({ first }: { first: boolean }) {
  const [withKey, setWithKey] = useState(first)
  const enter = useMutation({ mutationFn: (body: object) => call('POST', '/auth/login', body), onSuccess: () => client.resetQueries() })
  const submit = (e: SyntheticEvent<HTMLFormElement>) => {
    e.preventDefault()
    const f = e.currentTarget
    if (!enter.isPending) enter.mutate(withKey ? { key: field(f, 'key').trim() } : { username: field(f, 'username'), password: field(f, 'password') })
  }
  return (
    <Card title="Grauri" line={withKey ? (first ? 'There are no users yet. Sign in with the API key of the server, then add them.' : 'The API key of the server gives full access.') : 'Sign in to your workspace'}>
      <form className="sign" onSubmit={submit} key={String(withKey)}>
        {enter.error && <p className="wrong" role="alert">{messageOf(enter.error)}</p>}
        {withKey ? (
          <label>API key<input name="key" type="password" autoComplete="off" required autoFocus /></label>
        ) : (
          <>
            <label>User name<input name="username" autoComplete="username" required maxLength={64} autoFocus /></label>
            <label>Password<input name="password" type="password" autoComplete="current-password" required maxLength={200} /></label>
          </>
        )}
        <button className="go" aria-disabled={enter.isPending || undefined}>{enter.isPending ? 'Signing in …' : 'Sign in'}</button>
        <button type="button" className="other" onClick={() => { enter.reset(); setWithKey(!withKey) }}>{withKey ? 'Use a user name' : 'Use the API key'}</button>
      </form>
    </Card>
  )
}

/** Everybody replaces the temporary password before anything else. */
export function FirstPassword({ user }: { user: Me }) {
  return (
    <Card title="Set your password" line={`Welcome, ${user.name}. Replace the temporary password with your own.`}>
      <NewPassword old="Temporary password" />
    </Card>
  )
}

function NewPassword({ old }: { old: string }) {
  const [differ, setDiffer] = useState(false)
  const change = useMutation({ mutationFn: (body: object) => call('POST', '/auth/password', body), onSuccess: () => client.resetQueries() })
  const submit = (e: SyntheticEvent<HTMLFormElement>) => {
    e.preventDefault()
    const f = e.currentTarget
    const other = field(f, 'new') !== field(f, 'again')
    setDiffer(other)
    if (!other && !change.isPending) change.mutate({ password: field(f, 'old'), new: field(f, 'new') })
  }
  return (
    <form className="sign" onSubmit={submit}>
      {(differ || change.error) && <p className="wrong" role="alert">{differ ? 'The two new passwords are different.' : messageOf(change.error)}</p>}
      <label>{old}<input name="old" type="password" autoComplete="current-password" required autoFocus /></label>
      <label>New password, 12 characters or more<input name="new" type="password" autoComplete="new-password" required minLength={12} maxLength={200} /></label>
      <label>New password again<input name="again" type="password" autoComplete="new-password" required /></label>
      <button className="go" aria-disabled={change.isPending || undefined}>Save password</button>
    </form>
  )
}
