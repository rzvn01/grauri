import { useMutation } from '@tanstack/react-query'
import { useState, type SyntheticEvent } from 'react'
import { call, client, useSession } from '@/api'
import { notify } from '@/messages'
import { PageHeader, Part } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { ErrorText, Field, Input } from '@/parts/ui/form'
import { messageOf } from '@/words'
import { roleNames } from './roles'

export function Profile() {
  const user = useSession().data?.user
  const [differ, setDiffer] = useState(false)
  const change = useMutation({ mutationFn: (body: object) => call('POST', '/auth/password', body) })
  if (!user) return null
  const submit = (e: SyntheticEvent<HTMLFormElement>) => {
    e.preventDefault()
    const form = e.currentTarget
    const data = new FormData(form)
    const other = data.get('new') !== data.get('again')
    setDiffer(other)
    if (other || change.isPending) return
    change.mutate({ password: data.get('old'), new: data.get('new') }, {
      onSuccess: () => {
        form.reset()
        notify('Password changed. Your other sessions have ended.')
        void client.invalidateQueries({ queryKey: ['me'] })
      },
    })
  }
  return (
    <>
      <PageHeader title={user.name} about={`${roleNames[user.role]}, ${user.collections ? 'collections: ' + user.collections.join(', ') : 'all collections'}`} />
      {user.company ? (
        <Part title="Signed in with the company account" about="Your name, password and rights come from there. New groups count from your next sign-in." />
      ) : user.username ? (
        <Part title="Change password" about="Other browsers that are signed in with your account have to sign in again.">
          <form className="grid max-w-96 gap-3 px-(--edge) pb-6" onSubmit={submit}>
            <Field name="Current password"><Input name="old" type="password" autoComplete="current-password" required /></Field>
            <Field name="New password" hint="At least 12 characters, without your user name."><Input name="new" type="password" autoComplete="new-password" required minLength={12} maxLength={200} /></Field>
            <Field name="New password again"><Input name="again" type="password" autoComplete="new-password" required /></Field>
            <ErrorText>{differ ? 'The two new passwords are different.' : change.error ? messageOf(change.error) : ''}</ErrorText>
            <div><Button type="submit" variant="primary" aria-disabled={change.isPending || undefined}>Change password</Button></div>
          </form>
        </Part>
      ) : (
        <Part title="Signed in with the API key" about={<>This is the main key of the server and has no password here. For daily work, add your own account under <a className="text-action underline underline-offset-3" href="#/users">Users</a>.</>} />
      )}
    </>
  )
}
