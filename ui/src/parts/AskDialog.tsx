import type { SyntheticEvent } from 'react'
import { useStore } from '@/lib/store'
import { question, type Answer } from '@/messages'
import { Button } from './ui/button'
import { Dialog } from './ui/dialog'
import { Checkbox, Field, Input } from './ui/form'

/** A question in the app's own window. */
export function AskDialog() {
  const asked = useStore(question)
  if (!asked) return null
  function answer(value: Answer | null) {
    question.set(null)
    asked?.resolve(value)
  }
  function submit(e: SyntheticEvent<HTMLFormElement>) {
    e.preventDefault()
    answer(Object.fromEntries([...new FormData(e.currentTarget)].map(([name, value]) => [name, typeof value === 'string' ? value : ''])))
  }
  return (
    <Dialog key={asked.title} data-slot="ask" aria-labelledby="ask-title" className="max-w-[440px] rounded-control" onClose={() => answer(null)}>
      <form className="grid gap-4 p-5" onSubmit={submit}>
        <div>
          <h2 id="ask-title" className="text-lg font-semibold">{asked.title}</h2>
          {asked.text && <p className="mt-1 max-h-[60vh] overflow-auto wrap-anywhere whitespace-pre-line text-muted">{asked.text}</p>}
        </div>
        {asked.fields?.map(({ name, label, type = 'text', maxLength }) =>
          type === 'checkbox' ? (
            <label key={name} className="flex items-center gap-2">
              <Checkbox name={name} />
              {label}
            </label>
          ) : (
            <Field key={name} name={label}>
              <Input type={type} name={name} maxLength={maxLength} required autoComplete="off" />
            </Field>
          ),
        )}
        <div className="flex justify-end gap-2">
          {!asked.only && <Button data-autofocus={asked.danger} onClick={() => answer(null)}>Cancel</Button>}
          <Button type="submit" variant="primary" className={asked.danger && 'bg-late text-pane'} data-autofocus={asked.fields || asked.danger ? undefined : true}>{asked.ok}</Button>
        </div>
      </form>
    </Dialog>
  )
}
