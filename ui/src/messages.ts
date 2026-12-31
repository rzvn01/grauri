// Short messages at the bottom, and questions in the app's own window instead of the browser's.
import { SignedOutError } from './api'
import { createStore } from './lib/store'
import { messageOf } from './words'

export interface Action {
  label: string
  run: () => void
}
export const toast = createStore<{ text: string; action?: Action; form: Element | null } | null>(null)
let timer: ReturnType<typeof setTimeout> | undefined
export function closeToast() {
  clearTimeout(timer)
  toast.set(null)
}
export function notify(text: string, action?: Action, stays = false) {
  clearTimeout(timer)
  toast.set({ text, action, form: null })
  if (!stays) timer = setTimeout(closeToast, text.length > 60 ? 8000 : 3400)
}
export function report(e: unknown) {
  if (!(e instanceof SignedOutError)) notify(messageOf(e), { label: 'Close', run: closeToast }, true)
}

interface Question {
  title: string
  text?: string
  ok: string
  only?: true
  danger?: true
  fields?: { name: string; label: string; type?: 'text' | 'email' | 'checkbox'; maxLength?: number }[]
}
export type Answer = Partial<Record<string, string>>
export const question = createStore<(Question & { resolve: (answer: Answer | null) => void }) | null>(null)
export const ask = (q: Question) =>
  new Promise<Answer | null>((resolve) => {
    question.set({ ...q, resolve })
  })
