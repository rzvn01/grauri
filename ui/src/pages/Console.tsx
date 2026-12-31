import { useState, type SyntheticEvent } from 'react'
import { call, client } from '@/api'
import { ask } from '@/messages'
import { Bar, Code, Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Field, Input, Select, Textarea } from '@/parts/ui/form'
import { messageOf } from '@/words'

export function Console() {
  const [method, setMethod] = useState('GET')
  const [path, setPath] = useState('/collections')
  const [body, setBody] = useState('')
  const [answer, setAnswer] = useState<{ text: string; ms?: number } | null>(null)
  async function send(e: SyntheticEvent) {
    e.preventDefault()
    if (method === 'DELETE' && !(await ask({ title: 'Send this request?', text: `DELETE ${path}`, ok: 'Send', danger: true }))) return
    try {
      const v: unknown = method !== 'GET' && body.trim() ? JSON.parse(body) : undefined
      const start = performance.now()
      const result = await call(method, path[0] === '/' ? path : '/' + path, v, true)
      setAnswer({ text: typeof result === 'string' ? result : JSON.stringify(result, null, 2), ms: Math.round(performance.now() - start) })
      if (method !== 'GET') void client.invalidateQueries()
    } catch (e) {
      setAnswer({ text: messageOf(e) })
    }
  }
  return (
    <>
      <PageHeader title="Console" about="Sends a request to the REST interface, with your rights." />
      <Bar onSubmit={(e) => void send(e)}>
        <Field name="Method" className="w-28"><Select value={method} onChange={(e) => setMethod(e.target.value)}>{['GET', 'POST', 'PUT', 'PATCH', 'DELETE'].map((m) => <option key={m}>{m}</option>)}</Select></Field>
        <Field name="Path" className="min-w-60 flex-1"><Input className="font-mono text-[13px]" spellCheck={false} required value={path} onChange={(e) => setPath(e.target.value)} autoComplete="off" /></Field>
        <Button type="submit" variant="primary">Send</Button>
        {method !== 'GET' && <Field name="Body" className="w-full"><Textarea className="min-h-32 font-mono text-[13px]" spellCheck={false} value={body} onChange={(e) => setBody(e.target.value)} placeholder="{}" /></Field>}
      </Bar>
      {answer ? (
        <section aria-live="polite">
          <p className="px-(--edge) py-2 text-[13px] text-muted">{answer.ms === undefined ? 'Failed' : `Answered in ${answer.ms} ms`}</p>
          <Code className="border-b-0">{answer.text}</Code>
        </section>
      ) : (
        <Nothing>The answer appears here.</Nothing>
      )}
    </>
  )
}
