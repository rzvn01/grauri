import { useMutation } from '@tanstack/react-query'
import { Plus } from 'lucide-react'
import { useId, useState } from 'react'
import { call, link, useCollection, useCollections, type Limits, type Role } from '@/api'
import { ask } from '@/messages'
import { Code } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Dialog } from '@/parts/ui/dialog'
import { Checkbox, ErrorText, Field, Input, Select, Textarea } from '@/parts/ui/form'
import { draftOf, jsonOf, kindNames, linesOf, newCondition, newDraft, ruleOf, simple, switched, type Condition, type Documents, type Draft, type Kind } from '@/rules'
import { count, messageOf } from '@/words'

export const roleNames: Record<Role, string> = { admin: 'Administrator', editor: 'Editor', reader: 'Reader' }
export const roleHelp: Record<Role, string> = { admin: 'everything, with users and keys', editor: 'changes data and collections', reader: 'searches and reads' }

/** The collections of an account, with a mark at those of which it sees only some documents. */
export const collectionsText = (a: Limits) => a.collections?.map((c) => (Object.hasOwn(a.documents, c) ? `${c} (limited)` : c)).join(', ') ?? 'All'
const several = (names: string[]) => names.map((n) => `"${n}"`).join(', ')

/** Role, collections and rules in the form for a user or a key. */
export function useAccess(old?: Limits) {
  const [role, setRole] = useState<Role>(old?.role ?? 'reader')
  const [chosen, setChosen] = useState<string[] | null>(old?.collections ?? null)
  const [drafts, setDrafts] = useState<Record<string, Draft>>(() => Object.fromEntries(Object.entries(old?.documents ?? {}).map(([name, rule]) => [name, draftOf(rule)])))
  const names = Object.keys(drafts)
  const apply = role === 'reader' && chosen !== null
  return {
    role, setRole, chosen, setChosen, drafts,
    /** Rules that cannot stay with this role and these collections. */
    lost: apply ? [] : names,
    setDraft: (name: string, draft: Draft | null) => setDrafts((all) => Object.fromEntries([...Object.entries(all).filter(([n]) => n !== name), ...(draft ? [[name, draft] as const] : [])])),
    clear() {
      setRole('reader')
      setChosen(null)
      setDrafts({})
    },
    /** What to send, or null if the person does not want to lose the rules after all. */
    async body(who: string): Promise<(Pick<Limits, 'role' | 'collections'> & { documents?: Documents }) | null> {
      const collections = role === 'admin' ? null : chosen
      if (!apply) {
        const then = role === 'admin' ? 'An administrator sees and changes everything.' : `${who} then ${role === 'editor' ? 'sees and changes' : 'sees'} all documents of ${collections ? several(collections) : 'all collections'}.`
        if (names.length && !(await ask({ title: names.length === 1 ? 'Remove the rule?' : `Remove ${names.length} rules?`, text: `The ${names.length === 1 ? 'rule' : 'rules'} for ${several(names)} cannot stay: ${lostWhy(role)} ${then}`, ok: names.length === 1 ? 'Remove the rule' : 'Remove the rules', danger: true }))) return null
        return { role, collections, documents: {} }
      }
      const kept = names.filter((n) => chosen.includes(n))
      const same = kept.every((n) => drafts[n]!.from) && Object.keys(old?.documents ?? {}).every((n) => !chosen.includes(n) || drafts[n])
      // The server keeps rules that are not sent, exactly as they are.
      if (same) return { role, collections }
      const rule = (n: string): [string, unknown] => {
        try {
          return [n, ruleOf(drafts[n]!)]
        } catch (e) {
          throw Error(`The rule for ${n}: ${messageOf(e)}.`)
        }
      }
      return { role, collections, documents: Object.fromEntries(kept.map(rule)) }
    },
  }
}
type AccessForm = ReturnType<typeof useAccess>
const lostWhy = (role: Role) => (role === 'reader' ? 'rules need a list of collections.' : 'only readers can be limited to some documents.')

export function Access({ access, noAdmin }: { access: AccessForm; noAdmin?: boolean }) {
  const { role, setRole, chosen, setChosen, drafts, lost } = access
  const known = useCollections().data?.map((c) => c.name) ?? []
  const names = [...new Set([...known, ...(chosen ?? [])])]
  return (
    <>
      <Field name="Role" hint={roleHelp[role]} className="w-52">
        <Select value={role} onChange={(e) => setRole(e.target.value as Role)}>
          {(['reader', 'editor', 'admin'] as const).filter((r) => !noAdmin || r !== 'admin').map((r) => <option key={r} value={r}>{roleNames[r]}</option>)}
        </Select>
      </Field>
      {role !== 'admin' && (
        <fieldset className="grid w-72 max-w-full content-start gap-1 text-[13px]">
          <legend className="font-semibold">Collections</legend>
          <Select aria-label="Collections" className="mt-1 mb-1 w-full max-w-none" value={chosen ? 'some' : 'all'} onChange={(e) => setChosen(e.target.value === 'all' ? null : Object.keys(drafts))}>
            <option value="all">All, also new ones</option>
            <option value="some">Only these:</option>
          </Select>
          {chosen && <div className="max-h-30 overflow-auto rounded-control border border-line-strong py-1">
            {names.map((n) => (
              <label key={n} className="flex min-w-0 items-center gap-2 px-2.5 py-1 text-sm hover:bg-hover">
                <Checkbox checked={chosen.includes(n)} onChange={(e) => setChosen(e.target.checked ? [...chosen, n] : chosen.filter((c) => c !== n))} />
                <span className="truncate" title={n}>{n}</span>
              </label>
            ))}
            {!names.length && <p className="px-2.5 py-1 text-muted">There are none yet.</p>}
          </div>}
          {chosen && !chosen.length && <small className="text-xs text-warn">Mark at least one.</small>}
        </fieldset>
      )}
      {!!lost.length && <p role="status" className="w-full rounded-control bg-warn-soft px-3 py-2 text-warn wrap-anywhere">Saving removes the {lost.length === 1 ? 'rule' : 'rules'} for {several(lost)}, because {lostWhy(role)}</p>}
      {role === 'reader' && (
        <section aria-label="Documents" className="w-full max-w-[860px]">
          <h3 className="text-[13px] font-semibold">Documents</h3>
          {chosen?.length ? (
            <>
              <p className="mb-2 text-[13px] text-muted">Without a rule, a reader sees all documents of these collections. With a rule, only the documents that fit it: all others do not exist for this reader, also not in counts.</p>
              <ul className="rounded-control border border-line-strong">
                {chosen.map((n) => <RuleForm key={n} name={n} draft={drafts[n]} exists={known.includes(n)} onChange={(d) => access.setDraft(n, d)} />)}
              </ul>
            </>
          ) : (
            <p className="text-[13px] text-muted">{chosen ? 'Mark the collections first.' : 'This reader sees all documents of all collections. To show only some documents, choose "Only these" under Collections.'}</p>
          )}
        </section>
      )}
    </>
  )
}

/** All documents, or a rule for one collection. */
function RuleForm({ name, draft, exists, onChange }: { name: string; draft?: Draft; exists: boolean; onChange: (draft: Draft | null) => void }) {
  const id = useId()
  const way = !draft ? 'all' : draft.json ? 'json' : 'simple'
  const canSimple = !draft || !!simple(draft)
  function choose(to: string) {
    if (to === 'all') onChange(null)
    else onChange(switched(draft ?? newDraft(), to === 'json'))
  }
  return (
    <li className="grid gap-3 border-b px-3 py-2.5 last:border-b-0">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
        <strong id={id} className="w-52 truncate" title={name}>{name}</strong>
        <Select aria-labelledby={id} className="max-w-full" value={way} onChange={(e) => choose(e.target.value)}>
          <option value="all">All documents</option>
          <option value="simple" disabled={!canSimple}>Only documents where …</option>
          <option value="json">Only documents that fit a JSON filter</option>
        </Select>
      </div>
      {draft && (
        <>
          {draft.json ? (
            <>
              <Field name="Filter" hint='With the lists "must", "should" and "must_not". Prefer "must": with "must_not", documents without the field are visible.'>
                <Textarea className="min-h-36 font-mono text-[13px]" spellCheck={false} value={draft.text} onChange={(e) => onChange({ ...draft, text: e.target.value, from: undefined })} />
              </Field>
              {!canSimple && <p className="text-xs text-muted">This filter can only be edited as JSON.</p>}
            </>
          ) : (
            <Conditions name={name} exists={exists} all={draft.conditions} onChange={(conditions) => onChange({ ...draft, conditions, from: undefined })} />
          )}
          {exists && <Fitting key={JSON.stringify(draft)} name={name} draft={draft} />}
        </>
      )}
    </li>
  )
}

const kindOf: Record<string, Kind> = { integer: 'number', bool: 'bool' }
function Conditions({ name, exists, all, onChange }: { name: string; exists: boolean; all: Condition[]; onChange: (all: Condition[]) => void }) {
  const id = useId()
  const schema = useCollection(name, exists).data?.payload_schema
  const set = (i: number, c: Partial<Condition>) => onChange(all.map((old, k) => (k === i ? { ...old, ...c } : old)))
  const slow = schema ? all.map((c) => c.field.trim()).filter((f) => f && !Object.hasOwn(schema, f)) : []
  return (
    <div className="grid gap-3">
      <datalist id={id}>{Object.keys(schema ?? {}).map((f) => <option key={f} value={f} />)}</datalist>
      {all.map((c, i) => (
        <div key={i} className="flex flex-wrap items-start gap-3">
          <Field name={i ? 'and the field' : 'Field'} className="w-52"><Input value={c.field} list={id} placeholder="groups" autoComplete="off" onChange={(e) => {
            const known = schema && Object.hasOwn(schema, e.target.value) ? schema[e.target.value] : undefined
            set(i, { field: e.target.value, ...(known && !c.values.trim() ? { kind: kindOf[known.data_type] ?? 'text' } : {}) })
          }} /></Field>
          <Field name="has" className="w-36">
            <Select value={c.kind} onChange={(e) => set(i, { kind: e.target.value as Kind })}>{Object.entries(kindNames).map(([k, text]) => <option key={k} value={k}>{text}</option>)}</Select>
          </Field>
          <Field name="that is one of" hint="One value in each line." className="min-w-52 flex-1"><Textarea rows={2} value={c.values} onChange={(e) => set(i, { values: e.target.value })} /></Field>
          {all.length > 1 && <Button variant="link" className="mt-7" aria-label={`Remove the condition ${i + 1}`} onClick={() => onChange(all.filter((_, k) => k !== i))}>Remove</Button>}
        </div>
      ))}
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <Button variant="link" onClick={() => onChange([...all, newCondition])}><Plus />Add a condition</Button>
        <span className="text-xs text-muted">A list in a document fits if it contains one of the values. Documents without the field are hidden.</span>
      </div>
      {!!slow.length && <p className="text-xs text-warn wrap-anywhere">There is no index for {several([...new Set(slow)])}. The rule works, but every search reads all documents that it meets. Create a payload index for this field.</p>}
    </div>
  )
}

/** Tells how many documents a rule shows now, before it is saved. */
function Fitting({ name, draft }: { name: string; draft: Draft }) {
  const look = useMutation({
    mutationFn: async () => {
      const n = (filter?: unknown) => call<{ count: number }>('POST', link(name) + '/points/count', { exact: true, filter }).then((r) => r.count)
      return Promise.all([n(ruleOf(draft)), n()])
    },
  })
  return (
    <div className="flex flex-wrap items-center gap-3">
      <Button size="small" aria-disabled={look.isPending || undefined} onClick={() => look.isPending || look.mutate()}>Count the documents</Button>
      <div role="status">
        {look.data && <p className={look.data[0] ? 'text-muted' : 'text-warn'}>{look.data[0] ? `Shows ${count(look.data[0])} of ${count(look.data[1])} documents now.` : `Shows none of ${count(look.data[1])} documents now. Look at the name of the field and the kind of its values.`}</p>}
        {look.error && <ErrorText>{messageOf(look.error)}</ErrorText>}
      </div>
    </div>
  )
}

/** The rules of an account, to read. */
export function RulesDialog({ of, documents, onClose }: { of: string; documents: Documents; onClose: () => void }) {
  return (
    <Dialog aria-labelledby="rules-title" className="max-w-[640px] rounded-control" onClose={onClose}>
      <div className="px-(--edge) pt-5">
        <h2 id="rules-title" className="text-lg font-semibold wrap-anywhere">What {of} sees</h2>
        <p className="mt-1 text-muted">Of these collections, only the documents that fit the rule. Of the other allowed collections, all documents.</p>
      </div>
      {Object.entries(documents).map(([name, rule]) => {
        const lines = linesOf(rule)
        return (
          <section key={name} className="mt-4">
            <h3 className="mb-1 px-(--edge) font-semibold wrap-anywhere">{name}</h3>
            {lines ? <ul className="px-(--edge) wrap-anywhere">{lines.map((l, i) => <li key={i}>{i ? 'and ' : ''}{l}</li>)}</ul> : <Code className="max-h-80">{jsonOf(rule)}</Code>}
          </section>
        )
      })}
      <div className="flex justify-end px-(--edge) py-5"><Button data-autofocus onClick={onClose}>Close</Button></div>
    </Dialog>
  )
}
