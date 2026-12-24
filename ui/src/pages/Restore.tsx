import { useMutation } from '@tanstack/react-query'
import { useState, type SyntheticEvent } from 'react'
import { call, link, type BackupEntry, type Collection } from '@/api'
import { start, tellEnd } from '@/jobs'
import { Button } from '@/parts/ui/button'
import { Dialog } from '@/parts/ui/dialog'
import { Checkbox, ErrorText, Field, Input, Select } from '@/parts/ui/form'
import { backupTime, count, messageOf, second, sentence } from '@/words'
import { resultOf, type Span } from './Backups'

/** What the server would restore, and what is there now. */
interface Plan {
  ask: { backup?: string; time?: string }
  /** The moment of the restored state, to read. */
  at: string
  collections: string[]
  /** Points in the backup. Unknown for a time in between. */
  points: Record<string, number>
  /** Collections that exist now, with their points. */
  now: Record<string, number | null>
  aliases: Record<string, string>
  damaged: boolean
}
/** What to do with one collection: under its own name, or as a copy next to the present one. */
interface Choice { on: boolean; way: 'own' | 'copy'; as: string }

async function present() {
  const names = (await call<{ collections: { name: string }[] }>('GET', '/collections')).collections.map((c) => c.name)
  const all = (await call<{ aliases: { alias_name: string; collection_name: string }[] }>('GET', '/aliases')).aliases
  const infos = await Promise.all(names.map((n) => call<Collection>('GET', link(n)).catch(() => null)))
  return { now: Object.fromEntries(names.map((n, i) => [n, infos[i]?.points_count ?? null])), aliases: Object.fromEntries(all.map((a) => [a.alias_name, a.collection_name])) }
}
const has = (o: object, name: string) => Object.hasOwn(o, name)
const pad = (n: number, to = 2) => String(n).padStart(to, '0')
/** For the browser's field, which has no time zone. */
function toLocal(iso: string) {
  const d = new Date(iso)
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`
}
const timesIn = (text: string) => [...new Set(text.match(/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z/g))].filter((t) => !Number.isNaN(Date.parse(t)))
const pointsText = (n?: number | null) => (n == null ? 'an unknown number of points' : n === 1 ? '1 point' : `${count(n)} points`)
const collectionsText = (n: number) => (n === 1 ? '1 collection' : `${n} collections`)

/** Chooses a backup or a time, then the collections. Nothing that exists is replaced without a last question. */
export function RestoreDialog({ all, spans, first, onClose }: { all: BackupEntry[]; spans: Span[]; first?: string; onClose: () => void }) {
  const last = spans.at(-1)
  const [byTime, setByTime] = useState(!first && !!last)
  const [backup, setBackup] = useState(first ?? all[0]?.name ?? '')
  const [time, setTime] = useState(last ? toLocal(last.to) : '')
  const [plan, setPlan] = useState<Plan | null>(null)
  const [choices, setChoices] = useState<Record<string, Choice>>({})
  const [withAliases, setWithAliases] = useState(false)
  const [asked, setAsked] = useState(false)
  const [sure, setSure] = useState(false)
  const [error, setError] = useState('')

  const look = useMutation({
    mutationFn: async (): Promise<Plan> => {
      const at = byTime ? new Date(time) : null
      if (at && Number.isNaN(at.getTime())) throw Error('Give a date and a time.')
      const ask = at ? { time: at.toISOString() } : { backup }
      const [found, there] = await Promise.all([call<{ backup: string; collections: string[] }>('POST', '/backups/restore/preview', ask), present()])
      const entry = all.find((b) => b.name === found.backup)
      return { ask, at: at ? second(at.toISOString()) : entry?.moment ? second(entry.moment) : backupTime(found.backup), collections: found.collections, points: at ? {} : (entry?.collections ?? {}), damaged: entry?.check?.result === 'damaged', ...there }
    },
    onSuccess: (p) => {
      const mark = '-' + (p.ask.time ?? p.ask.backup ?? '').replace(/\.\d+/, '').replace(/[-:Z]/g, '').replace('T', '-')
      setChoices(Object.fromEntries(p.collections.map((n) => {
        const taken = has(p.now, n) || has(p.aliases, n)
        return [n, { on: !taken, way: taken ? 'copy' : 'own', as: n + mark }]
      })))
      setWithAliases(!Object.keys(p.aliases).length)
      setPlan(p)
    },
  })

  const chosen = plan?.collections.filter((n) => choices[n]?.on) ?? []
  const replaced = plan ? chosen.filter((n) => choices[n]!.way === 'own' && has(plan.now, n)) : []
  // Only a restore of everything at once brings the aliases back.
  const whole = !!plan && chosen.length === plan.collections.length && chosen.length > 0 && chosen.every((n) => choices[n]!.way === 'own')
  const atOnce = whole && withAliases
  const moved = atOnce ? Object.entries(plan.aliases) : []
  const set = (name: string, c: Partial<Choice>) => {
    setError('')
    setChoices({ ...choices, [name]: { ...choices[name]!, ...c } })
  }

  function next(e: SyntheticEvent) {
    e.preventDefault()
    setError('')
    if (!plan) return look.isPending ? undefined : look.mutate()
    if (!chosen.length) return setError('Mark at least one collection.')
    const copies = chosen.filter((n) => choices[n]!.way === 'copy').map((n) => choices[n]!.as.trim())
    const taken = copies.find((c, i) => !c || has(plan.now, c) || has(plan.aliases, c) || copies.indexOf(c) !== i || chosen.some((n) => choices[n]!.way === 'own' && n === c))
    if (taken !== undefined) return setError(taken ? `The name ${taken} is taken. Choose another one.` : 'A copy needs a name.')
    if (!asked && (replaced.length || moved.length)) {
      setSure(false)
      return setAsked(true)
    }
    if (asked && !sure) return setError('Mark the box first.')
    run(plan)
  }

  function run(plan: Plan) {
    const requests = atOnce
      ? [{ name: collectionsText(chosen.length), body: { ...plan.ask, replace: replaced.length > 0 } }]
      : chosen.map((n) => ({ name: n, body: { ...plan.ask, collection: n, ...(choices[n]!.way === 'copy' ? { as: choices[n]!.as.trim() } : { replace: replaced.includes(n) }) } }))
    const done: string[] = []
    const work = start('restore', 'A restore is being prepared', async (tell) => {
      // Somebody may have created a collection since the person looked.
      const { now } = await present()
      const fresh = chosen.find((n) => choices[n]!.way === 'own' && has(now, n) && !has(plan.now, n))
      if (fresh) throw Error(`The collection ${fresh} was created in the meantime. Nothing was changed. Look again at what would be replaced.`)
      for (const [i, r] of requests.entries()) {
        tell(`Restoring ${r.name}, as of ${plan.at}${requests.length > 1 ? ` (${i + 1} of ${requests.length}; keep this page open)` : ''}`)
        try {
          done.push(...(await call<{ collections: string[] }>('POST', '/backups/restore', r.body)).collections)
        } catch (e) {
          throw requests.length > 1 && done.length ? new Error(`Restored: ${done.join(', ')}. Then ${r.name} failed: ${messageOf(e)}`, { cause: e }) : e
        }
      }
    })
    onClose()
    void tellEnd(work, () => `Restored: ${done.join(', ')}`)
  }

  const problem = error || (!plan && look.error ? messageOf(look.error) : '')
  // The message can repeat the time that was asked for.
  const near = !plan && look.error && byTime ? timesIn(messageOf(look.error)).filter((t) => toLocal(t) !== toLocal(time)) : []
  return (
    <Dialog aria-labelledby="restore-title" className="max-w-[720px] rounded-control" onClose={onClose}>
      <form className="grid gap-4 p-5" onSubmit={next}>
        <h2 id="restore-title" className="text-lg font-semibold">{asked ? (replaced.length ? 'Delete the present data?' : 'Change the aliases?') : plan ? `Restore the state of ${plan.at}` : 'Restore'}</h2>
        {!plan && (
          <>
            {last && (
              <Field name="Restore" className="w-72 max-w-full">
                <Select value={byTime ? 'time' : 'backup'} onChange={(e) => { setByTime(e.target.value === 'time'); look.reset() }}>
                  <option value="time">the state of a chosen time</option>
                  <option value="backup">a backup</option>
                </Select>
              </Field>
            )}
            {byTime ? (
              <>
                <Field name="Time" className="w-72 max-w-full" hint={`In the time zone of this browser, ${Intl.DateTimeFormat().resolvedOptions().timeZone}.`}>
                  <Input type="datetime-local" step="0.001" required value={time} onChange={(e) => { setTime(e.target.value); look.reset() }} />
                </Field>
                <p className="text-muted">Possible: {spans.map((s) => `${second(s.from)} to ${second(s.to)}`).join('; ')}. The state has every change that was confirmed up to this time.</p>
              </>
            ) : (
              <Field name="Backup" className="w-96 max-w-full">
                <Select value={backup} onChange={(e) => { setBackup(e.target.value); look.reset() }}>
                  {all.map((b) => <option key={b.name} value={b.name}>{backupTime(b.name)}, {resultOf(b).text.toLowerCase()}</option>)}
                </Select>
              </Field>
            )}
            <p className="text-muted">Nothing changes yet. First you see which collections there are.</p>
          </>
        )}
        {plan && !asked && (
          <>
            {plan.damaged && <p className="rounded-control bg-warn-soft px-3 py-2 text-warn">The last check found that the backup for this is damaged. Unless it was repaired since then, the server refuses the restore before it changes anything.</p>}
            <p className="text-muted">{!plan.collections.length ? 'There were no collections at that time.' : plan.collections.some((n) => has(plan.now, n)) ? 'Collections that exist now are kept, unless you choose to replace them.' : 'None of these collections exists now, so nothing is replaced.'}</p>
            {plan.collections.length > 1 && (
              <label className="flex w-max items-center gap-2"><Checkbox checked={chosen.length === plan.collections.length} onChange={(e) => { setError(''); setChoices(Object.fromEntries(Object.entries(choices).map(([n, c]) => [n, { ...c, on: e.target.checked }]))) }} />All collections</label>
            )}
            {!!plan.collections.length && (
              <ul className="max-h-[50vh] overflow-auto rounded-control border border-line-strong">
                {plan.collections.map((n) => {
                  const c = choices[n]!
                  const exists = has(plan.now, n)
                  const alias = has(plan.aliases, n)
                  return (
                    <li key={n} className="grid gap-2 border-b px-3 py-2.5 last:border-b-0">
                      <label className="flex min-w-0 items-start gap-2">
                        <Checkbox className="mt-0.5 shrink-0" checked={c.on} onChange={(e) => set(n, { on: e.target.checked })} />
                        <span className="min-w-0 wrap-anywhere">
                          <strong>{n}</strong>
                          <span className="block text-[13px] text-muted">{has(plan.points, n) ? `${pointsText(plan.points[n])} in the backup, ` : ''}{exists ? `exists now with ${pointsText(plan.now[n])}` : alias ? `the name is an alias of ${plan.aliases[n]} now` : 'does not exist now'}</span>
                        </span>
                      </label>
                      {c.on && (exists || alias) && (
                        <div className="flex flex-wrap items-end gap-3 pl-6">
                          <Select aria-label={`What to do with ${n}`} value={c.way} onChange={(e) => set(n, { way: e.target.value as Choice['way'] })}>
                            <option value="copy">Keep it and restore a copy</option>
                            {!alias && <option value="own">Replace it</option>}
                          </Select>
                          {c.way === 'copy' ? <Input aria-label={`Name of the copy of ${n}`} className="w-72 max-w-full" value={c.as} required maxLength={255} autoComplete="off" onChange={(e) => set(n, { as: e.target.value })} /> : <span className="py-1.5 text-late">The present data will be deleted.</span>}
                        </div>
                      )}
                    </li>
                  )
                })}
              </ul>
            )}
            {whole && (
              <label className="flex items-start gap-2">
                <Checkbox className="mt-0.5 shrink-0" checked={withAliases} onChange={(e) => setWithAliases(e.target.checked)} />
                <span>Restore the aliases as well<span className="block text-[13px] text-muted">{Object.keys(plan.aliases).length ? 'Aliases that exist now can then point to another collection.' : 'There are no aliases now.'}</span></span>
              </label>
            )}
            {!atOnce && chosen.length > 1 && <p className="text-[13px] text-muted">The collections are restored one after the other, and each time the whole backup is read.{whole ? '' : ' Aliases are not restored.'}</p>}
          </>
        )}
        {plan && asked && (
          <>
            {!!replaced.length && (
              <>
                <p>These collections get the state of {plan.at}. What they hold now is deleted, with everything that was written since then:</p>
                <ul className="max-h-[40vh] overflow-auto rounded-control border border-late">
                  {replaced.map((n) => (
                    <li key={n} className="border-b px-3 py-2 last:border-b-0 wrap-anywhere"><strong>{n}</strong><span className="block text-[13px]"><span className="text-late">{pointsText(plan.now[n])} now</span>{has(plan.points, n) ? `, ${pointsText(plan.points[n])} after the restore` : ''}</span></li>
                  ))}
                </ul>
              </>
            )}
            {!!moved.length && <p className="wrap-anywhere">Aliases get the target that they had then. These exist now and can change: {moved.map(([a, to]) => `${a} (now ${to})`).join(', ')}.</p>}
            <p className="text-muted">There is no way back, unless a newer backup has the present data.</p>
            <label className="flex items-start gap-2">
              <Checkbox className="mt-0.5 shrink-0" checked={sure} onChange={(e) => { setSure(e.target.checked); setError('') }} />
              {replaced.length ? `Delete the present data of ${collectionsText(replaced.length)}` : 'Change these aliases'}
            </label>
          </>
        )}
        <ErrorText>{sentence(problem)}</ErrorText>
        {!!near.length && <div className="flex flex-wrap items-center gap-2"><span className="text-muted">Nearest possible:</span>{near.map((t) => <Button key={t} size="small" onClick={() => { setTime(toLocal(t)); look.reset() }}>{second(t)}{/\.\d+/.exec(t)?.[0]}</Button>)}</div>}
        <div className="flex flex-wrap justify-end gap-2">
          <Button className="mr-auto" onClick={onClose}>Cancel</Button>
          {plan && <Button onClick={() => { setError(''); if (asked) setAsked(false); else { setPlan(null); look.reset() } }}>Back</Button>}
          {(!plan || !!plan.collections.length) && (
            <Button type="submit" variant="primary" className={asked && replaced.length ? 'bg-late text-pane' : ''} aria-disabled={look.isPending || (asked && !sure) || undefined}>
              {!plan ? (look.isPending ? 'Looking …' : 'Next') : asked ? (replaced.length ? 'Delete and restore' : 'Restore') : replaced.length || moved.length ? 'Next' : `Restore ${collectionsText(chosen.length)}`}
            </Button>
          )}
        </div>
      </form>
    </Dialog>
  )
}
