import { useQuery } from '@tanstack/react-query'
import { LoaderCircle, X } from 'lucide-react'
import { useState } from 'react'
import { call, useInfo, useRights, type BackupEntry } from '@/api'
import { outcome, start, tellEnd, useJobs } from '@/jobs'
import { cn } from '@/lib/cn'
import { useStore } from '@/lib/store'
import { Badge, Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Cell, HeadCell, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { backupTime, count, messageOf, second, size } from '@/words'
import { RestoreDialog } from './Restore'

export interface Span { from: string; to: string }
/** The times that can be restored, joined where one backup leads on to the next. Oldest first. */
export function spansOf(all: BackupEntry[]): Span[] {
  const out: Span[] = []
  for (const { moment, until } of [...all].sort((a, b) => a.name.localeCompare(b.name))) {
    if (!moment || !until || Date.parse(until) <= Date.parse(moment)) continue
    const last = out.at(-1)
    if (!last || Date.parse(moment) > Date.parse(last.to)) out.push({ from: moment, to: until })
    else if (Date.parse(until) > Date.parse(last.to)) last.to = until
  }
  return out
}

const results: Record<string, { text: string; tone?: 'good' | 'bad' | 'warn' }> = {
  proven: { text: 'Proven', tone: 'good' },
  damaged: { text: 'Damaged', tone: 'bad' },
  'not comparable': { text: 'Not comparable', tone: 'warn' },
}
export const resultOf = (b: BackupEntry) => (b.check ? (results[b.check.result] ?? { text: b.check.result }) : { text: 'Not checked' })
const resultHelp = (b: BackupEntry) =>
  !b.check ? 'Nobody has restored this backup for a check.' : `Checked ${second(b.check.time)}. ${b.check.problem ?? (b.check.result === 'proven' ? 'It was restored for the check, and everything was there.' : 'The files are intact, but the backup has no values to compare.')}`

export function Backups() {
  const { data: info } = useInfo()
  const { create: may, all, admin } = useRights()
  const on = !!info?.backups && all
  const jobs = useJobs(on)
  const list = useQuery({ queryKey: ['backups'], enabled: on, queryFn: async () => (await call<BackupEntry[]>('GET', '/backups')).reverse() })
  const [restoring, setRestoring] = useState<{ backup?: string } | null>(null)
  const ended = useStore(outcome)
  const backUp = () => tellEnd(start('backup', 'A backup is being made', () => call<{ uploaded: number }>('POST', '/backups')), (b) => `Backup done, ${size(b.uploaded)} uploaded`)
  const check = (b: BackupEntry) =>
    tellEnd(start('check', `The backup of ${backupTime(b.name)} is being checked`, () => call<{ result: string }>('POST', '/backups/check', { backup: b.name })), (r) =>
      r.result === 'proven' ? `The backup of ${backupTime(b.name)} is proven: everything can be restored` : `The files of the backup of ${backupTime(b.name)} are intact, but it has no values to compare`)
  const spans = spansOf(list.data ?? [])
  const damaged = list.data?.filter((b) => b.check?.result === 'damaged') ?? []
  const running = Object.entries(jobs).filter(([, text]) => text)
  const newest = list.data?.[0]
  const text = !all ? 'Your account is limited to some collections, and a backup holds all of them.' : info && !info.backups ? 'Backups are off. To turn them on, set GRAURI_BACKUP_URL, GRAURI_BACKUP_ACCESS_KEY and GRAURI_BACKUP_SECRET_KEY to an S3 storage and start the server again.' : list.error ? messageOf(list.error) : list.data ? 'There is no backup yet.' : 'Loading …'
  return (
    <>
      <PageHeader title="Backups" about="Copies of all collections in S3, on their own schedule. Only new data is uploaded, so frequent backups cost little.">
        {on && admin && !!list.data?.length && <Button disabled={!!jobs.restore} onClick={() => setRestoring({})}>Restore …</Button>}
        {on && may && newest && <Button disabled={!!jobs.check} title="Restores the newest backup for a check, next to the running data" onClick={() => void check(newest)}>{jobs.check ? 'Checking …' : 'Check now'}</Button>}
        {on && may && <Button variant="primary" disabled={!!jobs.backup} onClick={() => void backUp()}>{jobs.backup ? 'Backing up …' : 'Back up now'}</Button>}
      </PageHeader>
      <div role="status">
        {running.map(([job, text]) => (
          <p key={job} className="flex items-center gap-2 border-b bg-action-soft px-(--edge) py-2 wrap-anywhere"><LoaderCircle className="size-4 shrink-0 animate-spin" />{text}. This can take some minutes.</p>
        ))}
      </div>
      {ended && !(ended.bad && damaged.some((b) => b.check?.problem && ended.text.includes(b.check.problem))) && (
        <div className={cn('flex items-start gap-3 border-b px-(--edge) py-2', ended.bad ? 'bg-late-soft text-late' : 'bg-action-soft')}>
          <p className="min-w-0 flex-1 wrap-anywhere">{ended.text}</p>
          <button type="button" aria-label="Close this message" onClick={() => outcome.set(null)}><X className="size-4" /></button>
        </div>
      )}
      {damaged.map((b) => <p key={b.name} role="alert" className="border-b bg-late-soft px-(--edge) py-2 text-late wrap-anywhere">The backup of {backupTime(b.name)} is damaged: {b.check?.problem}. Use another one for a restore.</p>)}
      {list.data?.length ? (
        <>
          <section aria-label="Times that can be restored" className="border-b px-(--edge) py-3">
            {spans.length ? (
              <>
                <h2 className="font-semibold">Any time can be restored</h2>
                <ul>{spans.map((s) => <li key={s.from}>from {second(s.from)} to {second(s.to)}</li>)}</ul>
              </>
            ) : (
              <p className="text-muted">Only the moments of the backups can be restored. With GRAURI_BACKUP_LOG_SECONDS the server also copies its logs, and then any time in between can be restored.</p>
            )}
          </section>
          <Table>
            <TableHead><HeadCell className="w-52 max-sm:w-auto">Made</HeadCell><HeadCell className="max-sm:hidden">Collections</HeadCell><HeadCell numeric className="w-32 max-desk:hidden">Points</HeadCell><HeadCell numeric className="w-26 max-sm:hidden">Size</HeadCell><HeadCell className="w-38 max-sm:w-30">Last check</HeadCell>{may && <HeadCell className="w-36 max-sm:w-22"><span className="sr-only">Actions</span></HeadCell>}</TableHead>
            <tbody>
              {list.data.map((b) => (
                <Row key={b.name}>
                  <Cell className="font-semibold" title={b.name}>{backupTime(b.name)}<SecondLine>{size(b.size)}, {count(Object.keys(b.collections).length)} collections</SecondLine></Cell>
                  <Cell className="text-muted max-sm:hidden" title={Object.keys(b.collections).join(', ')}>{Object.keys(b.collections).join(', ') || 'None'}</Cell>
                  <Cell numeric className="max-desk:hidden">{count(Object.values(b.collections).reduce((a, n) => a + n, 0))}</Cell>
                  <Cell numeric className="max-sm:hidden">{size(b.size)}</Cell>
                  <Cell title={resultHelp(b)}><Badge tone={resultOf(b).tone}>{resultOf(b).text}</Badge></Cell>
                  {may && (
                    <Cell>
                      <span className="flex flex-wrap justify-end gap-x-3">
                        <Button variant="link" aria-label={'Check the backup of ' + backupTime(b.name)} disabled={!!jobs.check} onClick={() => void check(b)}>Check</Button>
                        {admin && <Button variant="link" aria-label={'Restore the backup of ' + backupTime(b.name)} disabled={!!jobs.restore} onClick={() => setRestoring({ backup: b.name })}>Restore</Button>}
                      </span>
                    </Cell>
                  )}
                </Row>
              ))}
            </tbody>
          </Table>
        </>
      ) : (
        <Nothing>{text}</Nothing>
      )}
      {restoring && list.data && <RestoreDialog all={list.data} spans={spans} first={restoring.backup} onClose={() => setRestoring(null)} />}
    </>
  )
}
