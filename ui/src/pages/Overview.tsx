import { ChevronRight, Layers } from 'lucide-react'
import type { ReactNode } from 'react'
import { useCollections, useInfo, useRights, vectorsOf } from '@/api'
import { cn } from '@/lib/cn'
import { Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Cell, HeadCell, Row, Table, TableHead } from '@/parts/ui/table'
import { ago, count, size } from '@/words'

function Tile({ name, value, line, bad, share }: { name: string; value: string; line: ReactNode; bad?: boolean; share?: number }) {
  return (
    <div className="border-b px-(--edge) py-4 sm:border-r desk:last:border-r-0">
      <p className="text-[13px] text-muted">{name}</p>
      <p className={cn('my-0.5 text-[26px] leading-9 font-semibold tracking-[-0.02em]', bad && 'text-late')}>{value}</p>
      <p className="text-[13px] text-muted">{line}</p>
      {share !== undefined && <svg className="mt-2 h-1 w-full rounded-full bg-line" viewBox="0 0 100 1" preserveAspectRatio="none" aria-hidden="true"><rect width={share * 100} height="1" className="fill-action" /></svg>}
    </div>
  )
}

export function Overview() {
  const { data: all } = useCollections()
  const { data: info } = useInfo()
  const { all: everything } = useRights()
  const known = all?.filter((c) => c.info) ?? []
  const points = known.reduce((n, c) => n + c.info!.points_count, 0)
  const largest = [...known].sort((a, b) => b.info!.points_count - a.info!.points_count)
  const most = Math.max(1, largest[0]?.info!.points_count ?? 1)
  // Small collections are compared completely and need no index.
  const big = known.filter((c) => c.info!.points_count > 5000 && vectorsOf(c.info!).some((v) => v.kind === 'dense'))
  const wanted = big.reduce((n, c) => n + c.info!.points_count * vectorsOf(c.info!).filter((v) => v.kind === 'dense').length, 0)
  const done = big.reduce((n, c) => n + c.info!.indexed_vectors_count, 0)
  const building = big.filter((c) => c.info!.indexed_vectors_count < c.info!.points_count * 0.9)
  const late = (info?.backup_hours ?? 24) * 1.5
  const old = info?.backups && (!info.last_backup || info.now - info.last_backup > late * 3600)
  const disk = info?.disk
  const todo: [string, string, string][] = [
    ...(disk && disk.free < disk.reserve * 3 ? [['!', disk.free < disk.reserve ? 'the disk is almost full, new data is refused' : `the disk is getting full: ${size(disk.free)} of ${size(disk.size)} left`, '#/collections'] as [string, string, string]] : []),
    ...(info && !info.backups && everything ? [['!', 'backups to S3 are not set up', '#/backups'] as [string, string, string]] : []),
    ...(old ? [['!', info.last_backup ? `the last backup is older than ${Math.round(late)} hours` : 'there is no backup yet', '#/backups'] as [string, string, string]] : []),
    ...(building.length ? [[count(building.length), building.length === 1 ? 'collection builds its search index' : 'collections build their search index', '#/collections'] as [string, string, string]] : []),
  ]
  return (
    <>
      <PageHeader title="Overview" about="What is stored, and whether it is safe.">
        <Button asChild variant="primary"><a href="#/collections"><Layers />Collections</a></Button>
      </PageHeader>
      <div className="grid sm:grid-cols-2 desk:grid-cols-4">
        <Tile name="Points" value={count(points)} line={`in ${count(all?.length)} ${all?.length === 1 ? 'collection' : 'collections'}`} />
        <Tile name="Search index" value={wanted ? Math.min(100, Math.round((done / wanted) * 100)) + ' %' : 'Not needed'} line={wanted ? (building.length ? 'searches are slower until it is complete' : 'complete') : 'small collections are compared completely'} share={wanted ? Math.min(1, done / wanted) : undefined} />
        <Tile name="Memory" value={size(info?.memory)} line={info?.leader === null || !info ? 'used by the server' : `used by ${info.instance ?? 'this instance'}, which ${info.leader ? 'leads' : 'stands by'}`} />
        <Tile name="Last backup" value={!info ? '…' : !info.backups ? 'Not set up' : info.last_backup ? ago(info.last_backup) : 'None yet'} line={info?.backups ? 'to S3, only new data is uploaded' : 'GRAURI_BACKUP_URL turns them on'} bad={!!old} />
      </div>
      <div className="grid min-h-0 desk:grid-cols-[minmax(0,2fr)_minmax(0,1fr)]">
        <section className="border-b desk:border-r">
          <h2 className="px-(--edge) pt-4 text-base font-semibold">Largest collections</h2>
          <p className="px-(--edge) pb-3 text-[13px] text-muted">By number of points.</p>
          {largest.length ? (
            <div className="border-t">
              <Table>
                <TableHead>
                  <HeadCell>Collection</HeadCell>
                  <HeadCell className="max-sm:hidden">Vectors</HeadCell>
                  <HeadCell numeric className="w-32">Points</HeadCell>
                  <HeadCell className="w-1/4 max-sm:hidden"><span className="sr-only">Share</span></HeadCell>
                </TableHead>
                <tbody>
                  {largest.slice(0, 10).map((c) => (
                    <Row key={c.name}>
                      <Cell className="font-semibold"><a className="hover:text-action hover:underline" href={'#/collections/' + encodeURIComponent(c.name)}>{c.name}</a></Cell>
                      <Cell className="text-muted max-sm:hidden">{vectorsOf(c.info!).map((v) => v.text).join(' · ') || 'None'}</Cell>
                      <Cell numeric className="font-semibold">{count(c.info!.points_count)}</Cell>
                      <Cell className="max-sm:hidden"><svg className="h-1.5 w-full" viewBox="0 0 100 1" preserveAspectRatio="none" aria-hidden="true"><rect width={(c.info!.points_count / most) * 100} height="1" className="fill-action" /></svg></Cell>
                    </Row>
                  ))}
                </tbody>
              </Table>
            </div>
          ) : (
            all && <Nothing>There are no collections yet.</Nothing>
          )}
        </section>
        <section className="border-b">
          <h2 className="px-(--edge) pt-4 pb-3 text-base font-semibold">Needs attention</h2>
          {todo.length ? (
            <ul className="border-t">
              {todo.map(([n, text, to]) => (
                <li key={text} className="border-b last:border-b-0">
                  <a href={to} className="flex h-9 items-center gap-3 px-(--edge) hover:bg-hover"><b className="min-w-4 text-right text-late">{n}</b>{text}<ChevronRight className="ml-auto size-4 text-faint" /></a>
                </li>
              ))}
            </ul>
          ) : (
            <p className="border-t px-(--edge) py-6 text-muted">Nothing right now.</p>
          )}
        </section>
      </div>
    </>
  )
}
