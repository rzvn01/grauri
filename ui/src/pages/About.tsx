import { useInfo } from '@/api'
import { PageHeader, Part } from '@/parts/bits'
import { size } from '@/words'

export function About() {
  const { data } = useInfo()
  const facts: [string, string][] = [
    ['Version', data?.version ?? '…'],
    ['Instance', data?.instance ?? '–'],
    ['Role', data?.leader === null ? 'Single instance' : data?.leader ? 'Leader' : 'Standby'],
    ['Memory in use', size(data?.memory)],
    ['Models', data?.models.map((m) => `${m.name} (${m.size})`).join(', ') || 'None'],
    ['Backups', data?.backups ? 'Set up' : 'Not set up'],
  ]
  return (
    <>
      <PageHeader title="About" about="Grauri is a vector database that is safe on network storage. Apache License 2.0." />
      <Part title="This server">
        <dl className="grid grid-cols-[160px_minmax(0,1fr)] gap-y-1.5 px-(--edge) pb-6">
          {facts.map(([k, v]) => <div key={k} className="contents"><dt className="text-muted">{k}</dt><dd className="wrap-anywhere">{v}</dd></div>)}
        </dl>
      </Part>
      <Part title="Licences" about={<>Grauri is independent and not affiliated with Qdrant Solutions GmbH. <a className="text-action underline underline-offset-3" href="./licenses.txt" target="_blank" rel="noreferrer">Licences of the packages in this dashboard</a> and <a className="text-action underline underline-offset-3" href="./licenses-server.txt" target="_blank" rel="noreferrer">in the server</a></>} />
    </>
  )
}
