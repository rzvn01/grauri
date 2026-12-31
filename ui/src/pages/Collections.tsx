import { Plus, Search } from 'lucide-react'
import { useState, type SyntheticEvent } from 'react'
import { call, client, link, useCollections, useInfo, useRights, vectorsOf } from '@/api'
import { notify } from '@/messages'
import { Nothing, PageHeader } from '@/parts/bits'
import { Button } from '@/parts/ui/button'
import { Dialog } from '@/parts/ui/dialog'
import { Checkbox, ErrorText, Field, Input, Select } from '@/parts/ui/form'
import { Cell, HeadCell, inRow, Row, SecondLine, Table, TableHead } from '@/parts/ui/table'
import { go } from '@/route'
import { count, messageOf, pointsText } from '@/words'

export function Collections() {
  const { data, error } = useCollections()
  const { create } = useRights()
  const [find, setFind] = useState('')
  const [adding, setAdding] = useState(false)
  const shown = data?.filter((c) => (c.name + ' ' + c.aliases.join(' ')).toLowerCase().includes(find.trim().toLowerCase()))
  return (
    <>
      <PageHeader title="Collections" about={data && `${count(data.length)} ${data.length === 1 ? 'collection' : 'collections'} with ${pointsText(data.reduce((n, c) => n + (c.info?.points_count ?? 0), 0))}.`}>
        {create && <Button variant="primary" onClick={() => setAdding(true)}><Plus />New collection</Button>}
      </PageHeader>
      <div className="relative border-b px-(--edge) py-2">
        <Search className="absolute top-1/2 ml-2.5 size-4 -translate-y-1/2 text-faint" aria-hidden="true" />
        <Input aria-label="Search collections" placeholder="Search name or alias" className="pl-8" value={find} onChange={(e) => setFind(e.target.value)} />
      </div>
      {error && <Nothing>{messageOf(error)}</Nothing>}
      {shown?.length ? (
        <Table>
          <TableHead>
            <HeadCell>Name</HeadCell>
            <HeadCell className="max-sm:hidden">Vectors</HeadCell>
            <HeadCell className="max-desk:hidden">Aliases</HeadCell>
            <HeadCell numeric className="w-28 max-desk:hidden">Indexes</HeadCell>
            <HeadCell numeric className="w-36 max-desk:hidden">In search index</HeadCell>
            <HeadCell numeric className="w-32">Points</HeadCell>
          </TableHead>
          <tbody>
            {shown.map(({ name, info, aliases }) => {
              const vectors = info ? vectorsOf(info).map((v) => v.text).join(' · ') : ''
              const open = '/collections/' + encodeURIComponent(name)
              return (
                <Row key={name} onClick={inRow(() => go(open))}>
                  <Cell className="font-semibold" title={name}><a className="hover:text-action hover:underline" href={'#' + open}>{name}</a><SecondLine>{vectors}</SecondLine></Cell>
                  <Cell className="text-muted max-sm:hidden" title={vectors}>{vectors || 'None'}</Cell>
                  <Cell className="text-muted max-desk:hidden">{aliases.join(', ') || '–'}</Cell>
                  <Cell numeric className="max-desk:hidden">{info ? count(Object.keys(info.payload_schema).length) : '?'}</Cell>
                  <Cell numeric className="text-muted max-desk:hidden">{info ? count(info.indexed_vectors_count) : '?'}</Cell>
                  <Cell numeric className="font-semibold">{info ? count(info.points_count) : '?'}</Cell>
                </Row>
              )
            })}
          </tbody>
        </Table>
      ) : (
        shown && <Nothing>{data?.length ? 'No collection has this name.' : 'There are no collections yet. An application creates them, or you do it here.'}</Nothing>
      )}
      {adding && <NewCollection onClose={() => setAdding(false)} />}
    </>
  )
}

function NewCollection({ onClose }: { onClose: () => void }) {
  const models = useInfo().data?.models ?? []
  const [size, setSize] = useState(String(models[0]?.size ?? 384))
  const [error, setError] = useState('')
  async function submit(e: SyntheticEvent<HTMLFormElement>) {
    e.preventDefault()
    const f = new FormData(e.currentTarget)
    const name = String(f.get('name')).trim()
    const smaller = { '': null, int8: { scalar: { type: 'int8' } }, binary: { binary: {} } }[String(f.get('smaller'))]
    try {
      await call('PUT', link(name), {
        vectors: { size: Number(size), distance: f.get('distance') },
        ...(f.get('words') ? { sparse_vectors: { words: { modifier: 'idf' } } } : {}),
        ...(smaller ? { quantization_config: smaller } : {}),
      })
      await client.invalidateQueries({ queryKey: ['collections'] })
      notify(`${name} was created`)
      go('/collections/' + encodeURIComponent(name) + '/points')
    } catch (e) {
      setError(messageOf(e))
    }
  }
  return (
    <Dialog aria-labelledby="new-title" className="max-w-[480px] rounded-control" onClose={onClose}>
      <form className="grid gap-4 p-5" onSubmit={submit}>
        <h2 id="new-title" className="text-lg font-semibold">New collection</h2>
        <Field name="Name"><Input name="name" required maxLength={255} autoComplete="off" data-autofocus /></Field>
        <div className="grid grid-cols-2 gap-3">
          <Field name="Numbers per vector" hint={models.length ? models.map((m) => `${m.name}: ${m.size}`).join(', ') : 'Given by your model.'}><Input type="number" min={1} max={65536} required value={size} onChange={(e) => setSize(e.target.value)} /></Field>
          <Field name="Distance" hint="Cosine fits most text models."><Select name="distance"><option>Cosine</option><option>Dot</option><option>Euclid</option><option>Manhattan</option></Select></Field>
        </div>
        <Field name="Memory" hint="Short codes are searched first, then compared with the originals on disk."><Select name="smaller"><option value="">Full vectors</option><option value="int8">Smaller: 8 bits per number</option><option value="binary">Smallest: 1 bit per number</option></Select></Field>
        <label className="flex items-center gap-2"><Checkbox name="words" />Also search by words (sparse vector “words”)</label>
        <ErrorText>{error}</ErrorText>
        <div className="flex justify-end gap-2"><Button onClick={onClose}>Cancel</Button><Button type="submit" variant="primary">Create</Button></div>
      </form>
    </Dialog>
  )
}
