import type { Role } from '@/api'
import { Checkbox, Field, Select } from '@/parts/ui/form'

export const roleNames: Record<Role, string> = { admin: 'Administrator', editor: 'Editor', reader: 'Reader' }
export const roleHelp: Record<Role, string> = { admin: 'everything, with users and keys', editor: 'changes data and collections', reader: 'searches and reads' }

/** Role and collections, for a user or a key. */
export function Access({ role, setRole, chosen, setChosen, names, noAdmin }: { role: Role; setRole: (r: Role) => void; chosen: string[] | null; setChosen: (c: string[] | null) => void; names: string[]; noAdmin?: boolean }) {
  return (
    <>
      <Field name="Role" hint={roleHelp[role]} className="w-52">
        <Select value={role} onChange={(e) => setRole(e.target.value as Role)}>
          {(['reader', 'editor', 'admin'] as const).filter((r) => !noAdmin || r !== 'admin').map((r) => <option key={r} value={r}>{roleNames[r]}</option>)}
        </Select>
      </Field>
      {role !== 'admin' && (
        <fieldset className="grid w-72 content-start gap-1 text-[13px]">
          <legend className="font-semibold">Collections</legend>
          <Select aria-label="Collections" className="mt-1 mb-1 w-full max-w-none" value={chosen ? 'some' : 'all'} onChange={(e) => setChosen(e.target.value === 'all' ? null : [])}>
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
    </>
  )
}
