import { Ellipsis } from 'lucide-react'
import { DropdownMenu } from 'radix-ui'
import { useRef, type ReactNode } from 'react'
import { Button } from './button'

/**
 * A button that opens a short list of links. It is not modal: the page behind it stays usable, and Radix then adds no
 * style element, which the server's Content-Security-Policy would block.
 */
export function Menu({ button, children }: { button: ReactNode; children: ReactNode }) {
  return (
    <DropdownMenu.Root modal={false}>
      <DropdownMenu.Trigger asChild>{button}</DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content align="end" sideOffset={6} collisionPadding={8} className="z-30 grid w-68 rounded-control border border-line-strong bg-pane p-1.5 text-ink shadow-lg shadow-black/25">
          {children}
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  )
}
export function RowActions({ of, narrow, all }: { of: string; narrow: 'sm' | 'desk'; all: (false | { name: string; run: () => void })[] }) {
  const trigger = useRef<HTMLButtonElement>(null)
  const [first, ...rest] = all.filter((a) => a !== false)
  if (!first) return null
  const [wide, small] = narrow === 'sm' ? ['max-sm:hidden', 'sm:hidden'] : ['max-desk:hidden', 'desk:hidden']
  return (
    <span className="flex items-center justify-end gap-x-3">
      <Button variant="link" aria-label={`${first.name}, ${of}`} onClick={first.run}>{first.name}</Button>
      {rest.map((a) => <Button key={a.name} variant="link" className={wide} aria-label={`${a.name}, ${of}`} onClick={a.run}>{a.name}</Button>)}
      {!!rest.length && (
        <Menu button={<Button ref={trigger} variant="ghost" size="icon" className={small} aria-label={'More for ' + of}><Ellipsis /></Button>}>
          {rest.map((a) => <MenuItem key={a.name}><button type="button" onClick={() => { trigger.current?.focus(); a.run() }}>{a.name}</button></MenuItem>)}
        </Menu>
      )}
    </span>
  )
}
export const MenuItem = ({ children }: { children: ReactNode }) => (
  <DropdownMenu.Item asChild className="flex w-full items-center gap-2.5 rounded-control px-2.5 py-2 text-left text-sm outline-none data-highlighted:bg-hover aria-[current=page]:bg-action-soft [&_svg]:size-4 [&_svg]:text-muted">
    {children}
  </DropdownMenu.Item>
)
