import { DropdownMenu } from 'radix-ui'
import type { ReactNode } from 'react'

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
export const MenuItem = ({ children }: { children: ReactNode }) => (
  <DropdownMenu.Item asChild className="flex w-full items-center gap-2.5 rounded-control px-2.5 py-2 text-left text-sm outline-none data-highlighted:bg-hover aria-[current=page]:bg-action-soft [&_svg]:size-4 [&_svg]:text-muted">
    {children}
  </DropdownMenu.Item>
)
