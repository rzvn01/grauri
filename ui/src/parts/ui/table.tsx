import type { ComponentProps, MouseEvent } from 'react'
import { cn } from '@/lib/cn'

/** Figures line up on the right and share one width per digit, so they compare at a glance. */
interface Numeric {
  numeric?: boolean
}
// The first and the last cell stand on the edges of the page or panel.
const place = 'px-(--cell) first:pl-(--edge) last:pr-(--edge) overflow-hidden text-ellipsis'
const side = (numeric?: boolean) => (numeric ? 'text-right' : 'text-left')

/**
 * Only the rows scroll; the head stays in view. Each column has its width from its heading, and the ones without share
 * what is left: long names are cut and never push the numbers aside.
 */
export function Table({ className, ...rest }: ComponentProps<'table'>) {
  return (
    <div data-slot="table-scroll" className="min-h-0 overflow-auto overscroll-contain">
      <table {...rest} className={cn('w-full table-fixed border-separate border-spacing-0', className)} />
    </div>
  )
}
export const TableHead = ({ children }: ComponentProps<'thead'>) => (
  <thead className="sticky top-0 z-1">
    <tr>{children}</tr>
  </thead>
)
/** Small text behind a number, always as wide, so that the numbers stay in line. A narrow screen has it for screen readers only. */
export const Tail = ({ className, ...rest }: ComponentProps<'small'>) => <small {...rest} className={cn('inline-block w-23 text-right font-text text-xs text-muted max-wide:sr-only', className)} />
/**
 * With `tail` the heading stands over the numbers and not over the text behind them.
 * On narrower screens a long heading takes a second line, so that its column can stay as narrow as its numbers.
 */
export const HeadCell = ({ numeric, tail, className, children, ...rest }: ComponentProps<'th'> & Numeric & { tail?: boolean | 'short' }) => (
  <th scope="col" {...rest} className={cn('h-8 border-b bg-pane text-[13px] leading-4 font-medium text-ink wide:whitespace-nowrap max-wide:py-1', place, side(numeric), className)}>
    {tail ? <span className={tail === 'short' ? 'wide:mr-14' : 'wide:mr-23'}>{children}</span> : children}
  </th>
)
export const Row = ({ className, ...rest }: ComponentProps<'tr'>) => (
  <tr {...rest} className={cn('group/row hover:bg-hover [&:last-child>td]:border-b-0', rest.onClick && 'cursor-pointer', className)} />
)
export const Cell = ({ numeric, className, ...rest }: ComponentProps<'td'> & Numeric) => (
  <td {...rest} className={cn('h-(--row) border-b border-line whitespace-nowrap max-sm:h-12', place, side(numeric), className)} />
)

/** A click anywhere in a row opens it, except on a box to tick, on a link and on a button with a job of its own. */
export const inRow = (open: () => void) => (e: MouseEvent) => {
  if (!(e.target as Element).closest('input, a, [data-own]')) open()
}
/** The name that opens a row. The keyboard reaches the row through it. */
export const RowButton = ({ className, ...rest }: ComponentProps<'button'>) => <button type="button" {...rest} className={cn('max-w-full truncate text-left align-bottom hover:text-action hover:underline', className)} />
/** On a phone one line under the name holds what has no column there. */
export const SecondLine = ({ className, ...rest }: ComponentProps<'span'>) => <span {...rest} className={cn('block truncate font-text text-[13px] font-normal text-muted sm:hidden', className)} />
/** What a table shows when it has no rows. */
export const NoRows = ({ children }: ComponentProps<'p'>) => <p className="px-(--edge) py-12 text-center text-muted">{children}</p>
export const noMatch = 'No matching records. Change the search or reset the filters.'
