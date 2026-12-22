import type { ComponentProps, ReactNode } from 'react'
import { cn } from '@/lib/cn'

const box = 'h-8 w-full min-w-0 rounded-control border border-line-strong bg-pane px-2.5 text-sm text-ink placeholder:text-faint disabled:opacity-45'

export const Input = ({ className, ...rest }: ComponentProps<'input'>) => <input {...rest} className={cn(box, className)} />
export const Textarea = ({ className, ...rest }: ComponentProps<'textarea'>) => <textarea {...rest} className={cn(box, 'h-auto min-h-16 resize-y py-1.5', className)} />
/** The browser's own list: long lists, typing to find and phones work as people know it. */
export const Select = ({ className, ...rest }: ComponentProps<'select'>) => <select {...rest} className={cn(box, 'w-auto max-w-60 pr-1.5 text-ellipsis hover:bg-hover', className)} />
export const Checkbox = ({ className, ...rest }: ComponentProps<'input'>) => <input {...rest} type="checkbox" className={cn('block size-4 cursor-pointer accent-action', className)} />

/** A label above its field, with a hint below it. */
export function Field({ name, hint, className, children }: { name: string; hint?: string; className?: string; children: ReactNode }) {
  return (
    // The field is always passed as the child of the label.
     
    <label className={cn('grid min-w-0 content-start gap-1 text-[13px] font-semibold [&>:is(input,select,textarea)]:w-full [&>:is(input,select,textarea)]:max-w-none [&>:is(input,select,textarea)]:font-normal', className)}>
      {name}
      {children}
      {hint && <small className="text-xs font-normal text-muted">{hint}</small>}
    </label>
  )
}
/** A value the user cannot change is shown as text, not as a dropdown with one option. */
export function FixedField({ name, value }: { name: string; value: string }) {
  return (
    <div data-slot="fixed-field" className="grid min-w-0 content-start gap-1 text-[13px]">
      <span className="font-semibold">{name}</span>
      <strong className="flex min-h-8 items-center rounded-control border border-dashed wrap-anywhere border-line-strong px-2.5 text-sm font-medium"><span className="min-w-0">{value}</span></strong>
    </div>
  )
}
export const ErrorText = ({ children, id }: { children: string; id?: string }) => (
  <p id={id} role="alert" className="text-sm text-late empty:hidden">
    {children}
  </p>
)
