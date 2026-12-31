import { useEffect, useRef, type ReactNode } from 'react'
import { cn } from '@/lib/cn'

export function PageHeader({ title, about, from, children }: { title: string; about?: ReactNode; from?: { name: string; to: string }; children?: ReactNode }) {
  return (
    <header className="flex shrink-0 flex-wrap items-center justify-between gap-x-6 gap-y-2 border-b px-(--edge) py-4">
      <div className="min-w-0">
        <h1 className="text-xl leading-7 font-medium tracking-[-0.025em] wrap-anywhere">
          {from && (
            <>
              <a className="text-muted underline decoration-line-strong underline-offset-4 hover:text-action" href={from.to}>{from.name}</a>
              <span className="mx-1.5 text-faint" aria-hidden="true">/</span>
            </>
          )}
          {title}
        </h1>
        {about && <p className="mt-0.5 max-w-[130ch] text-muted wrap-anywhere">{about}</p>}
      </div>
      {children && <div className="flex flex-wrap items-center gap-2">{children}</div>}
    </header>
  )
}
export const Nothing = ({ children }: { children: ReactNode }) => <p className="px-(--edge) py-14 text-center text-muted">{children}</p>
export const Bar = ({ className, ...rest }: React.ComponentProps<'form'>) => <form {...rest} className={cn('flex flex-wrap items-end gap-3 border-b px-(--edge) py-3', className)} />
export const Part = ({ title, about, children, actions }: { title: string; about?: ReactNode; children?: ReactNode; actions?: ReactNode }) => (
  <section className="border-b last:border-b-0">
    <div className="flex flex-wrap items-end justify-between gap-3 px-(--edge) pt-5 pb-3">
      <div>
        <h2 className="text-base font-semibold">{title}</h2>
        {about && <p className="mt-0.5 max-w-[110ch] text-muted">{about}</p>}
      </div>
      {actions}
    </div>
    {children}
  </section>
)
export const Badge = ({ tone, children }: { tone?: 'good' | 'bad' | 'warn'; children: ReactNode }) => (
  <span className={cn('inline-block rounded-control border border-line-strong px-1.5 text-xs leading-5 text-muted', tone === 'good' && 'border-transparent bg-action-soft text-action', tone === 'bad' && 'border-transparent bg-late-soft text-late', tone === 'warn' && 'border-transparent bg-warn-soft text-warn')}>{children}</span>
)
export const Code = ({ children, className }: { children: string; className?: string }) => (
  // A long text can be scrolled with the keyboard.
  <pre tabIndex={0} className={cn('overflow-auto border-y bg-raised px-(--edge) py-3 font-mono text-[13px] leading-5', className)}>{children}</pre>
)
/** A secret that is shown only now. */
export function ShownOnce({ name, secret, note, onCopy }: { name: string; secret: string; note: string; onCopy: () => void }) {
  const ref = useRef<HTMLDivElement>(null)
  useEffect(() => {
    void ref.current?.scrollIntoView({ block: 'center' })
  }, [secret])
  return (
    <div ref={ref} className="mx-(--edge) mb-4 rounded-control border border-action bg-action-soft p-3" role="status">
      <p className="font-semibold">{name}</p>
      <p className="my-1.5 flex flex-wrap items-center gap-3">
        <code className="rounded-control bg-pane px-2 py-1 font-mono text-[15px] wrap-anywhere select-all">{secret}</code>
        <button type="button" className="font-medium text-action underline-offset-3 hover:underline" onClick={() => void navigator.clipboard.writeText(secret).then(onCopy)}>
          Copy
        </button>
      </p>
      <p className="text-muted">{note}</p>
    </div>
  )
}
