import { useEffect, useLayoutEffect, useRef, type ComponentProps, type KeyboardEvent } from 'react'
import { cn } from '@/lib/cn'
import { createStore } from '@/lib/store'

/** The open dialogs, the last one on top. A message has to be inside the top one to be seen and clicked. */
export const openDialogs = createStore<HTMLDialogElement[]>([])

const ignoreHeld = (e: KeyboardEvent) => {
  const pressed = e.key === 'Enter' ? ':not(textarea)' : e.key === ' ' && 'button'
  if (e.repeat && pressed && (e.target as Element).matches(pressed)) e.preventDefault()
}

/**
 * The browser's own dialog. The field marked data-autofocus, or else the first one, gets the keyboard; the
 * keyboard stays inside, Escape closes it, and the focus goes back to where it was.
 * It needs no style element at run time, which the server's Content-Security-Policy would block.
 */
export function Dialog({ onClose, className, ...rest }: Omit<ComponentProps<'dialog'>, 'open' | 'onClose'> & { onClose: () => void }) {
  const ref = useRef<HTMLDialogElement>(null)
  const closed = useRef(onClose)
  useEffect(() => {
    closed.current = onClose
  })
  useLayoutEffect(() => {
    const el = ref.current
    if (!el) return
    el.showModal()
    el.querySelector<HTMLElement>('[data-autofocus]')?.focus()
    openDialogs.set([...openDialogs.get(), el])
    // The event comes a moment later; by then the dialog may be open again.
    const tell = () => el.isConnected && !el.open && closed.current()
    el.addEventListener('close', tell)
    return () => {
      el.removeEventListener('close', tell)
      openDialogs.set(openDialogs.get().filter((d) => d !== el))
      el.close()
    }
  }, [])
  return <dialog {...rest} ref={ref} onKeyDown={ignoreHeld} className={cn('m-auto max-h-[calc(100dvh-32px)] w-full max-w-[600px] overflow-auto border border-line-strong bg-pane text-ink', className)} />
}
