import { createPortal } from 'react-dom'
import { useStore } from '@/lib/store'
import { closeToast, toast } from '@/messages'
import { openDialogs } from './ui/dialog'

/**
 * An open dialog covers the page and blocks clicks outside it, so the message moves into the dialog on top. Only into a
 * form that opened later it does not: there it would look like a message about that form.
 */
export function Toast() {
  const message = useStore(toast)
  const place = useStore(openDialogs).findLast((d) => d.id !== 'modal' || d === message?.form) ?? document.body
  const { action } = message ?? {}
  function run() {
    closeToast()
    action?.run()
  }
  return createPortal(
    <div id="toast" role="status" hidden={!message} className="fixed bottom-6 left-1/2 z-50 flex w-max max-w-[min(640px,92vw)] -translate-x-1/2 items-baseline gap-4 rounded-control bg-ink px-4 py-2.5 text-pane shadow-lg shadow-black/30 [&[hidden]]:hidden">
      {message?.text}
      {action && (
        <button type="button" className="font-bold underline underline-offset-3" onClick={run}>
          {action.label}
        </button>
      )}
    </div>,
    place,
  )
}
