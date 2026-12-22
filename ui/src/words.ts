export const count = (n?: number | null) => (n ?? 0).toLocaleString('en')
export function size(n?: number | null) {
  if (!n) return '0 KB'
  return n >= 1e9 ? (n / 1e9).toFixed(2) + ' GB' : n >= 1e6 ? (n / 1e6).toFixed(1) + ' MB' : Math.ceil(n / 1e3) + ' KB'
}
const time = new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' })
const date = new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'short', year: 'numeric' })
/** Seconds since 1970, in the time zone of the browser. */
export const moment = (s?: number | null) => (s ? time.format(s * 1000) : 'Never')
export const day = (s?: number | null) => (s ? date.format(s * 1000) : 'Never')
export const utc = (text: string) => moment(Date.parse(text + 'Z') / 1000)
/** The time in the name of a backup: 20261222T183841Z. */
export const backupTime = (name: string) => utc(name.replace(/^(\d{4})(\d\d)(\d\d)T(\d\d)(\d\d)(\d\d)Z$/, '$1-$2-$3T$4:$5:$6'))
export function ago(s?: number | null) {
  if (!s) return 'never'
  const m = Math.max(0, Date.now() / 1000 - s) / 60
  return m < 1.5 ? 'just now' : m < 90 ? `${Math.round(m)} min ago` : m < 2880 ? `${Math.round(m / 60)} h ago` : `${Math.round(m / 1440)} days ago`
}
export const messageOf = (e: unknown) => (e instanceof Error ? e.message : String(e))
export const plain = (v: unknown) => (typeof v === 'string' ? v : JSON.stringify(v))
