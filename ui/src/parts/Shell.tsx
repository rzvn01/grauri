import { ChevronDown, ChevronsLeft, ChevronsRight, CircleUser, DatabaseBackup, FileArchive, Info as InfoIcon, KeyRound, Layers, LayoutDashboard, LogOut, Moon, SquareTerminal, Sun, UsersRound, type LucideIcon } from 'lucide-react'
import { useEffect, useRef, useState } from 'react'
import { call, client, useCollections, useInfo, useRights, useSession } from '@/api'
import { cn } from '@/lib/cn'
import { report } from '@/messages'
import { useRoute } from '@/route'
import { count } from '@/words'
import { Button } from './ui/button'
import { Menu, MenuItem } from './ui/menu'

const groups: { name: string; admin?: boolean; items: [string, string, LucideIcon][] }[] = [
  { name: 'Data', items: [['overview', 'Overview', LayoutDashboard], ['collections', 'Collections', Layers]] },
  { name: 'Safety', items: [['snapshots', 'Snapshots', FileArchive], ['backups', 'Backups', DatabaseBackup]] },
  { name: 'Tools', items: [['console', 'Console', SquareTerminal]] },
  { name: 'Administration', admin: true, items: [['users', 'Users', UsersRound], ['keys', 'API keys', KeyRound]] },
]
const remembered = (key: string) => {
  try {
    return localStorage.getItem(key)
  } catch {
    return null
  }
}
const remember = (key: string, value: string) => {
  try {
    localStorage.setItem(key, value)
  } catch {
    // Without storage the choice lasts until the page is closed.
  }
}

/** Brand, menu and what concerns the whole server: a column on the left, or lines on top of a narrow window. */
export function Shell() {
  const [short, setShort] = useState(remembered('menu') === 'short')
  const [page = 'overview'] = useRoute()
  const { admin } = useRights()
  const { data: all } = useCollections()
  const menu = useRef<HTMLElement>(null)
  useEffect(() => {
    void menu.current?.querySelector('[aria-current]')?.scrollIntoView({ block: 'nearest', inline: 'center' })
  }, [page])
  const fold = () => {
    setShort(!short)
    remember('menu', short ? 'long' : 'short')
  }
  return (
    <header className={cn('flex min-w-0 max-desk:flex-wrap max-desk:items-center max-desk:gap-x-4 max-desk:gap-y-1 max-desk:border-b max-desk:bg-menu max-desk:px-(--edge) max-desk:py-2 desk:min-h-0 desk:flex-col desk:border-r desk:bg-menu', short ? 'desk:w-14' : 'desk:w-52')}>
      <a href="#/overview" className={cn('flex shrink-0 items-center gap-2.5 text-base leading-none font-semibold desk:px-3.5 desk:pt-4 desk:pb-3.5', short && 'desk:justify-center desk:px-0')}>
        <img src="./mark.svg" alt="" className="size-7 rounded-[7px]" />
        <span className={cn(short && 'desk:sr-only')}>Grauri</span>
      </a>
      <nav ref={menu} aria-label="Main" className="flex min-w-0 flex-1 gap-1 max-desk:order-last max-desk:w-full max-desk:flex-none max-desk:overflow-x-auto desk:min-h-0 desk:flex-col desk:overflow-y-auto desk:px-2">
        {groups.filter((g) => !g.admin || admin).map((g) => (
          <div key={g.name} className="flex gap-1 desk:mb-3 desk:flex-col desk:gap-0.5">
            <p className={cn('px-2.5 pb-1 text-xs text-faint max-desk:hidden', short && 'sr-only')}>{g.name}</p>
            {g.items.map(([to, name, Icon]) => (
              <a key={to} href={'#/' + to} title={short ? name : undefined} aria-current={page === to ? 'page' : undefined} className={cn('flex h-8 shrink-0 items-center gap-2.5 rounded-control px-2.5 text-muted hover:bg-hover hover:text-ink aria-[current=page]:bg-action-soft aria-[current=page]:font-semibold aria-[current=page]:text-ink', short && 'desk:justify-center desk:px-0')}>
                <Icon className="size-4 shrink-0 stroke-[1.8]" />
                <span className={cn(short && 'desk:sr-only')}>{name}</span>
                {to === 'collections' && !!all?.length && <span className={cn('ml-auto text-xs max-desk:hidden', page === to ? 'text-muted' : 'text-faint', short && 'hidden')}>{count(all.length)}</span>}
              </a>
            ))}
          </div>
        ))}
        <button type="button" onClick={fold} aria-label={short ? 'Show the names in the menu' : undefined} className={cn('mt-auto mb-2 flex h-8 items-center gap-2.5 rounded-control px-2.5 text-muted hover:bg-hover hover:text-ink max-desk:hidden', short && 'justify-center px-0')}>
          {short ? <ChevronsRight className="size-4" /> : <ChevronsLeft className="size-4" />}
          {!short && 'Collapse menu'}
        </button>
      </nav>
      <div className={cn('flex min-w-0 items-center gap-1 max-desk:ml-auto desk:flex-wrap desk:border-t desk:p-2', short && 'desk:flex-col')}>
        <State short={short} />
        <Person short={short} />
        <Theme />
      </div>
    </header>
  )
}

function State({ short }: { short: boolean }) {
  const { data, error } = useInfo()
  const text = error ? 'The server does not answer' : !data ? 'Connecting' : data.leader === null ? `Version ${data.version}` : `${data.instance ?? 'This instance'} ${data.leader ? 'leads' : 'stands by'}`
  return (
    <p className={cn('flex w-full min-w-0 items-center gap-2 px-2.5 py-1 text-xs text-muted max-desk:hidden', short && 'justify-center px-0')} title={data ? `${text}, version ${data.version}` : text}>
      <i className={cn('size-2 shrink-0 rounded-full', error ? 'bg-late' : 'bg-ok')} />
      <span className={cn('truncate', short && 'sr-only')}>{text}</span>
    </p>
  )
}

function Theme() {
  const root = document.documentElement
  const [dark, setDark] = useState(root.dataset.theme === 'dark')
  useEffect(() => {
    const look = () => setDark(root.dataset.theme === 'dark')
    addEventListener('themechange', look)
    return () => removeEventListener('themechange', look)
  }, [root])
  return (
    <Button variant="ghost" size="icon" className="desk:ml-auto" aria-pressed={dark} aria-label="Dark theme" title="Dark theme" onClick={() => {
      root.dataset.theme = dark ? 'light' : 'dark'
      remember('theme', root.dataset.theme)
      setDark(!dark)
    }}>
      {dark ? <Sun /> : <Moon />}
    </Button>
  )
}

function Person({ short }: { short: boolean }) {
  const { data } = useSession()
  const name = data?.user?.name ?? 'No sign-in'
  const leave = () => void call('POST', '/auth/logout', {}).then(() => { client.clear(); location.hash = ''; location.reload() }).catch(report)
  return (
    <Menu button={
      <Button variant="ghost" className="min-w-0 px-2.5" title={name}>
        <CircleUser />
        <span className={cn('max-w-28 truncate text-ink', short && 'desk:sr-only')}>{name}</span>
        {!short && <ChevronDown />}
      </Button>
    }>
      {data?.user && <MenuItem><a href="#/profile"><CircleUser />Profile</a></MenuItem>}
      <MenuItem><a href="#/about"><InfoIcon />About</a></MenuItem>
      {data?.user && <MenuItem><button type="button" onClick={leave}><LogOut />Sign out</button></MenuItem>}
    </Menu>
  )
}
