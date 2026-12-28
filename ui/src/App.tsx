import { useEffect, type ReactNode } from 'react'
import { useRights, useSession } from './api'
import { About } from './pages/About'
import { Backups } from './pages/Backups'
import { CollectionPage } from './pages/CollectionPage'
import { Collections } from './pages/Collections'
import { Console } from './pages/Console'
import { Keys } from './pages/Keys'
import { Overview } from './pages/Overview'
import { Profile } from './pages/Profile'
import { FirstPassword, SignIn } from './pages/SignIn'
import { Snapshots } from './pages/Snapshots'
import { Users } from './pages/Users'
import { AskDialog } from './parts/AskDialog'
import { Nothing } from './parts/bits'
import { Shell } from './parts/Shell'
import { Toast } from './parts/Toast'
import { useRoute } from './route'
import { messageOf } from './words'

export function App() {
  const { data, error } = useSession()
  const ready = !!data || !!error
  useEffect(() => {
    if (!ready) return
    document.documentElement.dataset.started = '1'
    document.getElementById('boot')?.remove()
  }, [ready])
  if (!data) return error ? <Nothing>{messageOf(error)}</Nothing> : null
  if (!data.open && !data.user) return <SignIn first={!data.users} company={data.company} />
  if (data.user?.mustChange) return <FirstPassword user={data.user} />
  return (
    <div className="grid h-dvh grid-rows-[auto_minmax(0,1fr)] desk:grid-cols-[auto_minmax(0,1fr)] desk:grid-rows-1">
      <Shell />
      <main id="main" tabIndex={-1} className="flex min-w-0 flex-col overflow-auto">
        <Page />
      </main>
      <AskDialog />
      <Toast />
    </div>
  )
}

function Page(): ReactNode {
  const [page = 'overview', name, tab] = useRoute()
  const { admin } = useRights()
  const title = name && page === 'collections' ? name : page[0]!.toUpperCase() + page.slice(1)
  useEffect(() => {
    document.title = `${title} · Grauri`
  }, [title])
  switch (page) {
    case 'overview':
      return <Overview />
    case 'collections':
      return name ? <CollectionPage key={name} name={name} tab={tab ?? 'search'} /> : <Collections />
    case 'snapshots':
      return <Snapshots />
    case 'backups':
      return <Backups />
    case 'console':
      return <Console />
    case 'users':
      return admin ? <Users /> : <Nothing>Only administrators can manage users.</Nothing>
    case 'keys':
      return admin ? <Keys /> : <Nothing>Only administrators can manage API keys.</Nothing>
    case 'profile':
      return <Profile />
    case 'about':
      return <About />
    default:
      return <Nothing>This page does not exist.</Nothing>
  }
}
