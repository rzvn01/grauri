// Apply the theme before the page paints, so a dark theme never flashes white. Without a choice it follows the system.
const systemDark = matchMedia('(prefers-color-scheme: dark)')
function themeChoice() {
  try {
    const saved = localStorage.getItem('theme')
    return ['light', 'dark'].includes(saved) ? saved : 'system'
  } catch {
    return 'system'
  }
}
function applyTheme(choice = themeChoice()) {
  document.documentElement.dataset.theme = choice === 'dark' || (choice === 'system' && systemDark.matches) ? 'dark' : 'light'
}
applyTheme()
systemDark.addEventListener('change', () => {
  applyTheme()
  dispatchEvent(new Event('themechange'))
})
// If the app has not started after 15 s (a script failed while the server restarted), say so and reload.
setTimeout(() => {
  if (document.documentElement.dataset.started || !document.querySelector('main .boot')) return
  const line = document.querySelector('.boot-line')
  if (line) line.textContent = 'Still loading. The server may be restarting; this page reloads by itself.'
  setTimeout(() => location.reload(), 10000)
}, 15000)
