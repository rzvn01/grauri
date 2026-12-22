'use strict'
const $ = (id) => document.getElementById(id)
const main = $('main')
let key = sessionStorage.getItem('key') || ''
let server = {}
let turn = 0

// Everything from the server is added as text, never as HTML.
function el(tag, more, ...children) {
  const e = document.createElement(tag)
  for (const [k, v] of Object.entries(more || {})) {
    if (k.startsWith('on')) e.addEventListener(k.slice(2), v)
    else if (v === true) e.setAttribute(k, '')
    else if (v !== false && v != null) e.setAttribute(k, v)
  }
  e.append(...children.flat(9).filter((c) => c != null && c !== false))
  return e
}

function tell(text, wrong) {
  const box = el('div', { class: wrong ? 'wrong' : '' }, text)
  $('notice').append(box)
  setTimeout(() => box.remove(), wrong ? 9000 : 4000)
}

class Refused extends Error {}

async function api(method, path, body) {
  const head = { 'content-type': 'application/json' }
  if (key) head['api-key'] = key
  const r = await fetch(path.replace(/^\//, './'), { method, headers: head, body: body === undefined ? undefined : JSON.stringify(body) })
  const v = await r.json().catch(() => ({}))
  if (r.status === 401) throw new Refused(v.status?.error)
  if (!r.ok) throw new Error(v.status?.error || `${r.status} ${r.statusText}`)
  return v.result
}

/** Runs an action of a button and shows what goes wrong. */
const act = (f) => async (event) => {
  event.preventDefault()
  const button = event.submitter || event.currentTarget
  if ('disabled' in button) button.disabled = true
  $('notice').replaceChildren()
  try {
    await f(event)
  } catch (e) {
    if (e instanceof Refused) signIn()
    else tell(e.message, true)
  } finally {
    if ('disabled' in button) button.disabled = false
  }
}

function sure(text) {
  const d = $('ask')
  d.querySelector('p').textContent = text
  d.returnValue = 'no'
  d.showModal()
  return new Promise((done) => d.addEventListener('close', () => done(d.returnValue === 'yes'), { once: true }))
}

const count = (n) => Number(n ?? 0).toLocaleString('en')
const size = (n) => (n >= 1e9 ? (n / 1e9).toFixed(2) + ' GB' : n >= 1e6 ? (n / 1e6).toFixed(1) + ' MB' : Math.ceil(n / 1e3) + ' KB')
const at = (name) => '/collections/' + encodeURIComponent(name)
const show = (...parts) => main.replaceChildren(...parts.flat(9).filter(Boolean))
const table = (heads, rows) =>
  el('div', { class: 'scroll' }, el('table', {}, el('thead', {}, el('tr', {}, heads.map(([h, c]) => el('th', { class: c, scope: 'col' }, h)))), el('tbody', {}, rows)))

/** Vectors of a collection as [name, settings, kind]. */
function vectorsOf(info) {
  const p = info.config.params
  const dense = typeof p.vectors?.size === 'number' ? [['', p.vectors]] : Object.entries(p.vectors || {})
  return [...dense.map(([n, v]) => [n, v, v.multivector_config ? 'multi' : 'dense']), ...Object.entries(p.sparse_vectors || {}).map(([n, v]) => [n, v, 'sparse'])]
}
const describe = ([n, v, kind]) =>
  (n ? n + ': ' : '') + (kind === 'sparse' ? 'sparse' + (v.modifier === 'idf' ? ', IDF' : '') : `${v.size} × ${v.distance}` + (kind === 'multi' ? ', multi-vector' : ''))

function signIn(why) {
  const input = el('input', { type: 'password', autocomplete: 'current-password', required: true, size: 40 })
  const form = el('form', { class: 'sheet', onsubmit: act(async () => {
    key = input.value.trim()
    try {
      await api('GET', '/collections')
    } catch (e) {
      key = ''
      if (!(e instanceof Refused)) throw e
      return tell('This key is not accepted.', true)
    }
    sessionStorage.setItem('key', key)
    route()
  }) }, el('h1', {}, 'Sign in'), el('p', { class: 'soft' }, why || 'This server needs an API key or a token. It is kept until you close this tab.'),
  el('div', { class: 'row' }, el('label', {}, 'API key', input), el('button', { class: 'main' }, 'Sign in')))
  show(form)
  input.focus()
}

async function collections() {
  const names = (await api('GET', '/collections')).collections.map((c) => c.name).sort()
  const infos = await Promise.all(names.map((n) => api('GET', at(n)).catch(() => null)))
  const aliases = (await api('GET', '/aliases').catch(() => ({ aliases: [] }))).aliases
  return () => show(
    el('h1', {}, 'Collections'),
    names.length ? table([['Name'], ['Points', 'number'], ['Vectors'], ['In the index', 'number'], ['Aliases']], names.map((n, i) => {
      const info = infos[i]
      return el('tr', {}, el('td', {}, el('a', { href: '#' + at(n) }, n)), el('td', { class: 'number' }, info ? count(info.points_count) : '?'),
        el('td', {}, info ? vectorsOf(info).map((v) => el('div', {}, describe(v))) : ''), el('td', { class: 'number' }, info ? count(info.indexed_vectors_count) : ''),
        el('td', {}, aliases.filter((a) => a.collection_name === n).map((a) => a.alias_name).join(', ')))
    })) : el('p', { class: 'soft' }, 'There are no collections. An application creates them, or you can do it in the ', el('a', { href: '#/console' }, 'console'), '.'),
  )
}

const plain = (v) => (typeof v === 'string' ? v : JSON.stringify(v))

function point(p, name, onSimilar, onGone) {
  const fields = Object.entries(p.payload || {})
  const box = el('article', { class: 'point' }, el('header', {}, el('span', { class: 'id' }, String(p.id)), p.score !== undefined && el('span', { class: 'score' }, 'score ' + p.score.toFixed(4)),
    el('button', { class: 'plain', type: 'button', onclick: act(() => onSimilar(p.id)) }, 'Find similar'),
    el('button', { class: 'plain', type: 'button', onclick: act(async (e) => {
      const old = box.querySelector('pre')
      if (old) return old.remove()
      const full = (await api('POST', at(name) + '/points', { ids: [p.id], with_vector: true }))[0]
      box.append(el('pre', { tabindex: 0 }, JSON.stringify(full?.vector, null, 1).replace(/\n\s+(?=-?[\d.])/g, ' ')))
    }) }, 'Vectors'),
    el('button', { class: 'plain danger', type: 'button', onclick: act(async () => {
      if (!(await sure(`Delete the point ${p.id} from ${name}? This cannot be undone.`))) return
      await api('POST', at(name) + '/points/delete?wait=true', { points: [p.id] })
      tell('Deleted.')
      box.remove()
      onGone?.()
    }) }, 'Delete')),
  fields.length ? el('dl', {}, fields.flatMap(([k, v]) => [el('dt', {}, k), el('dd', {}, plain(v))])) : el('p', { class: 'soft' }, 'No payload'))
  return box
}

function readFilter(box) {
  if (!box.value.trim()) return undefined
  try {
    return JSON.parse(box.value)
  } catch (e) {
    throw new Error('The filter is not valid JSON: ' + e.message)
  }
}
const filterBox = () => el('textarea', { spellcheck: 'false', placeholder: '{"must": [{"key": "city", "match": {"value": "Cluj"}}]}' })

async function collection(name, tab = 'search') {
  const info = await api('GET', at(name))
  const vectors = vectorsOf(info)
  const link = (t, text) => el('a', { href: `#${at(name)}/${t}`, 'aria-current': t === tab ? 'page' : null }, text)
  const top = [el('h1', {}, name), el('p', { class: 'soft' }, `${count(info.points_count)} points · ${vectors.map(describe).join(' · ') || 'no vectors'}`),
    el('nav', { class: 'tabs', 'aria-label': 'Collection' }, link('search', 'Search'), link('points', 'Points'), link('settings', 'Settings'))]
  return () => (tab === 'points' ? points : tab === 'settings' ? settings : search)(name, info, vectors, top)
}

function search(name, info, vectors, top) {
  const ways = []
  const dense = vectors.filter((v) => v[2] === 'dense')
  for (const { name: model, size } of server.models || []) for (const [n, v] of dense) if (v.size === size) ways.push({ text: `Meaning, with ${model}` + (n ? ` in ${n}` : ''), using: n, query: (q) => ({ text: q, model }) })
  for (const [n, , kind] of vectors) if (kind === 'sparse') ways.push({ text: `Words, BM25 in ${n}`, using: n, query: (q) => ({ text: q, model: 'qdrant/bm25' }) })
  for (const [field, s] of Object.entries(info.payload_schema || {})) if (s.data_type === 'text' && s.params?.scoring) ways.push({ text: `Words in the field ${field}`, using: field, query: (q) => ({ text: q }) })
  const similar = vectors.filter((v) => v[2] !== 'sparse' || dense.length === 0).map(([n]) => ({ text: 'Similar to the point with this ID' + (n ? `, by ${n}` : ''), using: n, query: (q) => (/^\d+$/.test(q) ? Number(q) : q) }))
  ways.push(...similar)
  if (!ways.length) return show(top, el('p', { class: 'soft' }, 'This collection has no vectors and no text index with scoring, so there is nothing to search with. Use ', el('a', { href: `#${at(name)}/points` }, 'Points'), ' instead.'))
  const input = el('input', { required: true, autocomplete: 'off' })
  const how = el('select', {}, ways.map((w, i) => el('option', { value: i }, w.text)))
  const limit = el('input', { type: 'number', min: 1, max: 200, value: 10, size: 5 })
  const filter = filterBox()
  const out = el('div', { 'aria-live': 'polite' })
  const run = async () => {
    const way = ways[how.value]
    const start = performance.now()
    const body = { query: way.query(input.value.trim()), limit: Number(limit.value), with_payload: true, filter: readFilter(filter) }
    if (way.using) body.using = way.using
    const { points: found } = await api('POST', at(name) + '/points/query', body)
    out.replaceChildren(el('p', { class: 'soft' }, `${found.length} found in ${Math.round(performance.now() - start)} ms`), ...found.map((p) => point(p, name, more)))
  }
  const more = async (id) => {
    input.value = id
    how.value = ways.indexOf(similar[0])
    await run()
    scrollTo({ top: 0 })
  }
  show(top, el('form', { class: 'sheet', onsubmit: act(run) }, el('div', { class: 'row' }, el('label', { class: 'grow' }, 'Search for', input), el('label', {}, 'How', how), el('label', {}, 'Results', limit), el('button', { class: 'main' }, 'Search')),
    el('details', {}, el('summary', { class: 'soft' }, 'Filter'), filter)), out)
  input.focus()
}

function points(name, info, vectors, top) {
  const id = el('input', { autocomplete: 'off' })
  const filter = filterBox()
  const out = el('div')
  const next = el('button', { type: 'button', hidden: true, onclick: act(() => load(true)) }, 'Show more')
  let offset = null
  const similar = (id) => {
    sessionStorage.setItem('similar', JSON.stringify([name, id]))
    location.hash = `${at(name)}/search`
  }
  const load = async (more) => {
    if (!more) offset = null
    const one = id.value.trim()
    if (one && !more) {
      const found = await api('POST', at(name) + '/points', { ids: [/^\d+$/.test(one) ? Number(one) : one], with_payload: true })
      next.hidden = true
      return out.replaceChildren(...(found.length ? found.map((p) => point(p, name, similar)) : [el('p', { class: 'soft' }, 'There is no point with this ID.')]))
    }
    const page = await api('POST', at(name) + '/points/scroll', { limit: 25, offset, filter: readFilter(filter), with_payload: true })
    offset = page.next_page_offset
    if (!more) out.replaceChildren()
    out.append(...page.points.map((p) => point(p, name, similar)))
    if (!more && !page.points.length) out.append(el('p', { class: 'soft' }, 'No points.'))
    next.hidden = offset == null
  }
  show(top, el('form', { class: 'sheet', onsubmit: act(() => load()) }, el('div', { class: 'row' }, el('label', { class: 'grow' }, 'ID (empty shows all)', id), el('button', { class: 'main' }, 'Show')), el('details', {}, el('summary', { class: 'soft' }, 'Filter'), filter)), out, el('p', {}, next))
  load().catch((e) => tell(e.message, true))
}

function settings(name, info, vectors, top) {
  const fields = Object.entries(info.payload_schema || {})
  show(top, (info.warnings || []).map((w) => el('p', {}, w.message)),
    el('h2', {}, 'Indexes on the payload'), fields.length ? table([['Field'], ['Kind'], ['']], fields.map(([f, s]) => el('tr', {}, el('td', {}, f), el('td', {}, s.data_type), el('td', {}, el('button', { class: 'plain danger', type: 'button', onclick: act(async () => {
      if (!(await sure(`Remove the index on ${f}? Filters on it still work, but slower.`))) return
      await api('DELETE', `${at(name)}/index/${encodeURIComponent(f)}?wait=true`)
      route()
    }) }, 'Remove'))))) : el('p', { class: 'soft' }, 'None. Filters on large collections are faster with an index.'),
    el('h2', {}, 'Configuration'), el('pre', { tabindex: 0 }, JSON.stringify(info.config, null, 2)),
    el('h2', {}, 'Delete'), el('p', {}, 'Deletes the collection with all its points. Snapshots and backups stay.'),
    el('button', { class: 'danger', type: 'button', onclick: act(async () => {
      if (!(await sure(`Delete the collection ${name} with ${count(info.points_count)} points? This cannot be undone.`))) return
      await api('DELETE', at(name))
      tell(`${name} was deleted.`)
      location.hash = '/'
    }) }, 'Delete this collection'))
}

async function download(path, name) {
  const r = await fetch(path.replace(/^\//, './'), { headers: key ? { 'api-key': key } : {} })
  if (!r.ok) throw new Error('The file could not be read.')
  const url = URL.createObjectURL(await r.blob())
  el('a', { href: url, download: name }).click()
  setTimeout(() => URL.revokeObjectURL(url), 60000)
}

async function copies() {
  const names = (await api('GET', '/collections')).collections.map((c) => c.name).sort()
  const lists = await Promise.all([['', '/snapshots'], ...names.map((n) => [n, at(n) + '/snapshots'])].map(async ([n, p]) => (await api('GET', p).catch(() => [])).map((s) => ({ ...s, of: n, path: p }))))
  const backups = server.backups ? await api('GET', '/backups') : null
  const of = el('select', {}, el('option', { value: '/snapshots' }, 'All collections'), names.map((n) => el('option', { value: at(n) + '/snapshots' }, n)))
  const files = lists.flat().sort((a, b) => (a.creation_time < b.creation_time ? 1 : -1))
  return () => show(el('h1', {}, 'Snapshots and backups'),
    el('h2', {}, 'Snapshots'), el('p', { class: 'soft' }, 'Files next to the data, for moving collections or before a risky change.'),
    el('form', { class: 'row', onsubmit: act(async () => {
      const s = await api('POST', of.value)
      tell(`${s.name} was created.`)
      route()
    }) }, el('label', {}, 'Of', of), el('button', { class: 'main' }, 'Create snapshot')),
    files.length > 0 && table([['File'], ['Of'], ['Created (UTC)'], ['Size', 'number'], ['']], files.map((s) => el('tr', {}, el('td', {}, s.name), el('td', {}, s.of || 'all collections'), el('td', {}, (s.creation_time || '').replace('T', ' ')), el('td', { class: 'number' }, size(s.size)),
      el('td', {}, el('button', { class: 'plain', type: 'button', onclick: act(() => download(`${s.path}/${encodeURIComponent(s.name)}`, s.name)) }, 'Download'), ' ', el('button', { class: 'plain danger', type: 'button', onclick: act(async () => {
        if (!(await sure(`Delete the snapshot ${s.name}?`))) return
        await api('DELETE', `${s.path}/${encodeURIComponent(s.name)}`)
        route()
      }) }, 'Delete'))))),
    el('h2', {}, 'Backups'), backups ? [el('form', { class: 'row', onsubmit: act(async () => {
      const b = await api('POST', '/backups')
      tell(`Backup ${b.name}: ${size(b.uploaded)} uploaded.`)
      route()
    }) }, el('button', { class: 'main' }, 'Back up now')), table([['Name'], ['Collections'], ['Points', 'number'], ['Size', 'number']], backups.slice().reverse().map((b) => el('tr', {}, el('td', {}, b.name), el('td', {}, Object.keys(b.collections).join(', ')), el('td', { class: 'number' }, count(Object.values(b.collections).reduce((a, n) => a + n, 0))), el('td', { class: 'number' }, size(b.size)))))]
      : el('p', { class: 'soft' }, 'Backups to S3 are not set up. The setting is GRAURI_BACKUP_URL.'))
}

async function consolePage() {
  const method = el('select', {}, ['GET', 'POST', 'PUT', 'PATCH', 'DELETE'].map((m) => el('option', {}, m)))
  const path = el('input', { value: '/collections', required: true, spellcheck: 'false', autocomplete: 'off' })
  const body = el('textarea', { spellcheck: 'false' })
  const out = el('pre', { tabindex: 0, hidden: true })
  return () => show(el('h1', {}, 'Console'), el('p', { class: 'soft' }, 'Sends a request to the REST interface, with your key.'),
    el('form', { class: 'sheet', onsubmit: act(async () => {
      if (method.value === 'DELETE' && !(await sure(`Send DELETE ${path.value}?`))) return
      let v
      try {
        v = body.value.trim() ? JSON.parse(body.value) : undefined
      } catch (e) {
        throw new Error('The body is not valid JSON: ' + e.message)
      }
      const answer = await api(method.value, path.value, method.value === 'GET' ? undefined : v)
      out.hidden = false
      out.textContent = JSON.stringify(answer, null, 2)
    }) }, el('div', { class: 'row' }, el('label', {}, 'Method', method), el('label', { class: 'grow' }, 'Path', path), el('button', { class: 'main' }, 'Send')), el('p'), el('label', {}, 'Body (JSON)', body)), out)
}

async function route() {
  const mine = ++turn
  const [first, second, third] = location.hash.slice(1).split('/').filter(Boolean).map(decodeURIComponent)
  document.querySelectorAll('.bar nav a').forEach((a) => {
    const here = a.hash === '#/' ? !first || first === 'collections' : a.hash === '#/' + first
    here ? a.setAttribute('aria-current', 'page') : a.removeAttribute('aria-current')
  })
  $('leave').hidden = !key
  try {
    server = await api('GET', '/info').catch((e) => (e instanceof Refused ? Promise.reject(e) : {}))
    $('state').textContent = [server.version && `Version ${server.version}`, server.leader === true && 'this instance leads', server.leader === false && 'this instance stands by'].filter(Boolean).join(' · ')
    const draw = await (first === 'collections' && second ? collection(second, third) : first === 'copies' ? copies() : first === 'console' ? consolePage() : collections())
    if (mine !== turn) return
    draw()
    document.title = (second || { copies: 'Snapshots and backups', console: 'Console' }[first] || 'Collections') + ' – Grauri'
    const similar = JSON.parse(sessionStorage.getItem('similar') || 'null')
    if (similar && similar[0] === second && (!third || third === 'search')) {
      sessionStorage.removeItem('similar')
      const form = main.querySelector('form')
      form.querySelector('input').value = similar[1]
      const how = form.querySelector('select')
      how.value = [...how.options].find((o) => o.text.startsWith('Similar'))?.value
      form.requestSubmit()
    }
  } catch (e) {
    if (mine !== turn) return
    if (e instanceof Refused) return signIn()
    show(el('h1', {}, 'This did not work'), el('p', { class: 'wrong' }, e.message), el('p', {}, el('a', { href: '#/' }, 'Back to the collections')))
  }
}

$('theme').addEventListener('click', () => {
  const dark = matchMedia('(prefers-color-scheme: dark)').matches
  const now = document.documentElement.dataset.theme || (dark ? 'dark' : 'light')
  document.documentElement.dataset.theme = now === 'dark' ? 'light' : 'dark'
  localStorage.setItem('theme', document.documentElement.dataset.theme)
})
$('leave').addEventListener('click', () => {
  key = ''
  sessionStorage.clear()
  signIn('You are signed out.')
})
if (localStorage.getItem('theme')) document.documentElement.dataset.theme = localStorage.getItem('theme')
addEventListener('hashchange', route)
route()
