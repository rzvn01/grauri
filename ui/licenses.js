// Writes the licence of every package whose code or font is in the built files next to them.
import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'

const packageOf = (path) => /^(.*[\\/]node_modules[\\/](?:@[^\\/]+[\\/])?[^\\/]+)[\\/]/.exec(path)?.[1]

export function licenses() {
  return {
    name: 'licenses',
    generateBundle(_, bundle) {
      const folders = new Set()
      for (const file of Object.values(bundle)) {
        for (const [path, part] of Object.entries(file.modules ?? {})) if (part.renderedLength) folders.add(packageOf(path))
        for (const path of file.originalFileNames ?? []) folders.add(packageOf(join(process.cwd(), path)))
      }
      // The stylesheet is made by Tailwind CSS and starts with its base styles.
      folders.add(join(process.cwd(), 'node_modules/tailwindcss'))
      folders.delete(undefined)
      const texts = [...folders].map((folder) => {
        const { name, version, license } = JSON.parse(readFileSync(join(folder, 'package.json'), 'utf8'))
        const file = readdirSync(folder).find((f) => /^licen[cs]e/i.test(f))
        if (!file) throw Error(name + ' has no licence text')
        return { name, text: `${name} ${version} (${license})\n\n${readFileSync(join(folder, file), 'utf8').replaceAll('\r\n', '\n').trim()}\n` }
      })
      texts.sort((a, b) => a.name.localeCompare(b.name))
      this.emitFile({ type: 'asset', fileName: 'licenses.txt', source: texts.map((t) => t.text).join('\n' + '-'.repeat(80) + '\n\n') })
    },
  }
}
