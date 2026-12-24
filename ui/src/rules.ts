// Rules that show a reader only some documents of a collection. The form knows conditions of the kind
// "this field is one of these values"; every other rule is edited as JSON and never rewritten by the form.
import { messageOf, plain } from './words'

export type Documents = Record<string, unknown>
export type Kind = 'text' | 'number' | 'bool'
export const kindNames: Record<Kind, string> = { text: 'Text', number: 'Whole number', bool: 'True or false' }
/** The values as they are typed, one in each line. */
export interface Condition { field: string; kind: Kind; values: string }
/** A rule in the form. `from` is the stored rule as long as nobody changed it here. */
export interface Draft { json: boolean; conditions: Condition[]; text: string; from?: unknown }

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
const hasOnly = (v: Record<string, unknown>, ...keys: string[]) => Object.keys(v).length === keys.length && keys.every((k) => Object.hasOwn(v, k))
const typed = (v: unknown): v is string => typeof v === 'string' && v !== '' && v === v.trim() && !/[\r\n]/.test(v)

/** The conditions of a rule, or null if the form cannot show it without losing something. */
export function conditionsOf(rule: unknown): Condition[] | null {
  if (!isObject(rule) || !hasOnly(rule, 'must') || !Array.isArray(rule.must) || !rule.must.length) return null
  const all = rule.must.map((c: unknown): Condition | null => {
    if (!isObject(c) || !hasOnly(c, 'key', 'match') || !typed(c.key) || !isObject(c.match)) return null
    const { value, any } = c.match
    const values: unknown = hasOnly(c.match, 'value') ? [value] : hasOnly(c.match, 'any') ? any : null
    if (!Array.isArray(values) || !values.length) return null
    const kind = values.every(typed) ? 'text' : values.every(Number.isSafeInteger) ? 'number' : values.every((v) => typeof v === 'boolean') ? 'bool' : null
    return kind && { field: c.key, kind, values: values.map(String).join('\n') }
  })
  return all.every((c) => c !== null) ? all : null
}

/** Whether the browser read all numbers of a rule as they are stored. It rounds very large ones. */
function exact(v: unknown): boolean {
  if (typeof v === 'number') return !Number.isInteger(v) || Number.isSafeInteger(v)
  return typeof v !== 'object' || v === null || Object.values(v).every(exact)
}

const pretty = (v: unknown) => JSON.stringify(v, null, 2)
export const newCondition: Condition = { field: '', kind: 'text', values: '' }
export const newDraft = (): Draft => ({ json: false, conditions: [newCondition], text: '' })
export function draftOf(rule: unknown): Draft {
  const conditions = conditionsOf(rule)
  return { json: !conditions, conditions: conditions ?? [newCondition], text: pretty(rule), from: rule }
}

function valuesOf({ field, kind, values }: Condition) {
  const lines = values.split('\n').map((v) => v.trim()).filter(Boolean)
  if (!field.trim()) throw Error('a condition needs a field')
  if (!lines.length) throw Error(`give at least one value for ${field}`)
  return lines.map((v) => {
    if (kind === 'text') return v
    if (kind === 'bool') {
      if (v !== 'true' && v !== 'false') throw Error(`"${v}" is not true or false`)
      return v === 'true'
    }
    const n = Number(v)
    if (!/^-?\d+$/.test(v) || !Number.isSafeInteger(n)) throw Error(`"${v}" is not a whole number that a browser can hold`)
    return n
  })
}
const filterOf = (conditions: Condition[]) => ({ must: conditions.map((c) => ({ key: c.field.trim(), match: { any: valuesOf(c) } })) })

/** The rule of a draft. Fails with a reason that can be shown. */
export function ruleOf(draft: Draft): unknown {
  if (!draft.json && !draft.from) return filterOf(draft.conditions)
  let rule = draft.from
  if (!rule) {
    try {
      rule = JSON.parse(draft.text)
    } catch (e) {
      throw Error('this is not valid JSON: ' + messageOf(e))
    }
  }
  if (!exact(rule)) throw Error('it has a number that is too large for a browser. Change the rules of this account through the API')
  return rule
}

/** The same rule in the other way of editing. JSON that is not a simple rule stays JSON. */
export function switched(draft: Draft, json: boolean): Draft {
  if (json === draft.json) return draft
  if (json) {
    try {
      return { ...draft, json, text: pretty(ruleOf(draft)) }
    } catch {
      return { ...draft, json, text: draft.text || pretty({ must: [{ key: 'groups', match: { any: ['hr'] } }] }) }
    }
  }
  const conditions = simple(draft)
  return conditions ? { ...draft, json, conditions } : draft
}
/** What the form would show for this draft, or null. */
export function simple(draft: Draft): Condition[] | null {
  if (!draft.json) return draft.conditions
  if (!draft.text.trim()) return [newCondition]
  try {
    return conditionsOf(draft.from ?? JSON.parse(draft.text))
  } catch {
    return null
  }
}

/** One line for each condition, or the JSON of a rule that has others. */
export function linesOf(rule: unknown): string[] | null {
  return conditionsOf(rule)?.map((c) => `${c.field} is one of: ${c.values.split('\n').map(plain).join(', ')}`) ?? null
}
export const jsonOf = pretty
