/**
 * The Agent's model select, shared by the side panel and the full-screen page
 * (stardelt/stardelt#2418, D3): every ready endpoint with its location, and the one sentence
 * saying where the next question's prompts go.
 *
 * `Auto` is the default (#2342): the backend ranks the ready endpoints by this catalog's
 * evals and falls back once. The person's choice is kept in this browser.
 */
import { useState } from 'react'
import type { ModelEndpoint } from '../api'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from './ui/select'

/** Where this browser keeps the person's endpoint choice (`auto` when nothing is stored). */
const ENDPOINT_KEY = 'stardelt.ask.endpoint'

/** The stored choice; a browser that refuses storage keeps Auto. */
function storedEndpoint(): string {
  try {
    return localStorage.getItem(ENDPOINT_KEY) ?? 'auto'
  } catch {
    return 'auto'
  }
}

/**
 * Every endpoint that may answer the Agent: purpose `ask`, the probe found it reachable, and
 * it answers in a JSON shape — the rule the backend applies to itself (`ready_ask_endpoints`),
 * in name order.
 */
export function askEndpointsOf(rows: ModelEndpoint[] | null | undefined): ModelEndpoint[] {
  return (Array.isArray(rows) ? rows : [])
    .filter(e => e.purposes.includes('ask') && e.reachable === true && e.jsonOutput === true)
    .sort((a, b) => a.name.localeCompare(b.name))
}

/** The endpoint choice and the promise its location makes, for one Agent surface. */
export function useAgentModel(endpoints: ModelEndpoint[]) {
  const [choice, setChoice] = useState(storedEndpoint)
  // A stored name that is no longer ready is Auto: a name that cannot answer is refused.
  const selected = choice !== 'auto' && endpoints.some(e => e.name === choice) ? choice : 'auto'
  function choose(name: string) {
    setChoice(name)
    try {
      localStorage.setItem(ENDPOINT_KEY, name)
    } catch {
      // A browser with no storage keeps the choice for this surface only.
    }
  }
  // Where the prompts of the next question go: the chosen endpoint's location, or, on
  // Auto, the strongest promise the ready endpoints keep.
  const chosen = endpoints.find(e => e.name === selected)
  const cloud = chosen ? chosen.location === 'cloud' : endpoints.some(e => e.location === 'cloud')
  const promise =
    selected === 'auto'
      ? cloud
        ? 'may use a cloud model · prompts may leave your cluster'
        : 'on-premise · prompts stay here'
      : cloud
        ? 'cloud · prompts leave your cluster'
        : 'on-premise · prompts stay here'
  return { selected, choose, cloud, promise }
}

/** The select and the promise line, as the panel's footer and the page's foot draw them. */
export function AgentModelPicker({ endpoints, selected, onSelect, promise, id }: {
  /** Every ready endpoint, in name order; the switcher offers them all. */
  endpoints: ModelEndpoint[]
  /** The chosen endpoint's name, or `auto`. */
  selected: string
  onSelect: (name: string) => void
  /** [`useAgentModel`]'s sentence for the chosen endpoint. */
  promise: string
  /** The `id` the label points at; two surfaces on one page need two ids. */
  id: string
}) {
  const cloud = selected === 'auto'
    ? endpoints.some(e => e.location === 'cloud')
    : endpoints.find(e => e.name === selected)?.location === 'cloud'
  // The labels live in one list: `SelectValue` resolves the closed trigger's text from `items`
  // (Base UI's rule), and the popup renders the same strings.
  const auto = endpoints.some(e => e.location === 'cloud') ? 'Auto · may use a cloud model' : 'Auto'
  const labelOf = (e: ModelEndpoint) => `${e.model} · ${e.location === 'cloud' ? 'cloud' : 'on-premise'}`
  const choices = [{ value: 'auto', label: auto }, ...endpoints.map(e => ({ value: e.name, label: labelOf(e) }))]
  return (
    <div className="text-[11px] flex flex-wrap items-center gap-x-2 gap-y-1">
      <label htmlFor={id} className="text-text-mute">Model</label>
      <Select
        value={selected}
        onValueChange={(next) => { if (next !== null) onSelect(next) }}
        items={choices}
      >
        <SelectTrigger id={id} aria-label="Model" className="input h-auto w-auto max-w-[260px] py-0.5 text-[11px]">
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          <SelectItem value="auto">{auto}</SelectItem>
          {endpoints.map(e => (
            <SelectItem key={e.name} value={e.name} title={e.name}>
              {labelOf(e)}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      <span className={cloud ? 'text-warn' : 'text-text-mute'}>{promise}</span>
    </div>
  )
}
