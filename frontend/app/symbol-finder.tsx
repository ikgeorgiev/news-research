"use client"

import { Fragment, KeyboardEvent, useEffect, useId, useMemo, useRef, useState } from "react"

import { currentDay, hasMatured, issueName } from "@/lib/preferreds"
import { findSymbols, SymbolGroup } from "@/lib/symbol-search"

const STEPS: Record<string, number> = { ArrowDown: 1, ArrowUp: -1, PageDown: 8, PageUp: -8 }

/** Search results with one highlighted option, for the news filter and the watchlist form. */
function useSymbolList(groups: SymbolGroup[], query: string, chosen = "") {
  const id = useId()
  const results = useMemo(() => findSymbols(groups, query), [groups, query])
  const [moved, setMoved] = useState<{ query: string; symbol: string } | null>(null)
  // The best match is highlighted until the arrow keys choose another option.
  const active = [moved?.query === query ? moved.symbol : null, results.best, chosen]
    .find(symbol => symbol && results.symbols.includes(symbol)) ?? null

  const move = (event: KeyboardEvent) => {
    const step = STEPS[event.key]
    if (!step) return false
    event.preventDefault()
    const last = results.symbols.length - 1
    const from = active ? results.symbols.indexOf(active) : step > 0 ? -1 : last + 1
    const symbol = results.symbols[Math.max(0, Math.min(last, from + step))]
    if (symbol) setMoved({ query, symbol })
    return true
  }
  const optionId = (symbol: string) => `${id}-${symbol}`
  return {
    active, move, optionId, groups: results.groups, query,
    inputProps: {
      role: "combobox", "aria-autocomplete": "list", "aria-controls": id,
      autoCapitalize: "characters", autoComplete: "off", autoCorrect: "off", spellCheck: false,
    } as const,
    listId: id,
  }
}

function SymbolOptions({ isSelected, list, multiple, onPick }: {
  isSelected: (symbol: string) => boolean
  list: ReturnType<typeof useSymbolList>
  multiple?: boolean
  onPick: (symbol: string) => void
}) {
  const box = useRef<HTMLUListElement>(null)
  const today = currentDay()
  const opened = useRef(false)

  useEffect(() => {
    const option = list.active ? document.getElementById(list.optionId(list.active)) : null
    const element = box.current
    if (!option || !element) return
    // Scroll this list only. scrollIntoView would also move the page behind it.
    const { offsetTop: top, offsetHeight: height } = option
    if (!opened.current) element.scrollTop = top - (element.clientHeight - height) / 2
    else if (top < element.scrollTop) element.scrollTop = top
    else if (top + height > element.scrollTop + element.clientHeight) element.scrollTop = top + height - element.clientHeight
    opened.current = true
  }, [list.active, list.query])

  const option = (symbol: string, name: string, issue: boolean, note?: string) => (
    <li key={symbol} id={list.optionId(symbol)} role="option" aria-selected={isSelected(symbol)}
      className="symbol-option" data-active={symbol === list.active || undefined} data-issue={issue || undefined}
      onClick={() => onPick(symbol)}>
      <span className="symbol-option-code">{symbol}</span>
      <span className="symbol-option-name">{name}</span>
      {note && <span className="symbol-option-note">{note}</span>}
    </li>
  )
  // Keyboard focus stays in the field while the mouse is used here.
  return <div className="symbol-options" onMouseDown={event => event.preventDefault()}>
    <ul ref={box} id={list.listId} role="listbox" aria-label="Symbols" aria-multiselectable={multiple || undefined} tabIndex={-1}>
      {list.groups.map(group => (
        <Fragment key={group.fund}>
          {option(group.fund, group.name, false)}
          {group.issues.map(issue =>
            option(issue.symbol, issueName(issue), true, hasMatured(issue, today) ? "Matured" : undefined))}
        </Fragment>
      ))}
    </ul>
    {!list.groups.length && <p role="status">No symbol matches “{list.query.trim()}”</p>}
  </div>
}

export function SymbolFinder({ groups, value, onChange }: {
  groups: SymbolGroup[]
  value: string
  onChange: (symbol: string) => void
}) {
  const [open, setOpen] = useState(false)
  const [text, setText] = useState<string | null>(null) // Null shows the chosen symbol.
  const input = useRef<HTMLInputElement>(null)
  const list = useSymbolList(groups, text ?? "", text === null ? value : "")

  const close = () => {
    setOpen(false)
    setText(null)
  }
  const pick = (symbol: string) => {
    onChange(symbol)
    close()
    // On a phone, put the on-screen keyboard away so the news is visible.
    if (window.matchMedia?.("(pointer: coarse)").matches) input.current?.blur()
    else input.current?.focus()
  }
  const onKeyDown = (event: KeyboardEvent) => {
    if (!open && event.key in STEPS) {
      event.preventDefault()
      setOpen(true)
    } else if (list.move(event)) {
      return
    } else if (event.key === "Enter") {
      event.preventDefault()
      if (!open) setOpen(true)
      else if (list.active) pick(list.active)
      else if (text === "") pick("")
    } else if (event.key === "Escape" && open) {
      event.preventDefault()
      close()
    }
  }

  return (
    <div className="symbol-finder" data-open={open} onBlur={event => {
      if (!event.currentTarget.contains(event.relatedTarget)) close()
    }}>
      <input ref={input} {...list.inputProps} aria-label="Filter by symbol" aria-expanded={open}
        aria-activedescendant={open && list.active ? list.optionId(list.active) : undefined}
        placeholder="All symbols" enterKeyHint="go" value={text ?? value}
        onClick={() => {
          if (open) return
          setOpen(true)
          input.current?.select()
        }}
        onChange={event => {
          setText(event.target.value)
          setOpen(true)
        }}
        onKeyDown={onKeyDown} />
      {value
        ? <button type="button" className="symbol-finder-clear" aria-label="Show all symbols" title="Show all symbols"
            onClick={() => pick("")}>×</button>
        : <span className="symbol-finder-arrow" aria-hidden="true" />}
      {open && <SymbolOptions list={list} isSelected={symbol => symbol === value} onPick={pick} />}
    </div>
  )
}

export function SymbolPicker({ groups, selected, onToggle }: {
  groups: SymbolGroup[]
  selected: Set<string>
  onToggle: (symbol: string) => void
}) {
  const [query, setQuery] = useState("")
  const list = useSymbolList(groups, query)
  const funds = useMemo(() => new Set(groups.map(group => group.fund)), [groups])
  return (
    <div className="symbol-picker">
      <input {...list.inputProps} className="watchlist-form-field" aria-label="Watchlist symbols" aria-expanded="true"
        aria-activedescendant={list.active ? list.optionId(list.active) : undefined}
        placeholder="Find funds or preferreds" enterKeyHint="done" value={query}
        onChange={event => setQuery(event.target.value)}
        onKeyDown={event => {
          if (list.move(event) || event.key !== "Enter") return
          event.preventDefault() // Enter adds the symbol. It must not save the watchlist.
          if (list.active) onToggle(list.active)
          event.currentTarget.select()
        }} />
      {selected.size > 0 && <div className="ticker-rack">
        {Array.from(selected, symbol => (
          <button type="button" key={symbol} className="ticker-pill" data-issue={!funds.has(symbol) || undefined}
            aria-label={`Remove ${symbol}`} title={`Remove ${symbol}`} onClick={() => onToggle(symbol)}>
            {symbol}<span aria-hidden="true">×</span>
          </button>
        ))}
      </div>}
      <SymbolOptions list={list} multiple isSelected={symbol => selected.has(symbol)} onPick={onToggle} />
    </div>
  )
}
