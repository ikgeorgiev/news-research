import { cleanup, fireEvent, render, screen, within } from "@testing-library/react"
import { afterEach, describe, expect, it, vi } from "vitest"

import type { SymbolGroup } from "@/lib/symbol-search"
import { makeIssue } from "@/test/issue"

import { SymbolFinder, SymbolPicker } from "./symbol-finder"

afterEach(cleanup)

const groups: SymbolGroup[] = [
  { fund: "ADX", name: "Adams Diversified Equity Fund", issues: [] },
  { fund: "GAB", name: "Gabelli Equity", issues: [
    makeIssue({ symbol: "GAB-H", series: "H" }), makeIssue(), makeIssue({ symbol: "GAB-A", series: "A", maturity: "2020-01-31" }),
  ] },
  { fund: "UTF", name: "Cohen & Steers Infrastructure", issues: [] },
]

function openFinder(value = "") {
  const onChange = vi.fn()
  render(<><SymbolFinder groups={groups} value={value} onChange={onChange} /><button>Elsewhere</button></>)
  const input = screen.getByRole("combobox", { name: "Filter by symbol" })
  const press = (key: string) => fireEvent.keyDown(input, { key })
  const type = (text: string) => fireEvent.change(input, { target: { value: text } })
  const active = () => {
    const id = input.getAttribute("aria-activedescendant")
    return id && document.getElementById(id)?.querySelector(".symbol-option-code")?.textContent
  }
  fireEvent.click(input)
  return { active, input, onChange, press, type }
}

describe("symbol finder", () => {
  it("lists each fund with its preferreds under it", () => {
    const { input, onChange } = openFinder()
    expect(input).toHaveAttribute("aria-expanded", "true")
    expect(screen.getAllByRole("option").map(option => option.textContent)).toEqual([
      "ADXAdams Diversified Equity Fund", "GABGabelli Equity", "GAB-H5.00% Series H", "GAB-K5.00% Series K",
      "GAB-A5.00% Series AMatured", "UTFCohen & Steers Infrastructure",
    ])
    fireEvent.click(screen.getByRole("option", { name: /^GAB-H/ }))
    expect(onChange).toHaveBeenCalledExactlyOnceWith("GAB-H")
    expect(screen.queryByRole("listbox")).not.toBeInTheDocument()
  })

  it("starts at the current symbol and moves with the arrow keys", () => {
    const { active, onChange, press } = openFinder("GAB")
    expect(active()).toBe("GAB")
    expect(screen.getByRole("option", { selected: true })).toHaveTextContent("GABGabelli Equity")
    press("ArrowDown")
    expect(active()).toBe("GAB-H")
    press("ArrowUp")
    press("ArrowUp")
    press("ArrowUp")
    expect(active()).toBe("ADX")
    press("PageDown")
    expect(active()).toBe("UTF")
    press("Enter")
    expect(onChange).toHaveBeenCalledExactlyOnceWith("UTF")
  })

  it("picks the best match on Enter, or the option chosen with the arrow keys", () => {
    const { active, onChange, press, type } = openFinder("UTF")
    type("gab pr k")
    expect(active()).toBe("GAB-K")
    press("Enter")
    expect(onChange).toHaveBeenLastCalledWith("GAB-K")

    type("gabelli")
    press("ArrowDown")
    press("ArrowDown")
    press("Enter")
    expect(onChange).toHaveBeenLastCalledWith("GAB-K")
  })

  it("shows all symbols after the text is cleared, unless an option was chosen", () => {
    const { active, input, onChange, press, type } = openFinder("GAB")
    type("")
    expect(active()).toBeNull()
    press("Enter")
    expect(onChange).toHaveBeenLastCalledWith("")

    type("")
    press("ArrowDown")
    press("Enter")
    expect(onChange).toHaveBeenLastCalledWith("ADX")

    fireEvent.click(screen.getByRole("button", { name: "Show all symbols" }))
    expect(onChange).toHaveBeenLastCalledWith("")
    expect(input).toHaveFocus()
  })

  it("keeps the current symbol when nothing matches, on Escape and on leaving", () => {
    const { input, onChange, press, type } = openFinder("GAB")
    type("zzz")
    expect(screen.getByRole("status")).toHaveTextContent("No symbol matches “zzz”")
    press("Enter")
    expect(screen.getByRole("status")).toBeInTheDocument()
    press("Escape")
    expect(input).toHaveValue("GAB")
    expect(input).toHaveAttribute("aria-expanded", "false")

    press("ArrowDown")
    type("utf")
    fireEvent.blur(input, { relatedTarget: screen.getByRole("button", { name: "Elsewhere" }) })
    expect(input).toHaveValue("GAB")
    expect(screen.queryByRole("listbox")).not.toBeInTheDocument()
    expect(onChange).not.toHaveBeenCalled()
  })
})

it("adds and removes watchlist symbols without saving the form", () => {
  const onToggle = vi.fn()
  const onSubmit = vi.fn()
  render(<form onSubmit={onSubmit}>
    <SymbolPicker groups={groups} selected={new Set(["GAB", "GAB-K"])} onToggle={onToggle} />
  </form>)
  const input = screen.getByRole("combobox", { name: "Watchlist symbols" })
  fireEvent.change(input, { target: { value: "gab h" } })
  // fireEvent returns false when the browser's own action, saving the form here, was stopped.
  expect(fireEvent.keyDown(input, { key: "Enter" })).toBe(false)
  expect(onToggle).toHaveBeenLastCalledWith("GAB-H")

  fireEvent.change(input, { target: { value: "" } })
  const list = within(screen.getByRole("listbox"))
  expect(list.getAllByRole("option", { selected: true }).map(option => option.textContent))
    .toEqual(["GABGabelli Equity", "GAB-K5.00% Series K"])
  fireEvent.click(screen.getByRole("button", { name: "Remove GAB-K" }))
  expect(onToggle).toHaveBeenLastCalledWith("GAB-K")
  expect(onSubmit).not.toHaveBeenCalled()
})
