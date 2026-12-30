import { describe, expect, it } from "vitest"
import { readableParagraphs, readableTable, readerBlocks, readSummary, ReaderCell, ReaderTable, TableBlock, tidyText } from "./article-layout"
import type { BodyBlock, BodyCell } from "./article-body"

const cell = (text: string, colspan = 1, rowspan = 1): BodyCell => ({ text, colspan, rowspan, header: false })
const table = (...rows: (string | BodyCell)[][]): TableBlock => ({
  type: "table", caption: "", rows: rows.map(row => row.map(value => typeof value === "string" ? cell(value) : value)),
})
const values = (block: TableBlock) => block.rows.flat().map(c => c.text).filter(t => t.trim())
const shown = (...blocks: BodyBlock[]) => readerBlocks(blocks)
const shownTable = (...rows: (string | BodyCell)[][]) => shown(table(...rows)).find(block => block.type === "table") as ReaderTable
const texts = (rows: ReaderCell[][]) => rows.map(row => row.map(c => c.text))
/** The columns whose cells line up on the right. */
const ends = (row: ReaderCell[]) => row.flatMap((c, n) => c.end ? [n] : [])

describe("reader layout without evidence mutation", () => {
  it("removes financial-table gutters while preserving numbers, symbols, footnotes and spanning headers", () => {
    const source = table(
      ["", cell("As of October 31, 2026", 4)],
      ["", "", "", "", ""],
      ["Investments", "$", "1,578.8", "", "78.97"],
      ["Other assets*", "", "16.8", "", "0.84"],
      [cell("* Subject to change", 5)],
    )
    const before = JSON.stringify(source)
    const result = readableTable(source)
    expect(values(result)).toEqual(values(source))
    expect(result.rows).toHaveLength(4)
    expect(result.rows[0][1].colspan).toBe(3)
    expect(result.rows[1].map(c => c.text)).toEqual(["Investments", "$", "1,578.8", "78.97"])
    expect(JSON.stringify(source)).toBe(before)
  })
  it("preserves complex row spans unchanged", () => {
    const source = table([cell("Fund", 1, 2), "Value"], [""])
    expect(readableTable(source)).toEqual(source)
  })
  it("does not remove a label occupying a column that is otherwise empty", () => {
    const source = table([cell("", 2), "Footnote"], ["Name", "1.20", ""])
    expect(values(readableTable(source))).toEqual(values(source))
  })
  it("reflows a long flat body without changing its words or decimal values", () => {
    const body = "The distribution is $0.069700 per share. ".repeat(80) + "Final note: Inc. and Ltd. retain their names."
    const paragraphs = readableParagraphs(body)
    expect(paragraphs.length).toBeGreaterThan(1)
    expect(paragraphs.join(" ")).toBe(body)
  })
  it("does not change the saved copy", () => {
    const blocks: BodyBlock[] = [
      { type: "paragraph", text: "About the Fund" }, { type: "list", ordered: false, items: ["One ( 1 )"] },
      table(["Fund", "Amount"], ["ABC", "$ 0.10"], ["* A note"]),
    ]
    const before = JSON.stringify(blocks)
    shown(...blocks)
    expect(JSON.stringify(blocks)).toBe(before)
  })
})

describe("tidy text", () => {
  it.each([
    ["Virtus Total Return Fund Inc. ( the “ Fund ” ) , a fund .", "Virtus Total Return Fund Inc. (the “Fund”), a fund."],
    ["32.9 % of $ 0.018 [ NYSE : ZTR ] ®", "32.9% of $0.018 [NYSE: ZTR]®"],
    ["Short- Term and Long- term gains", "Short-Term and Long-term gains"],
    ["about .50 per share, a year-to-date total", "about .50 per share, a year-to-date total"],
  ])("closes the gaps around links and bold words: %s", (text, tidy) => {
    expect(tidyText(text)).toBe(tidy)
  })
  it("marks an excerpt that stops in the middle", () => {
    expect(readSummary(" The fund declared per share d ")).toEqual({ text: "The fund declared per share d…", excerpt: true })
    for (const text of ["It is payable today.", "What next?", "Top holdings...", "The “Fund”", "(the “Fund”)", ""]) {
      expect(readSummary(text)).toEqual({ text, excerpt: true })
    }
    expect(readSummary(null)).toEqual({ text: "", excerpt: true })
  })
  it("leaves a summary that holds the whole article as it is", () => {
    const text = "The fund declared a distribution. ".repeat(40) + "Contact: Jane Doe 212"
    expect(readSummary(text)).toEqual({ text, excerpt: false })
  })
})

describe("titles", () => {
  const kind = (text: string) => shown({ type: "paragraph", text }, { type: "paragraph", text: "End." })[0].type
  it.each([
    "About the Fund", "About Newfleet Asset Management, LLC.", "CLOSING PRICES AS OF 10/31/26", "Forward-Looking Statements",
    "Fund Performance and Distribution Rate Information:", "Eaton Vance Enhanced Equity Income Fund (NYSE: EOI)",
  ])("shows %s as a title", text => expect(kind(text)).toBe("heading"))
  it.each([
    "The Fund is a closed-end fund.", "SOURCE The Mexico Fund, Inc.", "Media Contact: Brian Reilly", "(866) 270-7788",
    "Call 212-555-0100", "info@example.com", "www.example.com", "NEW YORK, Dec. 29, 2026 /PRNewswire/ --",
    "Past performance is no guarantee of future results", "(1) Fiscal year started December 1, 2026",
  ])("keeps %s as text", text => expect(kind(text)).toBe("paragraph"))
  it("keeps the last line as text", () => {
    expect(shown({ type: "paragraph", text: "About the Fund" })[0].type).toBe("paragraph")
  })
  it("keeps the level of a published heading", () => {
    expect(shown({ type: "heading", level: 2, text: "Results ( unaudited )" })).toEqual([{ type: "heading", level: 2, text: "Results (unaudited)" }])
  })
})

describe("tables", () => {
  it("finds the header and lines up the amounts", () => {
    const result = shownTable(
      ["Ticker", "Amount of Distribution", "Ex-Date/Record Date", "Payable Date"],
      ["ZTR", "$ 0.055", "December 14, 2026", "December 30, 2026"],
    )
    expect(texts(result.head)).toEqual([["Ticker", "Amount of Distribution", "Ex-Date/Record Date", "Payable Date"]])
    expect(texts(result.rows)).toEqual([["ZTR", "$0.055", "December 14, 2026", "December 30, 2026"]])
    expect(ends(result.head[0])).toEqual([1])
    expect(ends(result.rows[0])).toEqual([1])
  })
  it("lines up a column of only dashes with the amounts next to it, but not one of words and dashes", () => {
    const result = shownTable(["Fund", "Amount", "Change", "Type"], ["GAB", "$0.15", "–", "Common"], ["GDV", "$0.11", "–", "–"])
    expect(ends(result.head[0])).toEqual([1, 2])
    expect(ends(result.rows[1])).toEqual([1, 2])
  })
  it("keeps every header row, with spanning cells over their columns", () => {
    const result = shownTable(
      ["Distribution Estimates", cell("December 2026 (MTD)", 2), cell("Fiscal Year-to-Date (YTD) (1)", 2)],
      ["(Sources)", "Per Share Amount", "Percentage", "Per Share Amount", "Percentage"],
      ["Net Investment Income", "$0.018", "32.9%", "$0.018", "32.9%"],
      ["Return of Capital", "0.000", "–", "0.000", "–"],
    )
    expect(result.head).toHaveLength(2)
    expect(ends(result.head[0])).toEqual([1, 2])
    expect(ends(result.rows[1])).toEqual([1, 2, 3, 4])
  })
  it.each([
    ["$837.8M"], ["23.1x"], ["$0.0058 (1%)"], ["$0.0559 1"], ["($0.68)"], ["-12.1%"], ["1,799,090"], ["+20%"], [".50"], ["$0.05539 (2)"], ["43.23%*"],
  ])("knows %s is an amount", amount => {
    expect(ends(shownTable(["Average", amount], ["Weighted", amount]).rows[0])).toEqual([1])
  })
  it.each([
    [["Record Date", "December 21, 2026"], ["Payable Date", "December 31, 2026"]],
    [["Distribution Period:", "October - 2026"], ["Distribution Amount per share:", "$0.1338"]],
    [["Ticker", "ACP (unchanged)"], ["Reverse Split Ratio", "1-for-4"]],
    [["Reference Month", "December 2026"], ["Amount", "$0.10"]],
    [["1", "Microsoft Corp.", "4.1%"], ["2", "NVIDIA Corp.", "4.0%"]],
  ])("does not take the first line of a list for a header: %s", (...rows) => {
    expect(shownTable(...rows)).toMatchObject({ head: [], rows: rows.map(row => row.map(text => ({ text }))) })
  })
  it("reads dates over the columns as a header", () => {
    const result = shownTable(["", "October 31, 2026", "July 31, 2026"], ["Total Net Assets", "$319,884,549", "$339,074,327"])
    expect(texts(result.head)).toEqual([["", "October 31, 2026", "July 31, 2026"]])
    expect(ends(result.head[0])).toEqual([1, 2])
  })
  it("puts a title above and notes below the table", () => {
    const blocks = shown(table(
      [cell("Fund Performance", 2)], ["Fund", "Amount"], ["ABC", "$0.10"], ["(1) Fiscal year started December 1.", ""], [cell("* A note", 2)],
    ))
    expect(blocks.map(block => block.type)).toEqual(["heading", "table", "paragraph", "paragraph"])
    expect(texts((blocks[1] as ReaderTable).rows)).toEqual([["ABC", "$0.10"]])
    expect(blocks[3]).toMatchObject({ text: "* A note" })
  })
  it("shows a table of single lines as text", () => {
    expect(shown(table(["About the Fund"], ["The Fund invests in bonds."]))).toEqual([
      { type: "heading", level: 3, text: "About the Fund" }, { type: "paragraph", text: "The Fund invests in bonds." },
    ])
    expect(shown(table(["", ""]))).toEqual([])
  })
  it("marks the sections of a long table", () => {
    const { head, rows } = shownTable(
      ["Top Holdings", "Portfolio %"], ["1) Airport 5.50%, 05/01/55", "3.70%"],
      ["Sector Breakdown", "Portfolio %"], ["Revenue", ""], ["Airport", "18.51%"], ["in issued and outstanding shares", ""], ["Total", "100.00%"],
    )
    expect(texts(head)).toEqual([["Top Holdings", "Portfolio %"]])
    expect(rows.map(row => row[0].header)).toEqual([false, true, true, false, false, false])
    expect(rows[2]).toEqual([{ text: "Revenue", header: true, colspan: 2, rowspan: 1 }])
  })
  it("keeps cells that reach over several rows in place", () => {
    const { rows } = shownTable(
      ["Security", "Amount per Share", "Record Dates", "Payable Dates"],
      [cell("Common Stock", 1, 2), cell("$0.03", 1, 2), "December 21, 2026", "December 31, 2026"],
      ["January 19, 2027", "January 29, 2027"],
    )
    expect(rows.map(ends)).toEqual([[1], []])
    expect(rows[0][0].rowspan).toBe(2)
  })
})
