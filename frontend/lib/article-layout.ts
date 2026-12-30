import type { BodyBlock, BodyCell } from "./article-body"

export type TableBlock = Extract<BodyBlock, { type: "table" }>
export type ReaderCell = BodyCell & { end?: boolean } // Lines up on the right, as amounts do.
export type ReaderTable = { type: "table"; caption: string; head: ReaderCell[][]; rows: ReaderCell[][] }
export type ReaderBlock = Exclude<BodyBlock, TableBlock> | ReaderTable

/** Remove the spaces that saving a page puts around its links and bold words. Words and digits stay as published. */
export function tidyText(text: string): string {
  return text
    .replace(/([([“])\s+/g, "$1")
    .replace(/\s+(?=[)\]”,;:!?®™]|\.(?!\d))/g, "")
    .replace(/(\d)\s+%/g, "$1%")
    .replace(/([$€£])\s+(?=\d)/g, "$1")
    .replace(/\b(Short|Long)-\s+(?=Term\b)/gi, "$1-")
}

/** Longer summaries hold the whole article. */
const EXCERPT_LENGTH = 900

/** The saved summary as it is shown. An excerpt that stops in the middle of a sentence says so. */
export function readSummary(summary: string | null): { text: string; excerpt: boolean } {
  const text = tidyText((summary ?? "").trim())
  const excerpt = text.length <= EXCERPT_LENGTH
  return { text: excerpt && /[^.…!?:;)\]”"’']$/.test(text) ? `${text}…` : text, excerpt }
}

const AMOUNT = new RegExp([
  "^(?!(?:19|20)\\d\\d$)", // A year is a label.
  "[-−–+(]{0,2}[$€£]?[-−–+(]{0,2}(?:\\d[\\d,]*(?:\\.\\d+)?|\\.\\d+)(?:%|[KMBx])?\\)?",
  "(?:\\s\\([\\d.]+%\\))?", // $0.0058 (1%)
  "(?:\\s*(?:[*†‡¹²³⁴]+|\\(\\d\\))|\\s\\d)?$", // A footnote mark
].join(""))
const MONTH = "(?:Jan|Feb|Mar|Apr|May|June?|July?|Aug|Sept?|Oct|Nov|Dec)[a-z]*\\.?"
const DATE = new RegExp(`^(?:${MONTH}\\s+\\d{1,2},?\\s+\\d{4}|\\d{1,2}[/-]\\d{1,2}[/-]\\d{2,4})[*†]*$`, "i")
const MONTH_YEAR = new RegExp(`^${MONTH}\\s+\\d{4}$`, "i")
const NO_VALUE = /^(?:[-−–—]+|n\/?a\.?|nil|none)$/i

const filled = (row: BodyCell[]) => row.filter(cell => cell.text.trim())
/** Whether a row gives values for the label in its first cell. A row without a label is part of the header. */
const hasValue = (row: BodyCell[] = []) => !!row[0]?.text
  && row.some((cell, n) => n > 0 && (AMOUNT.test(cell.text) || DATE.test(cell.text)))

/** Each cell with the columns it covers. Cells of earlier rows can reach down into a row. */
function placed(rows: BodyCell[][]) {
  const takenUntil: number[] = []
  return rows.map((row, y) => {
    let column = 0
    return row.map(cell => {
      while (takenUntil[column] > y) column++
      const start = column
      column += cell.colspan
      for (let c = start; c < column; c++) takenUntil[c] = y + cell.rowspan
      return { cell, start, end: column }
    })
  })
}

const columnsOf = ({ start, end }: { start: number; end: number }) => Array.from({ length: end - start }, (_, n) => start + n)

/** Remove only proven layout spacers. Every nonempty cell stays, in its order. */
export function readableTable(table: TableBlock): TableBlock {
  let coveredUntil = 0
  const rows = table.rows.filter((row, y) => {
    const spacer = !filled(row).length && y >= coveredUntil && row.every(cell => cell.rowspan === 1)
    for (const cell of row) coveredUntil = Math.max(coveredUntil, y + cell.rowspan)
    return !spacer
  })
  const positions = placed(rows)
  // Empty singleton columns are layout gutters, even when a spanning heading
  // runs across them. Never remove all columns supporting a nonempty heading.
  const gutters = new Set<number>()
  const occupied = new Set<number>()
  const cells = positions.flat()
  for (const { cell, start, end } of cells) {
    if (end === start + 1) (cell.text.trim() ? occupied : gutters).add(start)
  }
  for (const column of occupied) gutters.delete(column)
  for (const place of cells) {
    if (place.cell.text.trim() && columnsOf(place).every(column => gutters.has(column))) gutters.delete(place.start)
  }
  return { ...table, rows: positions.map(row => row.flatMap(place => {
    const colspan = columnsOf(place).filter(column => !gutters.has(column)).length
    return colspan ? [{ ...place.cell, colspan }] : []
  })) }
}

/** How many rows come before the first row of values. Publishers do not mark these headers. */
function headerRows(rows: BodyCell[][], columns: number): number {
  const first = rows.findIndex(row => hasValue(row) || (columns === 2 && MONTH_YEAR.test(row[1]?.text)))
  if (first < 1 || first > (columns === 2 ? 1 : 4) || /:$/.test(rows[0][0].text)) return 0
  const cutsCell = rows.slice(0, first).some((row, y) => row.some(cell => y + cell.rowspan > first))
  return cutsCell || filled(rows[first - 1]).length < 2 ? 0 : first
}

/** A saved page keeps its section titles as plain lines. Only the look of a line depends on this. */
function isTitle(line: string): boolean {
  const text = line.replace(/\s*\((?:NYSE|Nasdaq)[^()]*\)$/i, "")
  return text.length <= 80
    && /^[A-Z]/.test(text)
    && !/^SOURCE |[|@]|https?:|www\.|\d{3}\)?[-. ]\d{4}|\d{5}|:.|--$/.test(text)
    && (/^About /.test(text) || !/[.,;)]$/.test(text))
    && text.split(/\s+/).every(word => !/^[a-z]{4}/.test(word))
}

const textBlock = (text: string): ReaderBlock => isTitle(text)
  ? { type: "heading", level: 3, text }
  : { type: "paragraph", text }

function tableBlocks(source: TableBlock): ReaderBlock[] {
  const rows = [...readableTable(source).rows]
  const columns = Math.max(0, ...placed(rows).flat().map(place => place.end))
  const before: ReaderBlock[] = []
  const after: ReaderBlock[] = []
  // A row with one cell is a title above the table, a note below it, or a line across it.
  const lone = (row?: BodyCell[]) => row && filled(row).length === 1 && row.every(cell => cell.rowspan === 1)
    ? filled(row)[0] : undefined
  while (lone(rows[0]) && (rows[0][0].text || hasValue(rows[1]))) before.push(textBlock(lone(rows.shift())!.text))
  while (rows.length > 1 && lone(rows.at(-1)) && placed(rows).at(-1)![0].start === 0) {
    after.unshift({ type: "paragraph", text: lone(rows.pop())!.text })
  }
  if (!rows.length) return before

  const places = placed(rows)
  const count = headerRows(rows, columns)
  // Columns that mostly hold amounts, or nothing but dashes, line up on the right, with their headers.
  const weight = (text: string) => NO_VALUE.test(text) ? 0.01 : AMOUNT.test(text) || /^[$€£]$/.test(text) ? 1 : -1
  const amounts: number[] = []
  for (const { cell, end } of places.slice(count).flat()) {
    if (cell.text) amounts[end] = (amounts[end] ?? 0) + weight(cell.text)
  }
  // A long table can have sections. Each starts with a title line, or with the labels of the header again.
  const labels = (row?: BodyCell[]) => row?.slice(1).map(cell => cell.text).join("\n").trim()
  const headLabels = labels(rows[count - 1])
  const aligned = places.map((row, y): ReaderCell[] => {
    const line = y >= count && row[0]?.start === 0 && lone(rows[y])
    if (line && row[0].cell === line) return [{ ...line, colspan: columns, header: isTitle(line.text) }]
    const header = y >= count && !!headLabels && labels(rows[y]) === headLabels
    return row.map(({ cell, start, end }) => ({ ...cell, header: cell.header || header, end: start > 0 && amounts[end] > 0 }))
  })
  return [...before, { type: "table", caption: source.caption, head: aligned.slice(0, count), rows: aligned.slice(count) }, ...after]
}

/** The saved text as the reader shows it. Every word and value of the saved copy stays. */
export function readerBlocks(blocks: BodyBlock[]): ReaderBlock[] {
  return blocks.flatMap((block, n): ReaderBlock[] => {
    if (block.type === "list") return [{ ...block, items: block.items.map(tidyText) }]
    if (block.type === "table") {
      const rows = block.rows.map(row => row.map(cell => ({ ...cell, text: tidyText(cell.text) })))
      return tableBlocks({ ...block, caption: tidyText(block.caption), rows })
    }
    const text = tidyText(block.text)
    return [block.type === "paragraph" && n < blocks.length - 1 ? textBlock(text) : { ...block, text }]
  })
}

/** Reflow a flattened saved body without inventing headings or table values. */
export function readableParagraphs(text: string): string[] {
  return text.split(/\n\s*\n|\r?\n/).filter(Boolean).flatMap(paragraph => {
    if (paragraph.length <= EXCERPT_LENGTH) return [paragraph]
    const sentences = paragraph.split(/(?<=[.!?])\s+(?=[A-Z“])/u)
    const groups: string[] = []
    let current = ""
    for (const sentence of sentences) {
      if (current.length >= 450) { groups.push(current); current = "" }
      current += (current ? " " : "") + sentence
    }
    if (current) groups.push(current)
    return groups
  })
}
