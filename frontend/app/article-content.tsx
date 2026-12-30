import { memo } from "react"

import type { ReaderBlock, ReaderCell, ReaderTable } from "@/lib/article-layout"

function TableRow({ cells, header }: { cells: ReaderCell[]; header?: boolean }) {
  return (
    <tr>
      {cells.map(({ text, colspan, rowspan, end, header: marked }, n) => {
        const Cell = header || marked ? "th" : "td"
        return (
          <Cell key={n} colSpan={colspan} rowSpan={rowspan} data-end={end || undefined}
            data-sign={/^[$€£]$/.test(text) ? "before" : /^(?:%|\)|[*†‡]+)$/.test(text) ? "after" : undefined}>
            {text}
          </Cell>
        )
      })}
    </tr>
  )
}

function ArticleTable({ caption, head, rows }: ReaderTable) {
  return (
    <div className="article-table">
      <table>
        {caption && <caption>{caption}</caption>}
        {head.length > 0 && <thead>{head.map((cells, n) => <TableRow key={n} cells={cells} header />)}</thead>}
        <tbody>{rows.map((cells, n) => <TableRow key={n} cells={cells} />)}</tbody>
      </table>
    </div>
  )
}

export const ArticleContent = memo(function ArticleContent({ blocks }: { blocks: ReaderBlock[] }) {
  return blocks.map((block, index) => {
    if (block.type === "table") return <ArticleTable key={index} {...block} />
    if (block.type === "list") {
      const List = block.ordered ? "ol" : "ul"
      return <List key={index}>{block.items.map((item, n) => <li key={n}>{item}</li>)}</List>
    }
    const Text = block.type === "heading" ? (`h${block.level}` as "h2" | "h3" | "h4") : "p"
    return <Text key={index}>{block.text}</Text>
  })
})
