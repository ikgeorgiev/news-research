"use client"

import { useEffect, useRef, useState } from "react"
import { fetchSourceStatus } from "@/lib/api"
import type { SourceStatus } from "@/lib/types"
import { formatDetailedDate } from "./page-helpers"

const CHECK_INTERVAL_MS = 60_000
const TIMEOUT_MS = 10_000

function useSourceStatus() {
  const [snapshot, setSnapshot] = useState<SourceStatus | null>(null)
  const [stale, setStale] = useState(false)
  const [checked, setChecked] = useState<string | null>(null)

  useEffect(() => {
    let current: AbortController | null = null
    let timeout: number
    const check = () => {
      current?.abort()
      const request = new AbortController()
      current = request
      timeout = window.setTimeout(() => {
        request.abort()
        setStale(true)
      }, TIMEOUT_MS)
      fetchSourceStatus(request.signal).then(data => {
        if (request.signal.aborted) return
        setSnapshot(data)
        setChecked(new Date().toISOString())
        setStale(false)
      }, () => {
        if (!request.signal.aborted) setStale(true)
      }).finally(() => {
        if (current === request) window.clearTimeout(timeout)
      })
    }
    check()
    const timer = window.setInterval(check, CHECK_INTERVAL_MS)
    return () => {
      window.clearInterval(timer)
      window.clearTimeout(timeout)
      current?.abort()
    }
  }, [])

  return { snapshot, stale, checked }
}

function Coverage({ rows }: { rows: SourceStatus["coverage"] }) {
  return (
    <section className="source-coverage">
      <h3>Article coverage</h3>
      {!rows.length && <p>No article checks on hold.</p>}
      {rows.map(({ source, held, archived, forbidden, redirected }) => {
        const other = held - forbidden - redirected
        return (
          <div className="coverage-block" key={source}>
            <div className="coverage-heading">
              <strong>{source}</strong>
              <span>{held} on hold</span>
            </div>
            <p>These headlines are saved. The publisher stopped or redirected requests for the full article.</p>
            <ul className="coverage-reasons">
              {forbidden > 0 && <li><b>{forbidden}</b> access denied (403)</li>}
              {redirected > 0 && <li><b>{redirected}</b> redirects</li>}
              {other > 0 && <li><b>{other}</b> other holds</li>}
            </ul>
            <p className="coverage-counts">
              <span><b>{archived}</b> archived</span>
              <span><b>{held - archived}</b> without archived text</span>
            </p>
          </div>
        )
      })}
    </section>
  )
}

export function SourceMonitor() {
  const { snapshot, stale, checked } = useSourceStatus()
  const dialog = useRef<HTMLDialogElement>(null)
  const trigger = useRef<HTMLButtonElement>(null)
  const [open, setOpen] = useState(false)
  const issues = snapshot?.problems ?? []
  const held = snapshot?.coverage.reduce((sum, group) => sum + group.held, 0) ?? 0
  const warnings = issues.map(({ source, problem }) => source + ": " + problem)
  if (stale) warnings.push(snapshot ? "Source status may be out of date" : "Source status unavailable")
  const state = warnings.length ? "warning" : snapshot?.sources.length ? "active" : "unknown"

  useEffect(() => {
    if (!open) return
    const element = dialog.current!
    if (typeof element.showModal === "function") element.showModal()
    else element.setAttribute("open", "")
    const button = trigger.current
    return () => {
      element.close?.()
      button?.focus()
    }
  }, [open])

  return (
    <>
      <button className="source-trigger" type="button" ref={trigger} data-state={state}
        aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen(true)}>
        <span className="source-dot" aria-hidden="true" />
        Sources{" "}
        {held > 0 && <span className="hold-count">{held} held</span>}
      </button>
      {warnings.length > 0 && <span role="status" className="status-warning">{warnings.join(" • ")}</span>}
      {open && (
        <dialog ref={dialog} className="source-dialog" aria-labelledby="source-title"
          onCancel={event => { event.preventDefault(); setOpen(false) }}
          onClick={event => { if (event.target === event.currentTarget) setOpen(false) }}>
          <div className="source-dialog-body">
            <header>
              <div>
                <h2 id="source-title">Source status</h2>
                {checked && <p>Checked {formatDetailedDate(checked)}</p>}
              </div>
              <button type="button" onClick={() => setOpen(false)} aria-label="Close source status">×</button>
            </header>
            {warnings.length > 0 && <p className="source-alert">{warnings.join(" • ")}</p>}
            {snapshot ? (
              <>
                <section>
                  <h3>Live feeds</h3>
                  {!snapshot.sources.length && <p>No active workers reported.</p>}
                  {snapshot.sources.map(({ source, status, last_success_at }) => {
                    const problem = issues.find(issue => issue.source === source)
                    return (
                      <div className="source-row" key={source}>
                        <strong>{source}</strong>
                        <span className="source-state" data-state={status} data-issue={!!problem}>
                          {problem ? "Needs attention" : status.replaceAll("_", " ")}
                        </span>
                        <span className="source-last">
                          {last_success_at ? "Last success " + formatDetailedDate(last_success_at) : "Awaiting a successful poll"}
                        </span>
                      </div>
                    )
                  })}
                </section>
                <Coverage rows={snapshot.coverage} />
              </>
            ) : !stale && <p>Checking sources…</p>}
          </div>
        </dialog>
      )}
    </>
  )
}
