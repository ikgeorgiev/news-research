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

function LocalTime({ iso }: { iso: string }) {
  const date = new Date(iso)
  if (Number.isNaN(date.getTime())) return <>Unknown</>
  const sameDay = date.toDateString() === new Date().toDateString()
  return (
    <time dateTime={iso} title={formatDetailedDate(iso)}>
      {!sameDay && date.toLocaleDateString() + " "}
      {date.toTimeString().slice(0, 8)}
    </time>
  )
}

function CoverageCounts({ total, archived, linked }: { total: number; archived: number; linked: number }) {
  const missing = total - archived - linked
  return (
    <p className="coverage-counts">
      <span><b>{archived}</b> archived</span>
      {linked > 0 && <span><b>{linked}</b> with another source</span>}
      {missing > 0 && <span><b>{missing}</b> without archived text or another source</span>}
    </p>
  )
}

function Coverage({ rows }: { rows: SourceStatus["coverage"] }) {
  return (
    <section className="source-coverage">
      <h3>Article coverage</h3>
      {!rows.length && <p>No held or expired article checks.</p>}
      {rows.map(({ source, held, archived, forbidden, redirected, linked = 0,
        expired = 0, expired_archived = 0, expired_linked = 0 }) => {
        const other = held - forbidden - redirected
        return (
          <div className="coverage-block" key={source}>
            <strong>{source}</strong>
            <p>These headlines are saved. Open the reader to see available sources.</p>
            {held > 0 && <>
              <div className="coverage-heading"><span>{held} on hold</span></div>
              <ul className="coverage-reasons">
                {forbidden > 0 && <li><b>{forbidden}</b> access denied (403)</li>}
                {redirected > 0 && <li><b>{redirected}</b> redirects</li>}
                {other > 0 && <li><b>{other}</b> other holds</li>}
              </ul>
              <CoverageCounts total={held} archived={archived} linked={linked} />
            </>}
            {expired > 0 && <>
              <div className="coverage-heading"><span>{expired} expired</span></div>
              <p>Automatic checks ended before the publisher page was available.</p>
              <CoverageCounts total={expired} archived={expired_archived} linked={expired_linked} />
            </>}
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
                {checked && <p>Checked <LocalTime iso={checked} /> · local time</p>}
              </div>
              <button type="button" onClick={() => setOpen(false)} aria-label="Close source status">×</button>
            </header>
            {warnings.length > 0 && <p className="source-alert">{warnings.join(" • ")}</p>}
            {snapshot ? (
              <>
                {!snapshot.sources.length ? <p>No active workers reported.</p> : (
                  <table className="source-table" aria-label="Live feeds">
                    <thead>
                      <tr><th scope="col">Live feeds</th><th scope="col">Last success</th><th scope="col">Status</th></tr>
                    </thead>
                    <tbody>
                      {snapshot.sources.map(({ source, status, last_success_at }) => {
                        const problem = issues.some(issue => issue.source === source)
                        return (
                          <tr key={source}>
                            <th scope="row">{source}</th>
                            <td>{last_success_at ? <LocalTime iso={last_success_at} /> : "Pending"}</td>
                            <td className="source-state" data-state={status} data-issue={problem}>
                              {problem ? "Needs attention" : status.replaceAll("_", " ")}
                            </td>
                          </tr>
                        )
                      })}
                    </tbody>
                  </table>
                )}
                <Coverage rows={snapshot.coverage} />
              </>
            ) : !stale && <p>Checking sources…</p>}
          </div>
        </dialog>
      )}
    </>
  )
}
