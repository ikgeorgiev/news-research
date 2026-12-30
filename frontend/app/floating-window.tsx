"use client"

import { PointerEvent, ReactNode, RefObject, SyntheticEvent, useEffect, useLayoutEffect, useRef, useState } from "react"
import { createPortal } from "react-dom"

import { persistJson, readJson } from "@/lib/local-storage"
import { besideList, Box, fitBox, parseWindow, pullBox } from "@/lib/window-box"

import { CloseIcon, MaximizeIcon } from "./page-icons"

const STORAGE_KEY = "readerWindow"
const EDGES = ["n", "e", "s", "w", "ne", "se", "sw", "nw"]

const screenSize = () => ({ width: window.innerWidth, height: window.innerHeight })

function savedWindow() {
  try {
    return readJson(STORAGE_KEY, parseWindow) ?? {}
  } catch {
    return {}
  }
}

const onControl = (event: SyntheticEvent) => !!(event.target as Element).closest("button, a")

function place(element: HTMLElement, box: Box) {
  for (const [side, pixels] of Object.entries(box)) element.style.setProperty(side, `${pixels}px`)
}

/** A window over the page. Everything around it stays in use. */
export function FloatingWindow({ children, labelledBy, listRef, onClose, page, title, tools }: {
  children: ReactNode
  labelledBy: string
  listRef: RefObject<HTMLElement | null>
  onClose: () => void
  page: number // Another page starts at its top.
  title: ReactNode
  tools: ReactNode
}) {
  const frame = useRef<HTMLDivElement>(null)
  const content = useRef<HTMLDivElement>(null)
  const [full, setFull] = useState(() => savedWindow().full ?? false)

  // The position is written straight to the element, so moving the window never redraws the article or the list.
  useLayoutEffect(() => {
    const update = () => {
      const list = listRef.current?.getBoundingClientRect()
      const box = savedWindow().box ?? (list && besideList(list))
      if (box) place(frame.current!, fitBox(box, screenSize()))
    }
    update()
    window.addEventListener("resize", update)
    return () => window.removeEventListener("resize", update)
  }, [listRef])

  // The keys that scroll keep working on the page, whatever part of the window was clicked.
  const focusPage = () => content.current!.focus({ preventScroll: true })
  useEffect(focusPage, [page])

  const pull = (event: PointerEvent<HTMLElement>, edge = "") => {
    if (event.button !== 0 || full || onControl(event)) return
    const element = frame.current!
    const handle = event.currentTarget
    const { left, top, width, height } = element.getBoundingClientRect()
    const from = { x: event.clientX, y: event.clientY }
    let box: Box | undefined
    const move = (next: globalThis.PointerEvent) => {
      box = pullBox({ left, top, width, height }, edge, next.clientX - from.x, next.clientY - from.y, screenSize())
      place(element, box)
    }
    const stop = () => {
      handle.removeEventListener("pointermove", move)
      if (box) persistJson(STORAGE_KEY, { box })
    }
    handle.setPointerCapture(event.pointerId)
    handle.addEventListener("pointermove", move)
    handle.addEventListener("lostpointercapture", stop, { once: true })
  }

  const toggleFull = () => {
    setFull(!full)
    persistJson(STORAGE_KEY, { ...savedWindow(), full: !full })
  }

  return createPortal(
    <div ref={frame} className="floating-window" role="dialog" aria-labelledby={labelledBy} data-full={full || undefined}
      onMouseDown={event => {
        if (content.current!.contains(event.target as Node)) return
        event.preventDefault()
        focusPage()
      }}>
      <header className="window-head" onPointerDown={pull} onDoubleClick={event => { if (!onControl(event)) toggleFull() }}>
        <div className="window-bar">
          <div className="window-title">{title}</div>
          <button type="button" className="window-button window-size" onClick={toggleFull}
            aria-label={full ? "Restore window" : "Maximize window"} title={full ? "Restore" : "Maximize"}>
            <MaximizeIcon full={full} />
          </button>
          <button type="button" className="window-button" onClick={onClose} aria-label="Close article" title="Close (Esc)">
            <CloseIcon />
          </button>
        </div>
        <div className="window-tools">{tools}</div>
      </header>
      <div key={page} ref={content} className="window-page" tabIndex={-1}>{children}</div>
      {EDGES.map(edge => <div key={edge} className="window-edge" data-edge={edge} onPointerDown={event => pull(event, edge)} />)}
    </div>,
    document.body,
  )
}
