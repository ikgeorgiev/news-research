"use client"

import { useEffect, useState } from "react"

import { fetchSourceProblems } from "@/lib/api"
import { SourceProblem } from "@/lib/types"

const CHECK_INTERVAL_MS = 60_000

/** News sources that have stopped delivering. A failed check keeps the last answer. */
export function useSourceProblems(): SourceProblem[] {
  const [problems, setProblems] = useState<SourceProblem[]>([])

  useEffect(() => {
    const controller = new AbortController()
    const check = () => {
      fetchSourceProblems(controller.signal).then(setProblems, () => undefined)
    }
    check()
    const timer = window.setInterval(check, CHECK_INTERVAL_MS)
    return () => {
      window.clearInterval(timer)
      controller.abort()
    }
  }, [])

  return problems
}
