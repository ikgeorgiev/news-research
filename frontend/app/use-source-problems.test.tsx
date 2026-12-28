import { act, render, screen } from "@testing-library/react"
import { afterEach, beforeEach, expect, it, vi } from "vitest"

import { fetchSourceProblems } from "@/lib/api"

import { useSourceProblems } from "./use-source-problems"

vi.mock("@/lib/api", () => ({ fetchSourceProblems: vi.fn() }))

const mockedFetch = vi.mocked(fetchSourceProblems)
const wire = { source: "Business Wire", problem: "not answering" }

function Probe() {
  return <p>{useSourceProblems().map(({ source, problem }) => `${source}: ${problem}`).join() || "none"}</p>
}

const nextCheck = () => act(() => vi.advanceTimersByTimeAsync(60_000))

beforeEach(() => {
  vi.useFakeTimers()
  mockedFetch.mockReset()
})
afterEach(() => vi.useRealTimers())

it("shows a problem, keeps it through a failed check and clears it on recovery", async () => {
  mockedFetch
    .mockResolvedValueOnce([])
    .mockResolvedValueOnce([wire])
    .mockRejectedValueOnce(new Error("offline"))
    .mockResolvedValueOnce([])
  const view = render(<Probe />)
  await act(() => vi.advanceTimersByTimeAsync(0))
  expect(screen.getByText("none")).toBeInTheDocument()
  await nextCheck()
  expect(screen.getByText("Business Wire: not answering")).toBeInTheDocument()
  await nextCheck()
  expect(screen.getByText("Business Wire: not answering")).toBeInTheDocument()
  await nextCheck()
  expect(screen.getByText("none")).toBeInTheDocument()

  view.unmount()
  await vi.advanceTimersByTimeAsync(120_000)
  expect(mockedFetch).toHaveBeenCalledTimes(4)
})
