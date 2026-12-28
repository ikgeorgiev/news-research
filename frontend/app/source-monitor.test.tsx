import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import { fetchSourceStatus } from "@/lib/api"
import { SourceMonitor } from "./source-monitor"

vi.mock("@/lib/api", () => ({ fetchSourceStatus: vi.fn() }))

const fetchStatus = vi.mocked(fetchSourceStatus)
const wire = { source: "Business Wire", problem: "not answering" }
const status = {
  problems: [],
  sources: [{ source: "Business Wire", status: "running", last_success_at: "2026-12-28T15:00:00Z" }],
  coverage: [{ source: "Business Wire", held: 84, archived: 8, forbidden: 60, redirected: 24 }],
}
const advance = (ms = 60_000) => act(() => vi.advanceTimersByTimeAsync(ms))

beforeEach(() => {
  vi.useFakeTimers()
  fetchStatus.mockReset()
})
afterEach(() => {
  cleanup()
  vi.useRealTimers()
})

it("distinguishes held pages from a live source outage and restores focus", async () => {
  fetchStatus.mockResolvedValue(status)
  render(<SourceMonitor />)
  await advance(0)
  const button = screen.getByRole("button", { name: /Sources 84 held/ })
  expect(button).toHaveAttribute("data-state", "active")
  expect(screen.queryByRole("status")).not.toBeInTheDocument()
  fireEvent.click(button)
  const panel = screen.getByRole("dialog", { name: "Source status" })
  expect(panel).toHaveTextContent("Last success")
  expect(panel).toHaveTextContent("60 access denied (403)")
  expect(panel).toHaveTextContent("24 redirects")
  expect(panel).toHaveTextContent("8 archived")
  expect(panel).toHaveTextContent("76 without archived text")
  fireEvent.click(within(panel).getByRole("button", { name: /Close/ }))
  expect(button).toHaveFocus()
  expect(screen.queryByRole("dialog")).toBeNull()
})

it("reports link-only releases separately from local archives and expired checks", async () => {
  fetchStatus.mockResolvedValue({
    ...status,
    coverage: [{ ...status.coverage[0], linked: 76, expired: 24, expired_archived: 9, expired_linked: 15 }],
  })
  render(<SourceMonitor />)
  await advance(0)
  fireEvent.click(screen.getByRole("button", { name: /Sources 84 held/ }))
  const panel = screen.getByRole("dialog")
  expect(panel).toHaveTextContent("76 with another source")
  expect(panel).toHaveTextContent("24 expired")
  expect(panel).toHaveTextContent("9 archived")
  expect(panel).toHaveTextContent("15 with another source")
  expect(panel).not.toHaveTextContent("without archived text")
  expect(screen.queryByRole("status")).toBeNull()
})

it("keeps problems through a failed check and clears them on recovery", async () => {
  fetchStatus.mockResolvedValueOnce(status).mockResolvedValueOnce({ ...status, problems: [wire] })
    .mockRejectedValueOnce(new Error("offline")).mockResolvedValueOnce(status)
  const view = render(<SourceMonitor />)
  await advance(0)
  expect(screen.queryByRole("status")).toBeNull()
  await advance()
  expect(screen.getByRole("status")).toHaveTextContent("Business Wire: not answering")
  await advance()
  expect(screen.getByRole("status")).toHaveTextContent("Business Wire: not answering")
  expect(screen.getByRole("status")).toHaveTextContent("out of date")
  await advance()
  expect(screen.queryByRole("status")).toBeNull()
  view.unmount()
  await advance(120_000)
  expect(fetchStatus).toHaveBeenCalledTimes(4)
})

it("aborts stalled checks and ignores late replies", async () => {
  let reply!: (result: typeof status) => void
  fetchStatus.mockImplementationOnce(() => new Promise(resolve => { reply = resolve }))
    .mockResolvedValueOnce({ ...status, problems: [wire] })
  render(<SourceMonitor />)
  await advance(10_000)
  expect(fetchStatus.mock.calls[0][0]?.aborted).toBe(true)
  expect(screen.getByRole("status")).toHaveTextContent("unavailable")
  await advance(50_000)
  await act(async () => reply(status))
  expect(screen.getByRole("status")).toHaveTextContent("Business Wire: not answering")
})
