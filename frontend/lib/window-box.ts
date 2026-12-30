export type Box = { left: number; top: number; width: number; height: number }
type Size = { width: number; height: number }

const GAP = 8
const MIN = { width: 360, height: 220 }

const between = (value: number, low: number, high: number) => Math.max(low, Math.min(value, high))

/** Keep a window whole and inside the screen. */
export function fitBox(box: Box, screen: Size): Box {
  const width = between(box.width, MIN.width, screen.width - 2 * GAP)
  const height = between(box.height, MIN.height, screen.height - 2 * GAP)
  return {
    width,
    height,
    left: between(box.left, GAP, screen.width - width - GAP),
    top: between(box.top, GAP, screen.height - height - GAP),
  }
}

/** The first place of a window: over the right side of the list, so the headlines stay in view. */
export function besideList(list: Box): Box {
  const width = between(list.width * 0.52, 420, 760)
  return { left: list.left + list.width - width - 20, top: list.top + 12, width, height: list.height - 24 }
}

/** The box after pulling an edge ("n", "se", ...), or after moving the window when no edge is given. */
export function pullBox(start: Box, edge: string, dx: number, dy: number, screen: Size): Box {
  if (!edge) return fitBox({ ...start, left: start.left + dx, top: start.top + dy }, screen)
  const right = start.left + start.width
  const bottom = start.top + start.height
  const left = edge.includes("w") ? between(start.left + dx, GAP, right - MIN.width) : start.left
  const top = edge.includes("n") ? between(start.top + dy, GAP, bottom - MIN.height) : start.top
  return {
    left,
    top,
    width: edge.includes("e") ? between(start.width + dx, MIN.width, screen.width - GAP - left) : right - left,
    height: edge.includes("s") ? between(start.height + dy, MIN.height, screen.height - GAP - top) : bottom - top,
  }
}

export function parseWindow(value: unknown): { box?: Box; full?: boolean } | null {
  const { box, full } = (value ?? {}) as { box?: Box; full?: unknown }
  const valid = box && [box.left, box.top, box.width, box.height].every(Number.isFinite)
  return { box: valid ? box : undefined, full: full === true }
}
