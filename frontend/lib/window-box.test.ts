import { expect, it } from "vitest"

import { besideList, fitBox, parseWindow, pullBox } from "./window-box"

const screen = { width: 1440, height: 900 }
const box = { left: 800, top: 130, width: 600, height: 500 }

it("starts over the right side of the list", () => {
  const list = { left: 260, top: 118, width: 1180, height: 782 }
  expect(besideList(list)).toEqual({ left: 806.4, top: 130, width: 613.6, height: 758 })
  expect(besideList({ ...list, width: 2300 }).width).toBe(760)
})

it("keeps a window whole and inside the screen", () => {
  expect(fitBox(box, screen)).toEqual(box)
  expect(fitBox({ ...box, left: 2000, top: -50 }, screen)).toEqual({ ...box, left: 832, top: 8 })
  expect(fitBox({ left: 0, top: 0, width: 5000, height: 5000 }, screen)).toEqual({ left: 8, top: 8, width: 1424, height: 884 })
  expect(fitBox({ ...box, width: 10, height: 10 }, screen)).toMatchObject({ width: 360, height: 220 })
})

it("moves without changing the size", () => {
  expect(pullBox(box, "", -100, 40, screen)).toEqual({ ...box, left: 700, top: 170 })
  expect(pullBox(box, "", 5000, 5000, screen)).toEqual({ ...box, left: 832, top: 392 })
})

it.each([
  ["e", 20, 99, { width: 620 }],
  ["s", 99, 20, { height: 520 }],
  ["w", -20, 99, { left: 780, width: 620 }],
  ["n", 99, -20, { top: 110, height: 520 }],
  ["se", 20, 30, { width: 620, height: 530 }],
  ["nw", -20, -30, { left: 780, top: 100, width: 620, height: 530 }],
  // An edge stops at the smallest size and at the side of the screen. The other side stays where it is.
  ["w", 5000, 0, { left: 1040, width: 360 }],
  ["n", 0, 5000, { top: 410, height: 220 }],
  ["e", 5000, 0, { width: 632 }],
  ["s", 0, 5000, { height: 762 }],
  ["nw", -5000, -5000, { left: 8, top: 8, width: 1392, height: 622 }],
])("pulls the %s edge by %i, %i", (edge, dx, dy, changed) => {
  expect(pullBox(box, edge, dx, dy, screen)).toEqual({ ...box, ...changed })
})

it("reads a saved window and ignores anything else", () => {
  expect(parseWindow({ box, full: true })).toEqual({ box, full: true })
  for (const value of [null, 5, "x", {}, { box: { left: 1 }, full: "yes" }, { box: { ...box, top: null } }]) {
    expect(parseWindow(value)).toEqual({ box: undefined, full: false })
  }
})
