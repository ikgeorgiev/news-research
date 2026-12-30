import type { ReactNode } from "react"

export function CheckIcon() {
  return (
    <svg
      width="16"
      height="16"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="2"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      <polyline points="20 6 9 17 4 12" />
    </svg>
  )
}

export function BellIcon({ active = false }: { active?: boolean }) {
  return (
    <svg
      width="16"
      height="16"
      viewBox="0 0 24 24"
      fill={active ? "currentColor" : "none"}
      stroke="currentColor"
      strokeWidth="2"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      <path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9" />
      <path d="M13.73 21a2 2 0 0 1-3.46 0" />
    </svg>
  )
}

function SmallIcon({ children }: { children: ReactNode }) {
  return (
    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"
      strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      {children}
    </svg>
  )
}

export const CloseIcon = () => <SmallIcon><path d="M5 5l14 14M19 5L5 19" /></SmallIcon>
export const MaximizeIcon = ({ full }: { full: boolean }) => (
  <SmallIcon>{full ? <path d="M8 8V4h12v12h-4M4 8h12v12H4z" /> : <path d="M4 4h16v16H4z" />}</SmallIcon>
)
export const BackIcon = () => <SmallIcon><path d="M15 5l-7 7 7 7" /></SmallIcon>
export const ForwardIcon = () => <SmallIcon><path d="M9 5l7 7-7 7" /></SmallIcon>
export const ExternalIcon = () => <SmallIcon><path d="M8 6h10v10M18 6L6 18" /></SmallIcon>
