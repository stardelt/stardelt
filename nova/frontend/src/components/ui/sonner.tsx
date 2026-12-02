import type { CSSProperties } from "react"
import { Toaster as Sonner, type ToasterProps } from "sonner"
import { useTheme } from "@/theme"

/**
 * Sonner's toaster on our tokens (stardelt/stardelt#2614 phase 1 slice 5): the phase 0d
 * bridge paints it from `--popover` and `--border`, and the four themes map onto the two
 * Sonner knows — dark and graphite are dark, light and silver are light.
 */
const Toaster = ({ ...props }: ToasterProps) => {
  const theme = useTheme()

  return (
    <Sonner
      theme={theme === "dark" || theme === "graphite" ? "dark" : "light"}
      className="toaster group"
      style={
        {
          "--normal-bg": "var(--popover)",
          "--normal-text": "var(--popover-foreground)",
          "--normal-border": "var(--border)",
        } as CSSProperties
      }
      {...props}
    />
  )
}

export { Toaster }
