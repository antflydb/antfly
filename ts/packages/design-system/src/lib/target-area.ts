/**
 * A pointer area of at least 24 by 24 pixels, centered on a control drawn
 * smaller than that (a checkbox, a radio item, a switch, a slider's thumb), so
 * it meets the least target size without changing how it looks. The area is
 * the control's own `::after`, so a press on it is a press on the control.
 */
export const TARGET_AREA =
  "relative after:absolute after:top-1/2 after:left-1/2 after:size-6 after:-translate-x-1/2 after:-translate-y-1/2 after:content-['']";
