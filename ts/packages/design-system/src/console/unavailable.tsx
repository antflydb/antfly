"use client";

import { cloneElement, type ReactElement, useId } from "react";
import { cn } from "@/lib/utils";

export interface UnavailableProps {
  /** One line saying why the control cannot be used, or who can use it. */
  reason: string;
  /** The control. It is rendered disabled and described by the reason. */
  children: ReactElement<{ disabled?: boolean; "aria-describedby"?: string }>;
  align?: "start" | "end";
}

/**
 * A control the person may not use right now. It stays visible, disabled, with
 * the reason beside it. Controls are never hidden by role or state.
 */
export function Unavailable({
  reason,
  children,
  align = "start",
}: UnavailableProps): React.JSX.Element {
  const id = useId();
  return (
    <div className={cn("flex flex-col gap-1", align === "end" ? "items-end" : "items-start")}>
      {cloneElement(children, { disabled: true, "aria-describedby": id })}
      <p
        id={id}
        className={cn("max-w-xs text-xs text-muted-foreground", align === "end" && "text-right")}
      >
        {reason}
      </p>
    </div>
  );
}
