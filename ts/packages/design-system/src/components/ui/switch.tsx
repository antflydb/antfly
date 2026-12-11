"use client";

import { Switch as SwitchPrimitive } from "radix-ui";
import type * as React from "react";

import { TARGET_AREA } from "@/lib/target-area";
import { cn } from "@/lib/utils";

function Switch({ className, ...props }: React.ComponentProps<typeof SwitchPrimitive.Root>) {
  return (
    <SwitchPrimitive.Root
      data-slot="switch"
      className={cn(
        // SQUARE track — both dimensions in fixed pixels so density rescaling
        // (compact / comfortable) doesn't distort the thumb fit. Flex centers
        // the thumb vertically; px-[1px] gives the 1px inset on each side.
        "inline-flex items-center shrink-0 w-[38px] h-[20px] px-[1px]",
        TARGET_AREA,
        "rounded-full border-(length:--border-width) border-input bg-transparent",
        // checked: ink fill — amber is reserved for the primary action
        "data-[state=checked]:bg-foreground data-[state=checked]:border-foreground",
        // focus
        "outline-none transition-colors",
        "focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring/30",
        "disabled:cursor-not-allowed disabled:opacity-50",
        className
      )}
      {...props}
    >
      <SwitchPrimitive.Thumb
        data-slot="switch-thumb"
        className={cn(
          // square knob, fixed 14×14, horizontal translate only
          "pointer-events-none block size-[14px] rounded-full",
          // off: muted ink. on: paper-on-ink.
          "bg-muted-foreground data-[state=checked]:bg-background",
          "transition-transform data-[state=checked]:translate-x-[19px]"
        )}
      />
    </SwitchPrimitive.Root>
  );
}

export { Switch };
