"use client";

import { Check } from "lucide-react";
import { Checkbox as CheckboxPrimitive } from "radix-ui";
import type * as React from "react";

import { TARGET_AREA } from "@/lib/target-area";
import { cn } from "@/lib/utils";

function Checkbox({ className, ...props }: React.ComponentProps<typeof CheckboxPrimitive.Root>) {
  return (
    <CheckboxPrimitive.Root
      data-slot="checkbox"
      className={cn(
        "peer shrink-0 self-start mt-0.5",
        TARGET_AREA,
        // 16px square, deliberate token-width (--border-width) border, no radius, no shadow
        "size-4 rounded-sm border-(length:--border-width) border-input bg-transparent",
        // checked state: ink fill — amber is reserved for the primary action
        "data-[state=checked]:bg-foreground data-[state=checked]:text-background data-[state=checked]:border-foreground",
        "dark:data-[state=checked]:bg-foreground",
        // focus
        "outline-none transition-[color,background-color,border-color,box-shadow]",
        "focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring/30",
        // invalid + disabled
        "aria-invalid:border-destructive aria-invalid:ring-destructive/20 dark:aria-invalid:ring-destructive/40",
        "disabled:cursor-not-allowed disabled:opacity-50",
        className
      )}
      {...props}
    >
      <CheckboxPrimitive.Indicator
        data-slot="checkbox-indicator"
        className="flex items-center justify-center text-current transition-none"
      >
        <Check className="size-3" strokeWidth={3} />
      </CheckboxPrimitive.Indicator>
    </CheckboxPrimitive.Root>
  );
}

export { Checkbox };
