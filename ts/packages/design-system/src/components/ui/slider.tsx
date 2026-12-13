"use client";

import { Slider as SliderPrimitive } from "radix-ui";
import * as React from "react";

import { TARGET_AREA } from "@/lib/target-area";
import { cn } from "@/lib/utils";

function Slider({
  className,
  defaultValue,
  value,
  min = 0,
  max = 100,
  "aria-label": ariaLabel,
  "aria-labelledby": ariaLabelledBy,
  ...props
}: React.ComponentProps<typeof SliderPrimitive.Root>) {
  const _values = React.useMemo(
    () => (Array.isArray(value) ? value : Array.isArray(defaultValue) ? defaultValue : [min, max]),
    [value, defaultValue, min, max]
  );

  return (
    <SliderPrimitive.Root
      data-slot="slider"
      defaultValue={defaultValue}
      value={value}
      min={min}
      max={max}
      aria-label={_values.length === 1 ? undefined : ariaLabel}
      aria-labelledby={_values.length === 1 ? undefined : ariaLabelledBy}
      className={cn(
        "relative flex w-full touch-none items-center select-none data-[disabled]:opacity-50 data-[orientation=vertical]:h-full data-[orientation=vertical]:min-h-44 data-[orientation=vertical]:w-auto data-[orientation=vertical]:flex-col",
        className
      )}
      {...props}
    >
      <SliderPrimitive.Track
        data-slot="slider-track"
        className={cn(
          // square rail — bg track with amber range fill
          "bg-secondary relative grow overflow-hidden rounded-full",
          "data-[orientation=horizontal]:h-[6px] data-[orientation=horizontal]:w-full",
          "data-[orientation=vertical]:h-full data-[orientation=vertical]:w-[6px]"
        )}
      >
        <SliderPrimitive.Range
          data-slot="slider-range"
          className={cn(
            "bg-primary absolute data-[orientation=horizontal]:h-full data-[orientation=vertical]:w-full"
          )}
        />
      </SliderPrimitive.Track>
      {Array.from({ length: _values.length }, (_, index) => (
        <SliderPrimitive.Thumb
          data-slot="slider-thumb"
          key={index}
          // The thumb is the control a screen reader lands on, so a slider
          // with one thumb gives it the name the slider was given.
          aria-label={_values.length === 1 ? ariaLabel : undefined}
          aria-labelledby={_values.length === 1 ? ariaLabelledBy : undefined}
          className={cn(
            // square ink-bordered handle — sits on top of the amber range,
            // bg-background gives high contrast in both light and dark modes
            "block size-[14px] shrink-0 rounded-full",
            TARGET_AREA,
            "bg-background border-(length:--border-width) border-amber-500",
            "transition-[box-shadow,border-color] outline-none",
            "hover:border-ring focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring/30",
            "disabled:pointer-events-none disabled:opacity-50"
          )}
        />
      ))}
    </SliderPrimitive.Root>
  );
}

export { Slider };
