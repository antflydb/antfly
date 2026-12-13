import { useEffect, useSyncExternalStore } from "react";

/** How closely rows and controls are packed. Kept in this browser. */
export type Density = "compact" | "default" | "comfortable";

/** The densities, in the order Preferences lists them, with their names. */
export const DENSITIES: ReadonlyArray<{ value: Density; label: string }> = [
  { value: "default", label: "Default" },
  { value: "compact", label: "Compact" },
  { value: "comfortable", label: "Comfortable" },
];

const STORAGE_KEY = "antfarm-data-density";
const DEFAULT_DENSITY: Density = "default";

function readStoredDensity(): Density {
  try {
    const stored = localStorage.getItem(STORAGE_KEY);
    if (stored === "compact" || stored === "default" || stored === "comfortable") return stored;
  } catch {
    // Storage can be disabled. The default is used.
  }
  return DEFAULT_DENSITY;
}

function applyDensity(density: Density) {
  if (density === "default") {
    document.documentElement.removeAttribute("data-density");
  } else {
    document.documentElement.setAttribute("data-density", density);
  }
}

// One value for the whole app, so the page that sets it and the shell that applies it agree.
let current: Density | null = null;
const listeners = new Set<() => void>();

function getDensity(): Density {
  current ??= readStoredDensity();
  return current;
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Sets the density, applies it to the page and keeps it in this browser. */
export function setDensity(density: Density): void {
  current = density;
  try {
    localStorage.setItem(STORAGE_KEY, density);
  } catch {
    // Storage can be disabled. The density holds until the page is closed.
  }
  applyDensity(density);
  for (const listener of listeners) listener();
}

/** The density in use, and the way to change it. */
export function useDensity(): { density: Density; setDensity: (density: Density) => void } {
  const density = useSyncExternalStore(subscribe, getDensity);
  return { density, setDensity };
}

/** Applies the density this browser keeps. The app calls it once, at its root. */
export function useApplyDensity(): void {
  const { density } = useDensity();
  useEffect(() => {
    applyDensity(density);
  }, [density]);
}
