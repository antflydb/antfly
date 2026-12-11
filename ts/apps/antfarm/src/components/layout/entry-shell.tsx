import { Anty } from "@antfly/design-system";
import type { ReactNode } from "react";

/**
 * The plain shell around a page a person passes through before they are
 * inside the console: the product name, and the page. It has no sidebar.
 */
export function EntryShell({ children }: { children: ReactNode }) {
  return (
    <div className="af-dashboard flex min-h-screen flex-col bg-background text-foreground">
      <header className="flex h-14 shrink-0 items-center gap-2 border-b border-border px-4 sm:px-6">
        <Anty
          size={24}
          eyeStyle="original"
          float={false}
          showShadow={false}
          style={{ height: 24 }}
          aria-hidden="true"
        />
        <span className="font-sans text-sm font-semibold">Antfarm</span>
      </header>
      <main className="flex-1 px-4 pt-10 pb-6 sm:px-6">{children}</main>
    </div>
  );
}
