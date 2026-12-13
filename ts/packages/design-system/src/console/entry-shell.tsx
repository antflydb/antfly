"use client";

import type { ReactNode } from "react";
import { Button } from "@/components/ui/button";

export interface EntryShellProps {
  /** The product's name, shown at the top: "Antfarm". */
  product: string;
  /** The product's mark, before its name. It is decoration: the name says what the product is. */
  mark?: ReactNode;
  /** The signed-in account, by the name the person knows it by, when there is one. */
  account?: string;
  /** Signs the person out. Shown as "Sign out" when there is a session to end. */
  onSignOut?: () => void;
  /** The entry page. */
  children: ReactNode;
}

/**
 * The plain shell around an entry page shown before the person is inside a
 * scope: the product name, the signed-in account and "Sign out". It has no
 * sidebar.
 */
export function EntryShell({
  product,
  mark,
  account,
  onSignOut,
  children,
}: EntryShellProps): React.JSX.Element {
  return (
    <div className="af-dashboard flex min-h-screen flex-col bg-background text-foreground">
      <header className="flex h-14 shrink-0 items-center gap-2 border-b border-border px-4 sm:px-6">
        {mark ? <span aria-hidden="true">{mark}</span> : null}
        <span className="font-sans text-sm font-semibold">{product}</span>
        {account || onSignOut ? (
          <div className="ml-auto flex min-w-0 items-center gap-3">
            {account ? (
              <span className="truncate text-sm text-muted-foreground" title={account}>
                {account}
              </span>
            ) : null}
            {onSignOut ? (
              <Button type="button" variant="ghost" size="sm" onClick={onSignOut}>
                Sign out
              </Button>
            ) : null}
          </div>
        ) : null}
      </header>
      {/* With no sidebar beside it, the entry page sits in the middle of the window. */}
      <main className="flex-1 px-4 pt-10 pb-6 sm:px-6">
        <div className="mx-auto w-full max-w-5xl">{children}</div>
      </main>
    </div>
  );
}
