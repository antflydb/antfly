/**
 * A console for tests: a provider whose address is kept in memory. `navigate`
 * is a spy that also moves the address, so a page under test renders again at
 * the new address the way it would under a router.
 */

import { type ReactNode, useCallback, useState } from "react";
import { vi } from "vitest";
import { type ConsoleLinkProps, type ConsoleNavigateOptions, ConsoleProvider } from "../provider";

/** Every address change the templates asked for, in order. */
export const navigate = vi.fn<(href: string, options?: ConsoleNavigateOptions) => void>();

function TestLink({ href, ...props }: ConsoleLinkProps): React.JSX.Element {
  return <a data-console-link="" href={href} {...props} />;
}

export function TestConsole({
  initial = "/",
  children,
}: {
  /** The address the page opens at, with its query. */
  initial?: string;
  /** The page, or a function that is given the current address. */
  children: ReactNode | ((address: URL) => ReactNode);
}): React.JSX.Element {
  const [href, setHref] = useState(initial);
  const address = new URL(href, "http://console.test");
  const go = useCallback((next: string, options?: ConsoleNavigateOptions) => {
    if (options === undefined) navigate(next);
    else navigate(next, options);
    setHref(next);
  }, []);
  return (
    <ConsoleProvider Link={TestLink} navigate={go} pathname={address.pathname}>
      {typeof children === "function" ? children(address) : children}
    </ConsoleProvider>
  );
}
