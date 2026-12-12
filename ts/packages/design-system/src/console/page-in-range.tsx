"use client";

import { useEffect } from "react";
import { useConsole } from "./provider";

/**
 * Rewrites the address of a list that was asked for a page it does not have,
 * so the address names the page that is shown. It renders nothing.
 */
export function PageInRange({
  outOfRange,
  href,
}: {
  outOfRange: boolean;
  /** The address of the page that is shown. */
  href: string;
}): null {
  const { navigate } = useConsole();
  useEffect(() => {
    if (outOfRange) navigate(href, { replace: true });
  }, [outOfRange, href, navigate]);
  return null;
}
