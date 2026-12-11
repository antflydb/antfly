import { type ConsoleLinkProps, ConsoleProvider } from "@antfly/design-system/console";
import { type ReactNode, useCallback } from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";

function RouterLink({ href, ...props }: ConsoleLinkProps) {
  return <Link to={href} {...props} />;
}

/** Gives the console templates this app's router: its link, its navigation and the current path. */
export function Console({ children }: { children: ReactNode }) {
  const go = useNavigate();
  const navigate = useCallback(
    (href: string, options?: { replace?: boolean }) =>
      go(href, { replace: options?.replace, preventScrollReset: true }),
    [go]
  );
  return (
    <ConsoleProvider
      Link={RouterLink}
      navigate={navigate}
      pathname={useLocation().pathname}
      product="Antfarm"
    >
      {children}
    </ConsoleProvider>
  );
}
