"use client";

/**
 * What the console templates need from an app's router: a link component, a
 * way to change the address from code, and the current path. An app fills
 * these in once, at its root, with `ConsoleProvider`.
 *
 * Without a provider a link is a plain anchor, which loads the page it leads
 * to, and a change of address from code goes through the browser's history
 * and is followed by a `popstate` event. The templates read only the path
 * from that. A page that reads its own search parameters must read the
 * address again on `popstate`.
 */

import {
  type AnchorHTMLAttributes,
  type ComponentType,
  createContext,
  type ReactNode,
  type Ref,
  useContext,
  useMemo,
  useSyncExternalStore,
} from "react";
import { PageArrival } from "./page-arrival";

/** The props the templates pass to a link. `href` is a path inside the app. */
export interface ConsoleLinkProps extends Omit<AnchorHTMLAttributes<HTMLAnchorElement>, "href"> {
  href: string;
  ref?: Ref<HTMLAnchorElement>;
}

export interface ConsoleNavigateOptions {
  /** Replaces the current entry in the history, where the default adds one. */
  replace?: boolean;
}

export interface ConsoleRouter {
  /**
   * Renders an anchor that the app's router follows without a full page load.
   * It must pass the anchor attributes and the ref through to the anchor.
   */
  Link: ComponentType<ConsoleLinkProps>;
  /**
   * Goes to an address in the app. The templates call it for changes that
   * stay on the page (a sort order, a time range, a page number), so it must
   * keep the scroll position and leave the focus where it is.
   */
  navigate: (href: string, options?: ConsoleNavigateOptions) => void;
  /** The path of the current page, without the query string. */
  pathname: string;
}

function AnchorLink({ href, ...props }: ConsoleLinkProps): React.JSX.Element {
  return <a href={href} {...props} />;
}

function historyNavigate(href: string, options?: ConsoleNavigateOptions): void {
  if (typeof window === "undefined") return;
  if (options?.replace) window.history.replaceState(window.history.state, "", href);
  else window.history.pushState(null, "", href);
  // History changes made from code fire no event of their own.
  window.dispatchEvent(new PopStateEvent("popstate"));
}

function subscribeToHistory(listener: () => void): () => void {
  window.addEventListener("popstate", listener);
  return () => window.removeEventListener("popstate", listener);
}

/** With a provider the path is the app's, and nothing is listened to. */
function subscribeToNothing(): () => void {
  return () => {};
}

const browserPathname = (): string => window.location.pathname;
const serverPathname = (): string => "";

const ConsoleContext = createContext<ConsoleRouter | null>(null);

export interface ConsoleProviderProps extends ConsoleRouter {
  /**
   * The product's name: "Antfarm". When it is given, the browser's title
   * names the page: "Indexes · books · Antfarm".
   */
  product?: string;
  children: ReactNode;
}

/**
 * Supplies the app's router to every console template beneath it. On a move
 * to another page it moves the focus to the page's heading and announces the
 * page, as `PageArrival` says.
 */
export function ConsoleProvider({
  Link,
  navigate,
  pathname,
  product,
  children,
}: ConsoleProviderProps): React.JSX.Element {
  const value = useMemo(() => ({ Link, navigate, pathname }), [Link, navigate, pathname]);
  return (
    <ConsoleContext.Provider value={value}>
      {children}
      <PageArrival pathname={pathname} product={product} />
    </ConsoleContext.Provider>
  );
}

/** The app's router, or the browser's own when there is no provider. */
export function useConsole(): ConsoleRouter {
  const provided = useContext(ConsoleContext);
  const fallbackPathname = useSyncExternalStore(
    provided ? subscribeToNothing : subscribeToHistory,
    browserPathname,
    serverPathname
  );
  return provided ?? { Link: AnchorLink, navigate: historyNavigate, pathname: fallbackPathname };
}

/** The app's link. Every link in the templates is drawn with it. */
export function ConsoleLink(props: ConsoleLinkProps): React.JSX.Element {
  const { Link } = useConsole();
  return <Link {...props} />;
}
