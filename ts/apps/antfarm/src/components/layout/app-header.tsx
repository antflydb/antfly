import { Button, Separator, SidebarTrigger } from "@antfly/design-system";
import { HeaderBreadcrumb, usePageBreadcrumb } from "@antfly/design-system/console";
import { MoonIcon, SunIcon } from "@radix-ui/react-icons";
import { Monitor, Search } from "lucide-react";
import { useLocation } from "react-router-dom";
import { useCommandPalette } from "@/components/command-palette-provider";
import { useTheme } from "@/hooks/use-theme";
import { navCrumbs } from "@/lib/navigation";

/** The sidebar item, the table, the page and the object, by name. */
function Breadcrumbs() {
  const { pathname } = useLocation();
  const published = usePageBreadcrumb(pathname);
  let crumbs = navCrumbs(pathname);
  // A page that is its own sidebar item (Cluster, Runtime profile) names itself, so the item is not named twice.
  if (crumbs.length > 0 && crumbs[crumbs.length - 1]?.label === published?.[0]?.label) {
    crumbs = crumbs.slice(0, -1);
  }
  return (
    <>
      <Separator orientation="vertical" className="mx-1 hidden h-4 md:block" />
      <HeaderBreadcrumb base={crumbs} />
    </>
  );
}

/** The header: the breadcrumb, the command palette button and the theme control. */
export function AppHeader() {
  const { toggle: toggleCommandPalette } = useCommandPalette();
  const { theme, setTheme } = useTheme();

  const toggleTheme = () => {
    const next = theme === "system" ? "light" : theme === "light" ? "dark" : "system";
    setTheme(next);
  };
  const themeLabel =
    theme === "system"
      ? "Switch to light theme"
      : theme === "light"
        ? "Switch to dark theme"
        : "Switch to system theme";

  return (
    <header className="af-app-header sticky top-0 z-10 flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-4">
      <div className="flex min-w-0 items-center gap-2">
        <SidebarTrigger className="-ml-1 md:hidden" />
        <Breadcrumbs />
      </div>

      <div className="flex shrink-0 items-center gap-2">
        <Button
          variant="outline"
          size="sm"
          onClick={toggleCommandPalette}
          className="gap-2"
          aria-label="Open the command palette"
        >
          <Search className="size-4" />
          <span className="hidden md:inline">⌘K</span>
        </Button>

        <Button
          variant="ghost"
          size="icon"
          onClick={toggleTheme}
          aria-label={themeLabel}
          title={themeLabel}
        >
          {theme === "system" ? (
            <SunIcon className="size-4" />
          ) : theme === "light" ? (
            <MoonIcon className="size-4" />
          ) : (
            <Monitor className="size-4" />
          )}
        </Button>
      </div>
    </header>
  );
}
