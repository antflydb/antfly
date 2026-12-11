import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
  Button,
  Separator,
  SidebarTrigger,
} from "@antfly/design-system";
import { usePageBreadcrumb } from "@antfly/design-system/console";
import { MoonIcon, SunIcon } from "@radix-ui/react-icons";
import { Monitor, Rows2, Rows3, Rows4, Search } from "lucide-react";
import { Fragment } from "react";
import { Link, useLocation } from "react-router-dom";
import { useCommandPalette } from "@/components/command-palette-provider";
import { DashboardGeneratorControl } from "@/components/playground/DashboardGeneratorControl";
import { SettingsDialog } from "@/components/SettingsDialog";
import { useDensity } from "@/hooks/use-density";
import { useTheme } from "@/hooks/use-theme";
import { breadcrumbs } from "@/lib/navigation";

/** The sidebar item, the table, the page and the object, by name. */
function Breadcrumbs() {
  const { pathname } = useLocation();
  const crumbs = breadcrumbs(pathname, usePageBreadcrumb(pathname));
  if (crumbs.length === 0) return null;
  return (
    <>
      <Separator orientation="vertical" className="mx-1 hidden h-4 md:block" />
      <Breadcrumb className="min-w-0">
        <BreadcrumbList className="flex-nowrap">
          {crumbs.map((crumb, index) => {
            const isLast = index === crumbs.length - 1;
            return (
              // biome-ignore lint/suspicious/noArrayIndexKey: two crumbs can read alike, and the trail never reorders
              <Fragment key={`${index}:${crumb.href ?? "current"}`}>
                {index > 0 && <BreadcrumbSeparator className="hidden md:block" />}
                <BreadcrumbItem className={isLast ? "min-w-0" : "hidden md:inline-flex"}>
                  {isLast || !crumb.href ? (
                    <BreadcrumbPage className="truncate">{crumb.label}</BreadcrumbPage>
                  ) : (
                    <BreadcrumbLink asChild>
                      <Link to={crumb.href}>{crumb.label}</Link>
                    </BreadcrumbLink>
                  )}
                </BreadcrumbItem>
              </Fragment>
            );
          })}
        </BreadcrumbList>
      </Breadcrumb>
    </>
  );
}

export function AppHeader() {
  const { toggle: toggleCommandPalette } = useCommandPalette();
  const { density, toggleDensity } = useDensity();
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
  const densityLabel = `Density: ${density}. Change density`;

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

        <DashboardGeneratorControl />

        <SettingsDialog />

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

        <Button
          variant="ghost"
          size="icon"
          onClick={toggleDensity}
          aria-label={densityLabel}
          title={densityLabel}
        >
          {density === "compact" ? (
            <Rows4 className="size-4" />
          ) : density === "comfortable" ? (
            <Rows2 className="size-4" />
          ) : (
            <Rows3 className="size-4" />
          )}
        </Button>
      </div>
    </header>
  );
}
