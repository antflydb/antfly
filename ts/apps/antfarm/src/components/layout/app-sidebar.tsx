import {
  Anty,
  Button,
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  Switcher,
  SwitcherContent,
  SwitcherFooter,
  SwitcherItem,
  SwitcherTrigger,
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
  useSidebar,
} from "@antfly/design-system";
import { StatusLabel } from "@antfly/design-system/console";
import { ArrowLeft, PanelLeft, Plus, X } from "lucide-react";
import * as React from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";
import { SidebarUser } from "@/components/sidebar-user";
import { useDocumentCount, useTable, useTables } from "@/hooks/use-tables";
import { activeNavItem, type NavGroup, navFor, switchTablePath } from "@/lib/navigation";
import { CREATE_TABLE_PATH, TABLES_PATH } from "@/lib/routes";
import { tableStatus } from "@/lib/tables";
import { cn } from "@/lib/utils";
import { getCloudInstance } from "@/runtime-config";

function BrandMark({ size }: { size: number }) {
  return (
    <Anty
      size={size}
      eyeStyle="original"
      float={false}
      showShadow={false}
      showGlow
      style={{ height: size }}
    />
  );
}

/**
 * The name at the top of the sidebar and the control that collapses it. The
 * name is the instance's when this console was opened from Antfly Cloud.
 */
function SidebarBrand() {
  const name = getCloudInstance()?.name ?? "Antfarm";
  const { state, toggleSidebar, isMobile } = useSidebar();
  const collapsed = state === "collapsed" && !isMobile;
  const toggleLabel = isMobile ? "Close sidebar" : "Collapse sidebar";

  if (collapsed) {
    return (
      <TooltipProvider delayDuration={0}>
        <Tooltip>
          <TooltipTrigger asChild>
            <SidebarMenuButton
              size="lg"
              className="cursor-e-resize"
              aria-label="Open sidebar"
              onClick={toggleSidebar}
            >
              <div className="flex size-8 min-w-8 items-center justify-center">
                <BrandMark size={32} />
              </div>
            </SidebarMenuButton>
          </TooltipTrigger>
          <TooltipContent side="right" align="center">
            Open sidebar
          </TooltipContent>
        </Tooltip>
      </TooltipProvider>
    );
  }

  return (
    <div className="flex items-center justify-between gap-2">
      <div className="flex h-12 w-full min-w-0 items-center gap-3 p-2 text-foreground">
        <div className="flex h-8 min-w-8 items-center justify-center">
          <BrandMark size={24} />
        </div>
        <span className="truncate text-sm font-semibold leading-tight" title={name}>
          {name}
        </span>
      </div>
      <Button
        variant="ghost"
        size="icon"
        className={cn("size-7 shrink-0", isMobile ? "cursor-pointer" : "cursor-w-resize")}
        aria-label={toggleLabel}
        title={toggleLabel}
        onClick={toggleSidebar}
      >
        {isMobile ? <X className="size-4" /> : <PanelLeft className="size-4" />}
      </Button>
    </div>
  );
}

/** The way back to the instance's page in Antfly Cloud, when this console was opened from it. */
function CloudInstanceScope() {
  const instance = getCloudInstance();
  if (!instance) return null;
  return (
    <SidebarMenuItem>
      <SidebarMenuButton asChild tooltip="Back to Antfly Cloud">
        <a href={instance.url}>
          <ArrowLeft />
          <span>Back to Antfly Cloud</span>
        </a>
      </SidebarMenuButton>
    </SidebarMenuItem>
  );
}

/** The status of the table the sidebar is inside, once the table has loaded. */
function TableScopeStatus({ table }: { table: string }) {
  const { table: loaded } = useTable(table);
  const documents = useDocumentCount(loaded);
  if (!loaded) return null;
  return (
    <SidebarMenuItem className="px-4 pb-2 text-sm group-data-[collapsible=icon]:hidden">
      <StatusLabel {...tableStatus(loaded, documents)} />
    </SidebarMenuItem>
  );
}

/**
 * The top of the table sidebar: which table you are inside and its status,
 * the switcher, and the way back out.
 */
function TableScope({ table }: { table: string }) {
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const { tables } = useTables();
  const [open, setOpen] = React.useState(false);

  return (
    <>
      <SidebarMenuItem className="px-2 pb-1 group-data-[collapsible=icon]:hidden">
        <Switcher open={open} onOpenChange={setOpen}>
          <SwitcherTrigger placeholder="Select a table...">{table}</SwitcherTrigger>
          <SwitcherContent
            searchPlaceholder="Search tables..."
            emptyMessage="No table found."
            heading="Tables"
            footer={
              <SwitcherFooter onClick={() => navigate(CREATE_TABLE_PATH)}>
                <Plus className="size-4" />
                <span>Create table</span>
              </SwitcherFooter>
            }
          >
            {tables.map((other) => (
              <SwitcherItem
                key={other.name}
                value={other.name}
                selected={other.name === table}
                onSelect={(name) => navigate(switchTablePath(pathname, name))}
              >
                {other.name}
              </SwitcherItem>
            ))}
          </SwitcherContent>
        </Switcher>
      </SidebarMenuItem>
      <TableScopeStatus table={table} />
      <SidebarMenuItem>
        <SidebarMenuButton asChild tooltip="All tables">
          <Link to={TABLES_PATH}>
            <ArrowLeft />
            <span>All tables</span>
          </Link>
        </SidebarMenuButton>
      </SidebarMenuItem>
    </>
  );
}

function NavGroups({ groups, pathname }: { groups: NavGroup[]; pathname: string }) {
  const active = activeNavItem(groups, pathname);
  return (
    <>
      {groups.map((group) => (
        <SidebarGroup key={group.label}>
          <SidebarGroupLabel>{group.label}</SidebarGroupLabel>
          <SidebarGroupContent>
            <SidebarMenu>
              {group.items.map((item) => {
                const isActive = item.id === active?.id;
                return (
                  <SidebarMenuItem key={item.id}>
                    <SidebarMenuButton asChild isActive={isActive} tooltip={item.label}>
                      <Link to={item.href} aria-current={isActive ? "page" : undefined}>
                        <item.icon />
                        <span>{item.label}</span>
                      </Link>
                    </SidebarMenuButton>
                  </SidebarMenuItem>
                );
              })}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      ))}
    </>
  );
}

/**
 * The only navigation. It is scoped: inside a table it lists that table's
 * pages, and everywhere else the instance's.
 */
export function AppSidebar(props: React.ComponentProps<typeof Sidebar>) {
  const { pathname } = useLocation();
  const { table, groups } = navFor(pathname);

  return (
    <Sidebar collapsible="icon" {...props}>
      <SidebarHeader className="gap-0 border-r border-b-0 pb-0 group-data-[collapsible=icon]:border-r-0">
        <SidebarMenu>
          <SidebarMenuItem>
            <SidebarBrand />
          </SidebarMenuItem>
          {table !== null ? <TableScope table={table} /> : <CloudInstanceScope />}
        </SidebarMenu>
      </SidebarHeader>
      <SidebarContent className="border-r border-t-0 group-data-[collapsible=icon]:border-r-0">
        <NavGroups groups={groups} pathname={pathname} />
      </SidebarContent>
      <SidebarFooter className="border-r group-data-[collapsible=icon]:border-r-0">
        <SidebarUser />
      </SidebarFooter>
    </Sidebar>
  );
}
