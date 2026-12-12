import {
  Avatar,
  AvatarFallback,
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  Skeleton,
  useSidebar,
} from "@antfly/design-system";
import { ChevronsUpDown, LogOut } from "lucide-react";
import type * as React from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";
import type { Permission } from "@/contexts/auth-context";
import { useAuth } from "@/hooks/use-auth";
import { accountNav } from "@/lib/navigation";
import { LOGIN_PATH } from "@/lib/routes";
import { cn } from "@/lib/utils";

function getInitials(name: string): string {
  return name
    .split(/[\s._-]+/)
    .map((part) => part[0] ?? "")
    .join("")
    .toUpperCase()
    .slice(0, 2);
}

/** What the signed-in person may do, in a few words, under their name. */
function accessSummary(permissions: Permission[]): string {
  if (
    permissions.some(
      (permission) =>
        permission.resource === "*" &&
        permission.resource_type === "*" &&
        permission.type === "admin"
    )
  ) {
    return "Administrator";
  }
  if (permissions.length === 0) return "No permissions";
  return permissions.length === 1 ? "1 permission" : `${permissions.length} permissions`;
}

/**
 * The account menu, in the sidebar footer: Preferences and "Sign out". With
 * sign-in off or handled outside Antfarm there is no account to sign out of,
 * and one item is not worth a menu, so the footer holds Preferences alone.
 */
export function SidebarUser(): React.JSX.Element | null {
  const { isMobile, state, setOpenMobile } = useSidebar();
  const { user, logout, authEnabled } = useAuth();
  const navigate = useNavigate();
  const { pathname } = useLocation();
  const isCollapsed = state === "collapsed";
  const items = accountNav();

  if (authEnabled === false) {
    return (
      <SidebarMenu>
        {items.map((item) => (
          <SidebarMenuItem key={item.id}>
            <SidebarMenuButton asChild isActive={pathname === item.href} tooltip={item.label}>
              <Link to={item.href} onClick={() => setOpenMobile(false)}>
                <item.icon aria-hidden="true" />
                <span>{item.label}</span>
              </Link>
            </SidebarMenuButton>
          </SidebarMenuItem>
        ))}
      </SidebarMenu>
    );
  }

  if (!user) {
    return (
      <SidebarMenu>
        <SidebarMenuItem>
          <div className="flex items-center gap-2 p-2">
            <Skeleton className="h-8 w-8 rounded-md" />
            <div className="flex-1 space-y-2">
              <Skeleton className="h-4 w-24" />
              <Skeleton className="h-3 w-32" />
            </div>
          </div>
        </SidebarMenuItem>
      </SidebarMenu>
    );
  }

  const initials = getInitials(user.username);
  const summary = accessSummary(user.permissions ?? []);

  const signOut = () => {
    logout();
    navigate(LOGIN_PATH);
  };

  const identity = (
    <>
      <Avatar className="h-8 w-8 rounded-md">
        <AvatarFallback className="rounded-md bg-primary text-primary-foreground text-xs font-bold">
          {initials}
        </AvatarFallback>
      </Avatar>
      <div className="grid flex-1 text-left text-sm leading-tight">
        <span className="truncate font-medium">{user.username}</span>
        <span className="truncate text-xs">{summary}</span>
      </div>
    </>
  );

  return (
    <SidebarMenu>
      <SidebarMenuItem>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <SidebarMenuButton
              size="lg"
              aria-label={`Account menu for ${user.username}`}
              className={cn(
                "data-[state=open]:bg-sidebar-accent data-[state=open]:text-sidebar-accent-foreground",
                isCollapsed &&
                  "group-data-[collapsible=icon]:size-8! group-data-[collapsible=icon]:p-0! relative z-50 pointer-events-auto"
              )}
            >
              {identity}
              <ChevronsUpDown
                aria-hidden="true"
                className="ml-auto size-4 opacity-50 peer-hover/menu-button:opacity-100 peer-data-[state=open]/menu-button:opacity-100 transition-opacity"
              />
            </SidebarMenuButton>
          </DropdownMenuTrigger>
          <DropdownMenuContent
            className="w-(--radix-dropdown-menu-trigger-width) min-w-56 rounded-md"
            side={isMobile ? "bottom" : "right"}
            align="end"
            sideOffset={4}
          >
            <DropdownMenuLabel className="p-0 font-normal">
              <div className="flex items-center gap-2 px-1 py-1.5 text-left text-sm">
                {identity}
              </div>
            </DropdownMenuLabel>
            <DropdownMenuSeparator />
            {items.map((item) => (
              <DropdownMenuItem key={item.id} asChild>
                <Link
                  to={item.href}
                  className="flex items-center gap-2"
                  onClick={() => setOpenMobile(false)}
                >
                  <item.icon aria-hidden="true" className="h-4 w-4" />
                  {item.label}
                </Link>
              </DropdownMenuItem>
            ))}
            <DropdownMenuItem onSelect={signOut} className="flex items-center gap-2">
              <LogOut aria-hidden="true" className="h-4 w-4" />
              Sign out
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      </SidebarMenuItem>
    </SidebarMenu>
  );
}
