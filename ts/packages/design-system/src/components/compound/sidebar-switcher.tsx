"use client";

import { ChevronsUpDown } from "lucide-react";
import type * as React from "react";
import { SidebarMenuButton } from "@/components/compound/sidebar";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { cn } from "@/lib/utils";

function SidebarSwitcher({ children }: { children: React.ReactNode }) {
  return <DropdownMenu>{children}</DropdownMenu>;
}

function SidebarSwitcherTrigger({
  icon,
  label,
  size = "lg",
  iconBox = size === "lg" ? "fixed" : "content",
  className,
}: {
  icon?: React.ReactNode;
  label: string;
  /**
   * The height of the trigger. "lg" is the tall row at the top of a sidebar.
   * "default" is the height of a sidebar item, for a switcher that sits among
   * items.
   */
  size?: "default" | "lg";
  /**
   * How much room the icon is given. "fixed" is a square the width of a
   * sidebar icon, so the label lines up with a collapsed rail. "content" is
   * the icon's own size, so a small mark such as a status dot sits beside the
   * label as an item's icon would. Defaults to "fixed" for "lg" and "content"
   * for "default".
   */
  iconBox?: "fixed" | "content";
  className?: string;
}) {
  return (
    <DropdownMenuTrigger asChild>
      <SidebarMenuButton
        size={size}
        data-slot="sidebar-switcher-trigger"
        className={cn(
          "data-[state=open]:bg-sidebar-accent data-[state=open]:text-sidebar-accent-foreground",
          className
        )}
      >
        {icon && (
          <div
            data-slot="sidebar-switcher-icon"
            className={cn(
              "flex items-center justify-center",
              iconBox === "fixed" ? "min-w-8 h-8" : "shrink-0"
            )}
          >
            {icon}
          </div>
        )}
        <div className="flex flex-1 items-center text-left text-sm leading-tight">
          <span className="truncate font-semibold">{label}</span>
        </div>
        <ChevronsUpDown className="ml-auto size-4 opacity-50" />
      </SidebarMenuButton>
    </DropdownMenuTrigger>
  );
}

function SidebarSwitcherContent({
  label,
  className,
  children,
}: {
  label?: string;
  className?: string;
  children: React.ReactNode;
}) {
  return (
    <DropdownMenuContent
      data-slot="sidebar-switcher-content"
      className={cn("w-[--radix-dropdown-menu-trigger-width] min-w-56 rounded-lg", className)}
      align="start"
      side="bottom"
      sideOffset={4}
    >
      {label && <DropdownMenuLabel className="mono-label px-2 py-1.5">{label}</DropdownMenuLabel>}
      {children}
    </DropdownMenuContent>
  );
}

function SidebarSwitcherItem({
  name,
  description,
  selected = false,
  onSelect,
  className,
}: {
  name: string;
  description?: string;
  selected?: boolean;
  onSelect?: () => void;
  className?: string;
}) {
  return (
    <DropdownMenuItem
      data-slot="sidebar-switcher-item"
      onClick={onSelect}
      className={cn("gap-2 p-2", selected && "bg-accent", className)}
    >
      <div className="flex flex-col">
        <span className="font-medium">{name}</span>
        {description && <span className="text-xs text-muted-foreground">{description}</span>}
      </div>
    </DropdownMenuItem>
  );
}

export { SidebarSwitcher, SidebarSwitcherContent, SidebarSwitcherItem, SidebarSwitcherTrigger };
