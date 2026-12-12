import { SidebarInset, SidebarProvider, Toaster } from "@antfly/design-system";
import { ConsoleContent, SkipToContent } from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { ConnectionStatusBanner } from "@/components/connection-status-banner";
import { AppHeader } from "@/components/layout/app-header";
import { AppSidebar } from "@/components/layout/app-sidebar";
import { useApplyDensity } from "@/hooks/use-density";
import { useTheme } from "@/hooks/use-theme";

/** The sidebar, the header and the one content column every page inside the console shares. */
export function AppShell({ children }: { children: ReactNode }) {
  const { theme } = useTheme();
  useApplyDensity();
  return (
    <SidebarProvider className="af-dashboard">
      <SkipToContent />
      <AppSidebar />
      <SidebarInset>
        <AppHeader />
        <ConnectionStatusBanner />
        <ConsoleContent className="af-app-content flex-1 px-4 pt-4 pb-6 outline-none sm:px-6">
          {children}
        </ConsoleContent>
      </SidebarInset>
      <Toaster theme={theme} />
    </SidebarProvider>
  );
}
