import { Card, CardContent, StatusCard, StatusScreen } from "@antfly/design-system";
import type { ReactNode } from "react";
import { Navigate, useLocation } from "react-router-dom";
import { LOGIN_PATH } from "@/lib/routes";
import { useAuth } from "../hooks/use-auth";

/**
 * Everything inside the console. With sign-in on, a person who has not signed
 * in is sent to Sign in, and returns to the address they asked for.
 */
export function PrivateRoute({ children }: { children: ReactNode }) {
  const { isAuthenticated, isLoading, authEnabled } = useAuth();
  const location = useLocation();

  if (isLoading) {
    return (
      <StatusScreen>
        <StatusCard>
          <Card>
            <CardContent className="py-6 text-center text-sm text-muted-foreground">
              Loading...
            </CardContent>
          </Card>
        </StatusCard>
      </StatusScreen>
    );
  }

  // If auth is disabled, allow access without authentication
  if (authEnabled === false) {
    return <>{children}</>;
  }

  if (!isAuthenticated) {
    return <Navigate to={LOGIN_PATH} state={{ from: location }} replace />;
  }

  return <>{children}</>;
}
