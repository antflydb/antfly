import { AntflyClient } from "@antfly/sdk";
import type { ReactNode } from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import { isProductEnabled } from "../config/products";
import type { Permission, User } from "../contexts/auth-context";
import { AuthContext } from "../contexts/auth-context";
import { useApiConfig } from "../hooks/use-api-config";
import { isExternalAuthMode } from "../runtime-config";

interface AuthProviderProps {
  children: ReactNode;
}

export function AuthProvider({ children }: AuthProviderProps) {
  const { apiUrl } = useApiConfig();
  return (
    <EndpointAuthProvider key={apiUrl} apiUrl={apiUrl}>
      {children}
    </EndpointAuthProvider>
  );
}

function EndpointAuthProvider({ apiUrl, children }: AuthProviderProps & { apiUrl: string }) {
  const session = useRef<{ username: string; password: string } | null>(null);
  const request = useRef(0);
  useEffect(() => {
    // Remove credentials left by earlier versions.
    try {
      localStorage.removeItem("antfly_auth");
    } catch {
      /* Storage can be disabled. */
    }
  }, []);
  const [user, setUser] = useState<User | null>(null);
  const [authEnabled, setAuthEnabled] = useState<boolean | null>(null);

  // Initialize loading state - we always start as loading until we know if auth is enabled
  const [isLoading, setIsLoading] = useState(true);

  const [error, setError] = useState<string | null>(null);

  // Create SDK client instance (memoized to avoid recreating on every render)
  const createClient = useCallback(
    (username?: string, password?: string) => {
      return new AntflyClient({
        baseUrl: apiUrl,
        ...(username && password ? { auth: { username, password } } : {}),
      });
    },
    [apiUrl]
  );

  // Check if authentication is enabled
  const checkAuthEnabled = useCallback(async (): Promise<boolean> => {
    if (isExternalAuthMode()) {
      return false;
    }

    // Antfly inference has no auth - skip the check when Antfly data is not enabled.
    if (!isProductEnabled("antfly")) {
      return false;
    }

    try {
      const client = createClient();
      const status = await client.getStatus();
      return status?.auth_enabled ?? true; // Default to true if field is missing
    } catch {
      // If we can't reach the server, assume auth is enabled for safety
      return true;
    }
  }, [createClient]);

  // Fetch current user info
  const fetchCurrentUser = useCallback(
    async (username: string, password: string): Promise<User> => {
      try {
        const client = createClient(username, password);
        const data = await client.users.getCurrentUser();
        return {
          username: data?.username || username,
          permissions: (data?.permissions as Permission[]) || [],
        };
      } catch (err) {
        if (err instanceof Error && err.message.includes("401")) {
          throw new Error("Invalid credentials");
        }
        throw new Error(`Failed to fetch user info from ${apiUrl}`);
      }
    },
    [apiUrl, createClient]
  );

  // Refresh user info
  const refreshUser = useCallback(async () => {
    const pending = ++request.current;
    try {
      setIsLoading(true);
      setError(null);

      // First check if auth is enabled
      const isAuthEnabled = await checkAuthEnabled();
      if (request.current !== pending) return;
      setAuthEnabled(isAuthEnabled);

      if (!isAuthEnabled) {
        session.current = null;
        setUser(null);
        setIsLoading(false);
        return;
      }

      const credentials = session.current;
      if (!credentials) {
        setUser(null);
        setIsLoading(false);
        return;
      }

      const userData = await fetchCurrentUser(credentials.username, credentials.password);
      if (request.current === pending) setUser(userData);
    } catch (err) {
      if (request.current !== pending) return;
      setError(err instanceof Error ? err.message : "Authentication failed");
      session.current = null;
      setUser(null);
    } finally {
      if (request.current === pending) setIsLoading(false);
    }
  }, [fetchCurrentUser, checkAuthEnabled]);

  // Login
  const login = useCallback(
    async (username: string, password: string) => {
      const pending = ++request.current;
      try {
        setIsLoading(true);
        setError(null);
        const userData = await fetchCurrentUser(username, password);
        if (request.current !== pending) return;
        session.current = { username, password };
        setUser(userData);
      } catch (err) {
        if (request.current === pending)
          setError(err instanceof Error ? err.message : "Login failed");
        throw err;
      } finally {
        if (request.current === pending) setIsLoading(false);
      }
    },
    [fetchCurrentUser]
  );

  // Logout
  const logout = useCallback(() => {
    ++request.current;
    setIsLoading(false);
    session.current = null;
    setUser(null);
    setError(null);
  }, []);

  // The signed-in person changed their own password: later requests carry the new one.
  const replacePassword = useCallback((password: string) => {
    if (!session.current) return;
    session.current = { username: session.current.username, password };
    // The session is held outside React state, so the user is set again to hand it on.
    setUser((current) => (current ? { ...current } : current));
  }, []);

  // Check if user has a specific permission
  const hasPermission = useCallback(
    (resource: string, resourceType: string, permissionType: string) => {
      // When auth is disabled, grant all permissions
      if (authEnabled === false) return true;

      if (!user) return false;

      // Check for exact match or wildcard permissions
      return (user.permissions ?? []).some((perm: Permission) => {
        const resourceMatch = perm.resource === resource || perm.resource === "*";
        const typeMatch = perm.resource_type === resourceType || perm.resource_type === "*";
        const permMatch =
          perm.type === permissionType ||
          perm.type === "admin" ||
          (perm.type === "curator" && permissionType === "read");

        return resourceMatch && typeMatch && permMatch;
      });
    },
    [user, authEnabled]
  );

  // Check authentication on mount
  useEffect(() => {
    refreshUser().catch((err) => {
      setError(err instanceof Error ? err.message : "Authentication check failed");
      setIsLoading(false);
    });
  }, [refreshUser]);

  const value = {
    user,
    credentials: user ? session.current : null,
    isAuthenticated: authEnabled === false ? true : !!user, // If auth is disabled, always authenticated
    isLoading,
    error,
    login,
    logout,
    hasPermission,
    refreshUser,
    replacePassword,
    authEnabled,
  };

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}
