import type { ReactNode } from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import { isProductEnabled } from "../config/products";
import type { Permission, User } from "../contexts/auth-context";
import { AuthContext } from "../contexts/auth-context";
import { useApiConfig } from "../hooks/use-api-config";
import { readSignedInUser, serverAsksForSignIn, signInErrorMessage } from "../lib/sign-in";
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
  const { setClientAuth } = useApiConfig();
  const session = useRef<{ username: string; password: string } | null>(null);
  const request = useRef(0);
  // The session, and with it the credentials of the client every screen
  // shares. Both change in one step, so no screen asks as nobody in between.
  const setSession = useCallback(
    (next: { username: string; password: string } | null) => {
      session.current = next;
      setClientAuth(next);
    },
    [setClientAuth]
  );
  // Another address has a session of its own.
  useEffect(() => () => setClientAuth(null), [setClientAuth]);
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

  // Check if authentication is enabled
  const checkAuthEnabled = useCallback(async (): Promise<boolean> => {
    if (isExternalAuthMode()) {
      return false;
    }

    // Antfly inference has no auth - skip the check when Antfly data is not enabled.
    if (!isProductEnabled("antfly")) {
      return false;
    }

    return serverAsksForSignIn(apiUrl);
  }, [apiUrl]);

  // Fetch current user info. A refusal carries its HTTP status.
  const fetchCurrentUser = useCallback(
    async (username: string, password: string): Promise<User> => {
      const data = await readSignedInUser(apiUrl, username, password);
      return { username: data.username, permissions: data.permissions as Permission[] };
    },
    [apiUrl]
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
        setSession(null);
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
      setError(signInErrorMessage(err));
      setSession(null);
      setUser(null);
    } finally {
      if (request.current === pending) setIsLoading(false);
    }
  }, [fetchCurrentUser, checkAuthEnabled, setSession]);

  // Login
  const login = useCallback(
    async (username: string, password: string) => {
      const pending = ++request.current;
      try {
        setIsLoading(true);
        setError(null);
        const userData = await fetchCurrentUser(username, password);
        if (request.current !== pending) return;
        setSession({ username, password });
        setUser(userData);
      } catch (err) {
        if (request.current === pending) setError(signInErrorMessage(err));
        throw err;
      } finally {
        if (request.current === pending) setIsLoading(false);
      }
    },
    [fetchCurrentUser, setSession]
  );

  // Logout
  const logout = useCallback(() => {
    ++request.current;
    setIsLoading(false);
    setSession(null);
    setUser(null);
    setError(null);
  }, [setSession]);

  // The signed-in person changed their own password: later requests carry the new one.
  const replacePassword = useCallback(
    (password: string) => {
      if (!session.current) return;
      setSession({ username: session.current.username, password });
      // The session is held outside React state, so the user is set again to hand it on.
      setUser((current) => (current ? { ...current } : current));
    },
    [setSession]
  );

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
      setError(signInErrorMessage(err));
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
