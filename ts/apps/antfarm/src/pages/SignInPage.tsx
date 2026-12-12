import { Anty, Input } from "@antfly/design-system";
import { EntryPage, EntryShell, FormField, HiddenValueField } from "@antfly/design-system/console";
import { useEffect, useId, useRef, useState } from "react";
import { Navigate, useLocation, useNavigate } from "react-router-dom";
import { getDefaultRoute } from "@/config/products";
import { useApiConfig } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import { returnAddress, SIGN_IN_HINT, SIGN_IN_NEEDS, signInErrorMessage } from "@/lib/sign-in";

/** The address a person asked for before they were sent to sign in. */
function useReturnAddress(): string {
  const state = useLocation().state as {
    from?: { pathname?: string; search?: string };
  } | null;
  return returnAddress(state?.from, getDefaultRoute());
}

/** Sign in: the way into an instance that asks for a username and a password. */
export function SignInPage() {
  const navigate = useNavigate();
  const { login, authEnabled, isAuthenticated } = useAuth();
  const { apiUrl } = useApiConfig();
  const returnTo = useReturnAddress();
  const usernameId = useId();
  const usernameRef = useRef<HTMLInputElement>(null);

  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Whether the server asks for sign-in is not known until it has answered.
  const checking = authEnabled === null;
  useEffect(() => {
    if (!checking) usernameRef.current?.focus();
  }, [checking]);

  // There is nothing to sign in to when sign-in is off, and no reason to when signed in.
  if (!pending && (authEnabled === false || isAuthenticated)) {
    return <Navigate to={returnTo} replace />;
  }

  const submit = async () => {
    if (!username.trim() || !password) {
      setError(SIGN_IN_NEEDS);
      return;
    }
    setError(null);
    setPending(true);
    try {
      await login(username.trim(), password);
      navigate(returnTo, { replace: true });
    } catch (cause) {
      setError(
        signInErrorMessage(cause, {
          apiUrl,
          proxyTarget: import.meta.env.DEV
            ? (import.meta.env.VITE_ANTFARM_API_PROXY_TARGET as string | undefined)
            : undefined,
        })
      );
      setPending(false);
    }
  };

  return (
    <EntryShell
      product="Antfarm"
      mark={
        <Anty
          size={24}
          eyeStyle="original"
          float={false}
          showShadow={false}
          // design-system: allow inline-style because Anty sizes itself with an inline height, which only an inline height overrides
          style={{ height: 24 }}
        />
      }
    >
      <EntryPage
        title="Sign in to Antfly"
        sentence="Enter the username and the password of your account on this instance."
        loading={checking}
        form={{
          fields: (
            <>
              <FormField label="Username" htmlFor={usernameId} className="max-w-sm">
                <Input
                  ref={usernameRef}
                  id={usernameId}
                  name="username"
                  autoComplete="username"
                  autoCapitalize="none"
                  spellCheck={false}
                  value={username}
                  onChange={(event) => setUsername(event.target.value)}
                />
              </FormField>
              <HiddenValueField
                className="max-w-sm"
                label="Password"
                showLabel="Show password"
                autoComplete="current-password"
                name="password"
                value={password}
                onChange={setPassword}
              />
            </>
          ),
          submit: { label: "Sign in", pending },
          onSubmit: () => void submit(),
          error,
          hint: SIGN_IN_HINT,
        }}
      />
    </EntryShell>
  );
}
