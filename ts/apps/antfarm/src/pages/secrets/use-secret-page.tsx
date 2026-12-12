import {
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  SettingsPageSkeleton,
} from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { useParams } from "react-router-dom";
import { useAuth } from "@/hooks/use-auth";
import { useSecret } from "@/hooks/use-secrets";
import { SECRETS_PATH, type Secret, secretErrorMessage } from "@/lib/secrets";

/** True for a person who may read and change this instance's secrets. */
export function useCanManageSecrets(): boolean {
  return useAuth().hasPermission("*", "*", "admin");
}

export type SecretPage =
  /** The person may not read secrets: the page shows its notice. */
  | { state: "denied"; secretKey: string }
  /** Something stands in for the page: a skeleton, an error or "not found". */
  | { state: "standing"; stand: ReactNode }
  | { state: "ready"; secret: Secret; writable: boolean };

/**
 * What the Secret page and Secret settings share: the secret named in the
 * address, and what to show while it loads, when it fails to load and when
 * there is no such secret.
 */
export function useSecretPage(kind: "detail" | "settings"): SecretPage {
  const secretKey = useParams<{ secretKey: string }>().secretKey ?? "";
  const admin = useCanManageSecrets();
  const loaded = useSecret(secretKey, { enabled: admin });

  if (!admin || loaded.denied) return { state: "denied", secretKey };
  if (loaded.isLoading) {
    return {
      state: "standing",
      stand: kind === "settings" ? <SettingsPageSkeleton /> : <DetailPageSkeleton />,
    };
  }
  if (loaded.isError) {
    return {
      state: "standing",
      stand: (
        <DetailPageError
          title="Unable to load this secret"
          message={secretErrorMessage("load", loaded.error)}
          onRetry={loaded.refetch}
          retrying={loaded.isFetching}
          back={{ label: "Back to secrets", href: SECRETS_PATH }}
        />
      ),
    };
  }
  if (!loaded.secret) {
    return {
      state: "standing",
      stand: (
        <DetailPageNotFound
          title="Secret not found"
          message="This instance has no secret with this key. It may have been deleted."
          back={{ label: "Back to secrets", href: SECRETS_PATH }}
        />
      ),
    };
  }
  return { state: "ready", secret: loaded.secret, writable: loaded.writable };
}
