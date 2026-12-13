import {
  CreatePageSkeleton,
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  ListPageSkeleton,
  SettingsPageSkeleton,
} from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { useParams } from "react-router-dom";
import { useAuth } from "@/hooks/use-auth";
import { useUser } from "@/hooks/use-users";
import {
  type Permission,
  USERS_OFF_NOTICE,
  USERS_PATH,
  USERS_READ_NOTICE,
  type User,
  userErrorMessage,
} from "@/lib/users";

/**
 * Whether this person can use the users pages, and the one sentence to show in
 * their place when not: the server keeps no users with sign-in off, and only an
 * administrator may see them.
 */
export function useUsersAccess(): { allowed: boolean; notice: string | undefined } {
  const { authEnabled, hasPermission } = useAuth();
  if (authEnabled === false) return { allowed: false, notice: USERS_OFF_NOTICE };
  if (!hasPermission("*", "*", "admin")) return { allowed: false, notice: USERS_READ_NOTICE };
  return { allowed: true, notice: undefined };
}

/** The sentence a page shows in place of its content, from what the server answered. */
export function usersNotice(
  access: { notice: string | undefined },
  loaded: { denied: boolean; off: boolean }
): string | undefined {
  if (access.notice) return access.notice;
  if (loaded.off) return USERS_OFF_NOTICE;
  if (loaded.denied) return USERS_READ_NOTICE;
  return undefined;
}

/** The username of the signed-in person, or null with sign-in off. */
export function useOwnUsername(): string | null {
  return useAuth().user?.username ?? null;
}

export type UserPage =
  /** The page shows one notice in place of its content. */
  | { state: "notice"; username: string; notice: string }
  /** Something stands in for the page: a skeleton, an error or "not found". */
  | { state: "standing"; stand: ReactNode; loading: boolean }
  | {
      state: "ready";
      user: User;
      permissions: Permission[];
      /** True on the page of the signed-in person. */
      own: boolean;
    };

/**
 * What the User page, its permissions and User settings share: the user named
 * in the address, and what to show while it loads, when it fails to load and
 * when there is no such user.
 */
export function useUserPage(kind: "detail" | "list" | "create" | "settings"): UserPage {
  const username = useParams<{ username: string }>().username ?? "";
  const access = useUsersAccess();
  const ownUsername = useOwnUsername();
  const loaded = useUser(username, { enabled: access.allowed });

  const notice = usersNotice(access, loaded);
  if (notice) return { state: "notice", username, notice };
  if (loaded.isLoading) {
    return {
      state: "standing",
      loading: true,
      stand:
        kind === "settings" ? (
          <SettingsPageSkeleton />
        ) : kind === "create" ? (
          <CreatePageSkeleton />
        ) : kind === "list" ? (
          <ListPageSkeleton />
        ) : (
          <DetailPageSkeleton />
        ),
    };
  }
  if (loaded.isError) {
    return {
      state: "standing",
      loading: false,
      stand: (
        <DetailPageError
          title="Unable to load this user"
          message={userErrorMessage("load", loaded.error)}
          onRetry={loaded.refetch}
          retrying={loaded.isFetching}
          back={{ label: "Back to users", href: USERS_PATH }}
        />
      ),
    };
  }
  if (!loaded.user) {
    return {
      state: "standing",
      loading: false,
      stand: (
        <DetailPageNotFound
          title="User not found"
          message="This instance has no user with this username. It may have been deleted."
          back={{ label: "Back to users", href: USERS_PATH }}
        />
      ),
    };
  }
  return {
    state: "ready",
    user: loaded.user,
    permissions: loaded.permissions,
    own: loaded.user.username === ownUsername,
  };
}
