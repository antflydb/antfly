import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  HiddenValueField,
  SettingsPage,
  SettingsSection,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { useAuth } from "@/hooks/use-auth";
import { useChangeUserPassword, useDeleteUser } from "@/hooks/use-users";
import { USERS_PATH, userErrorMessage, userPath } from "@/lib/users";
import { useUserPage } from "./use-user-page";

const DELETE_CONSEQUENCE =
  "The user can no longer sign in, and every permission the user has is removed. This cannot be undone.";

function UserSettings({ username, own }: { username: string; own: boolean }) {
  const navigate = useNavigate();
  const { replacePassword } = useAuth();
  const changePassword = useChangeUserPassword();
  const deleteUser = useDeleteUser();
  const [password, setPassword] = useState("");
  const [saveError, setSaveError] = useState<string | null>(null);
  const [confirmingDelete, setConfirmingDelete] = useState(false);

  const save = async () => {
    setSaveError(null);
    try {
      await changePassword.mutateAsync({ username, password });
      // The signed-in person goes on with the password they just set.
      if (own) replacePassword(password);
      setPassword("");
      toast.success("Password saved");
    } catch (cause) {
      setSaveError(userErrorMessage("password", cause));
    }
  };

  const remove = async () => {
    try {
      await deleteUser.mutateAsync(username);
      setConfirmingDelete(false);
      toast.success("User deleted");
      navigate(USERS_PATH);
    } catch (cause) {
      toast.error(userErrorMessage("delete", cause));
    }
  };

  return (
    <>
      <SettingsPage title="Settings" back={{ label: username, href: userPath(username) }}>
        <SettingsSection
          title="Password"
          description={
            own
              ? "Replace the password you sign in with. You stay signed in."
              : "Replace the password this user signs in with. The current password is never shown."
          }
          dirty={password !== ""}
          saving={changePassword.isPending}
          onSave={() => void save()}
          saveLabel="Save password"
          error={saveError}
        >
          <HiddenValueField
            className="max-w-md"
            label="New password"
            showLabel="Show password"
            autoComplete="new-password"
            name="new-password"
            value={password}
            onChange={setPassword}
          />
        </SettingsSection>
        {own ? null : (
          <Danger>
            <DangerAction
              title="Delete user"
              consequence={DELETE_CONSEQUENCE}
              action={{ label: "Delete user", onSelect: () => setConfirmingDelete(true) }}
            />
          </Danger>
        )}
      </SettingsPage>

      <ConfirmDialog
        open={confirmingDelete}
        onOpenChange={setConfirmingDelete}
        title={`Delete user ${username}?`}
        consequence={DELETE_CONSEQUENCE}
        confirmLabel="Delete user"
        onConfirm={remove}
        pending={deleteUser.isPending}
      />
    </>
  );
}

/** User settings: replacing a user's password, and deleting the user. */
export function UserSettingsPage() {
  const page = useUserPage("settings");
  if (page.state === "notice") {
    return (
      <SettingsPage
        title="Settings"
        back={{ label: page.username, href: userPath(page.username) }}
        notice={page.notice}
      />
    );
  }
  if (page.state === "standing") return page.stand;
  return <UserSettings username={page.user.username} own={page.own} />;
}
