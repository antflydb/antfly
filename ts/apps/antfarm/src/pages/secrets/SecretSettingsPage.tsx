import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  DetailPageNotFound,
  SettingsPage,
  SettingsSection,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { useDeleteSecret, usePutSecret } from "@/hooks/use-secrets";
import {
  NO_SECRET_STORE,
  SECRETS_PATH,
  SECRETS_READ_NOTICE,
  type Secret,
  secretErrorMessage,
  secretIsStoredHere,
  secretPath,
} from "@/lib/secrets";
import { SecretValueField } from "./secret-value-field";
import { useSecretPage } from "./use-secret-page";

const DELETE_CONSEQUENCE =
  "The value this server stores is removed. A value from the environment or an outside source may become active again.";

function SecretSettings({ secret, writable }: { secret: Secret; writable: boolean }) {
  const navigate = useNavigate();
  const putSecret = usePutSecret();
  const deleteSecret = useDeleteSecret();
  const [value, setValue] = useState("");
  const [saveError, setSaveError] = useState<string | null>(null);
  const [confirmingDelete, setConfirmingDelete] = useState(false);

  const save = async () => {
    setSaveError(null);
    try {
      await putSecret.mutateAsync({ key: secret.key, value });
      setValue("");
      toast.success("Secret value saved");
    } catch (cause) {
      setSaveError(secretErrorMessage("save", cause));
    }
  };

  const remove = async () => {
    try {
      await deleteSecret.mutateAsync(secret.key);
      setConfirmingDelete(false);
      toast.success("Secret deleted");
      navigate(SECRETS_PATH);
    } catch (cause) {
      toast.error(secretErrorMessage("delete", cause));
    }
  };

  return (
    <>
      <SettingsPage title="Settings" back={{ label: secret.key, href: secretPath(secret.key) }}>
        <SettingsSection
          title="Value"
          description="Replace the value this server stores. The current value is never shown."
          dirty={value !== ""}
          saving={putSecret.isPending}
          onSave={() => void save()}
          saveLabel="Save value"
          error={saveError}
          unavailable={
            writable
              ? null
              : { reason: NO_SECRET_STORE, currentValues: [{ label: "Value", value: "Hidden" }] }
          }
        >
          <SecretValueField label="New value" value={value} onChange={setValue} />
        </SettingsSection>
        <Danger>
          <DangerAction
            title="Delete secret"
            consequence={DELETE_CONSEQUENCE}
            action={{
              label: "Delete secret",
              onSelect: () => setConfirmingDelete(true),
              unavailableReason: writable ? undefined : NO_SECRET_STORE,
            }}
          />
        </Danger>
      </SettingsPage>

      <ConfirmDialog
        open={confirmingDelete}
        onOpenChange={setConfirmingDelete}
        title={`Delete secret ${secret.key}?`}
        consequence={DELETE_CONSEQUENCE}
        confirmLabel="Delete secret"
        onConfirm={remove}
        pending={deleteSecret.isPending}
      />
    </>
  );
}

/** Secret settings: replacing the value of a secret this server stores, and deleting it. */
export function SecretSettingsPage() {
  const page = useSecretPage("settings");
  if (page.state === "denied") {
    return (
      <SettingsPage
        title="Settings"
        back={{ label: page.secretKey, href: secretPath(page.secretKey) }}
        notice={SECRETS_READ_NOTICE}
      />
    );
  }
  if (page.state === "standing") return page.stand;
  if (!secretIsStoredHere(page.secret)) {
    return (
      <DetailPageNotFound
        title="No settings for this secret"
        message="Only a secret this server stores has settings. This one comes from the environment or an outside source."
        back={{ label: "Back to the secret", href: secretPath(page.secret.key) }}
      />
    );
  }
  return <SecretSettings secret={page.secret} writable={page.writable} />;
}
