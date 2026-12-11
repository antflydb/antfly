import {
  Input,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  toast,
} from "@antfly/design-system";
import { CreatePage, CreatePageSkeleton, FormField, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { usePutSecret, useSecrets } from "@/hooks/use-secrets";
import {
  chosenSecretProvider,
  NO_SECRET_STORE,
  SECRET_KEY_RULE,
  SECRET_PROVIDERS,
  SECRETS_PATH,
  SECRETS_READ_NOTICE,
  secretErrorMessage,
  secretIsStoredHere,
  secretKeyError,
  secretPath,
} from "@/lib/secrets";
import { SecretValueField } from "./secret-value-field";
import { useCanManageSecrets } from "./use-secret-page";

/** The choice that is not a provider: a key the person names. */
const CUSTOM = "custom";

const DESCRIPTION =
  "Store an API key or credential in this server's secret store. It is used in place of a value from the environment or an outside source for the same key.";

/** Add secret: a new value in this server's secret store. */
export function AddSecretPage() {
  const admin = useCanManageSecrets();
  const navigate = useNavigate();
  const secrets = useSecrets({ enabled: admin });
  const putSecret = usePutSecret();
  const providerId = useId();
  const keyId = useId();
  const keyHelpId = useId();

  const [searchParams] = useSearchParams();
  // Secrets offers each known provider's key, and opens this page with it chosen.
  const [provider, setProvider] = useState(() => chosenSecretProvider(searchParams));
  const [customKey, setCustomKey] = useState("");
  const [value, setValue] = useState("");
  const [showErrors, setShowErrors] = useState(false);
  const [error, setError] = useState<string | null>(null);

  if (!admin || secrets.denied) {
    return (
      <CreatePage
        title="Add secret"
        cancelHref={SECRETS_PATH}
        notice={SECRETS_READ_NOTICE}
        submit={{ label: "Add secret" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (secrets.isLoading) return <CreatePageSkeleton />;

  const key = provider === CUSTOM ? customKey.trim() : provider;
  const keyError = provider === CUSTOM ? secretKeyError(customKey) : null;
  // A value this server already stores is replaced on the secret's own settings page.
  const stored = secrets.secrets.find((secret) => secret.key === key && secretIsStoredHere(secret));
  const keyChosen = Boolean(key) && !keyError && !stored;

  const needs = !provider
    ? "Choose a provider, or a custom key."
    : keyError
      ? keyError
      : stored
        ? "This server already stores a value for this key. Replace it in the secret's settings."
        : !value
          ? "Enter the value."
          : null;

  const submit = async () => {
    setError(null);
    try {
      await putSecret.mutateAsync({ key, value });
      toast.success("Secret added");
      navigate(secretPath(key));
    } catch (cause) {
      setError(secretErrorMessage("add", cause));
    }
  };

  return (
    <CreatePage
      title="Add secret"
      description={DESCRIPTION}
      cancelHref={SECRETS_PATH}
      submit={{
        label: "Add secret",
        pending: putSecret.isPending,
        needs,
        unavailableReason: secrets.isError || secrets.writable ? undefined : NO_SECRET_STORE,
      }}
      onSubmit={() => void submit()}
      onIncomplete={() => setShowErrors(true)}
      error={error}
      loadError={
        secrets.isError
          ? {
              message: secretErrorMessage("load", secrets.error),
              onRetry: secrets.refetch,
              retrying: secrets.isFetching,
            }
          : null
      }
    >
      <Step title="Provider" description="The provider this secret is for, or a key you name.">
        <FormField label="Provider" htmlFor={providerId} className="max-w-md">
          <Select value={provider} onValueChange={setProvider}>
            <SelectTrigger id={providerId} className="w-full">
              <SelectValue placeholder="Choose a provider" />
            </SelectTrigger>
            <SelectContent>
              {SECRET_PROVIDERS.map((entry) => (
                <SelectItem key={entry.key} value={entry.key}>
                  {entry.label}
                </SelectItem>
              ))}
              <SelectItem value={CUSTOM}>A custom key</SelectItem>
            </SelectContent>
          </Select>
          {provider && provider !== CUSTOM ? (
            <p className="text-sm text-muted-foreground">
              Stored under the key <span className="font-mono">{provider}</span>.
            </p>
          ) : null}
        </FormField>
        {provider === CUSTOM ? (
          <FormField label="Key" htmlFor={keyId} className="max-w-md">
            <Input
              id={keyId}
              className="font-mono"
              autoComplete="off"
              spellCheck={false}
              value={customKey}
              onChange={(event) => setCustomKey(event.target.value)}
              onBlur={() => setShowErrors(true)}
              aria-invalid={showErrors && keyError ? true : undefined}
              aria-describedby={keyHelpId}
            />
            <p
              id={keyHelpId}
              className={
                showErrors && keyError
                  ? "text-sm text-destructive"
                  : "text-sm text-muted-foreground"
              }
            >
              {showErrors && keyError ? keyError : SECRET_KEY_RULE}
            </p>
          </FormField>
        ) : null}
        {stored ? (
          <p className="max-w-md text-sm text-muted-foreground">
            This server already stores a value for this key. Replace it in the secret's settings.
          </p>
        ) : null}
      </Step>
      <Step
        title="Value"
        description="The API key or credential. It is stored by the server and never shown again."
        inactive={!keyChosen}
      >
        <SecretValueField
          label="Value"
          value={value}
          onChange={setValue}
          error={showErrors && keyChosen && !value ? "Enter the value." : null}
        />
      </Step>
    </CreatePage>
  );
}
