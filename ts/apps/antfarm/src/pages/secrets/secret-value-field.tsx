import { Alert, AlertDescription } from "@antfly/design-system";
import { HiddenValueField } from "@antfly/design-system/console";
import { sendsValueUnencrypted } from "@/lib/secrets";

/**
 * The field a secret's value is typed into, on Add secret and Secret settings.
 * The value is hidden until the person asks to see it, and a warning comes
 * first when it would cross the network in plain text.
 */
export function SecretValueField({
  label,
  value,
  onChange,
  error,
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  /** What is wrong with the value, shown under the field. */
  error?: string | null;
}) {
  return (
    <div className="flex max-w-md flex-col gap-3">
      {sendsValueUnencrypted(window.location) ? (
        <Alert>
          <AlertDescription>
            You are connected over HTTP (unencrypted). Secrets will be transmitted in plaintext. Use
            HTTPS for production deployments.
          </AlertDescription>
        </Alert>
      ) : null}
      <HiddenValueField label={label} value={value} onChange={onChange} error={error} />
    </div>
  );
}
