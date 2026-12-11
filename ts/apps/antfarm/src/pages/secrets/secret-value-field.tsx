import { Alert, AlertDescription, Checkbox, Input, Label } from "@antfly/design-system";
import { useId, useState } from "react";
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
  const id = useId();
  const showId = useId();
  const errorId = useId();
  const [shown, setShown] = useState(false);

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
      <div className="flex flex-col gap-1.5">
        <Label htmlFor={id}>{label}</Label>
        <Input
          id={id}
          type={shown ? "text" : "password"}
          autoComplete="off"
          spellCheck={false}
          value={value}
          onChange={(event) => onChange(event.target.value)}
          aria-invalid={error ? true : undefined}
          aria-describedby={error ? errorId : undefined}
        />
        {error ? (
          <p id={errorId} className="text-sm text-destructive">
            {error}
          </p>
        ) : null}
      </div>
      <div className="flex items-center gap-2">
        <Checkbox
          id={showId}
          checked={shown}
          onCheckedChange={(checked) => setShown(checked === true)}
        />
        <Label htmlFor={showId} className="font-normal">
          Show value
        </Label>
      </div>
    </div>
  );
}
