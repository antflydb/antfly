"use client";

import { useId, useState } from "react";
import { Checkbox } from "@/components/ui/checkbox";
import { Field, FieldDescription, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { cn } from "@/lib/utils";

export interface HiddenValueFieldProps {
  /** Names the field: "Value", "Password". */
  label: string;
  value: string;
  onChange: (value: string) => void;
  /** The words beside the checkbox that shows the value: "Show password". */
  showLabel?: string;
  /** One line under the field: the rule the value follows. */
  help?: string;
  /** What is wrong with the value, shown under the field in place of the help. */
  error?: string | null;
  /**
   * What the browser may fill in: "current-password" on a sign-in form,
   * "new-password" where a password is set. A secret is never filled in.
   */
  autoComplete?: string;
  /** The field's name in its form, for a browser that offers to save it. */
  name?: string;
  disabled?: boolean;
  className?: string;
}

/**
 * The field a secret or a password is typed into. The value is hidden as it
 * is typed, and a labelled checkbox under the field shows it.
 */
export function HiddenValueField({
  label,
  value,
  onChange,
  showLabel = "Show value",
  help,
  error,
  autoComplete = "off",
  name,
  disabled = false,
  className,
}: HiddenValueFieldProps): React.JSX.Element {
  const id = useId();
  const showId = useId();
  const noteId = useId();
  const [shown, setShown] = useState(false);
  const note = error || help;

  return (
    <div className={cn("flex min-w-0 flex-col gap-3", className)} data-slot="hidden-value-field">
      {/* design-system: allow field-wrapper because this is HiddenValueField, a field of the design system that shows its help or its error in the one line under the input, where FormField shows both */}
      <Field className="gap-1.5">
        <FieldLabel htmlFor={id}>{label}</FieldLabel>
        <Input
          id={id}
          name={name}
          type={shown ? "text" : "password"}
          autoComplete={autoComplete}
          autoCapitalize="none"
          autoCorrect="off"
          spellCheck={false}
          value={value}
          onChange={(event) => onChange(event.target.value)}
          disabled={disabled}
          aria-invalid={error ? true : undefined}
          aria-describedby={note ? noteId : undefined}
        />
        {note ? (
          <FieldDescription id={noteId} className={cn(error && "text-destructive")}>
            {note}
          </FieldDescription>
        ) : null}
      </Field>
      <Field orientation="horizontal" className="w-fit gap-2">
        <Checkbox
          id={showId}
          checked={shown}
          onCheckedChange={(checked) => setShown(checked === true)}
          disabled={disabled}
        />
        <FieldLabel htmlFor={showId} className="font-normal">
          {showLabel}
        </FieldLabel>
      </Field>
    </div>
  );
}
