import {
  Input,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import { FormField } from "@antfly/design-system/console";
import { useId } from "react";

/** A labelled text field of a form, with one line of help under it. */
export function TextField({
  label,
  help,
  value,
  onChange,
  numeric = false,
  suggestions,
}: {
  label: string;
  help?: string;
  value: string;
  onChange: (value: string) => void;
  numeric?: boolean;
  /** Values the field offers as it is typed in. Any other value can be typed. */
  suggestions?: string[];
}) {
  const id = useId();
  const helpId = useId();
  const listId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Input
        id={id}
        autoComplete="off"
        autoCapitalize="none"
        spellCheck={false}
        inputMode={numeric ? "numeric" : undefined}
        list={suggestions && suggestions.length > 0 ? listId : undefined}
        aria-describedby={help ? helpId : undefined}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      {suggestions && suggestions.length > 0 ? (
        <datalist id={listId}>
          {suggestions.map((suggestion) => (
            <option key={suggestion} value={suggestion} />
          ))}
        </datalist>
      ) : null}
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </FormField>
  );
}

export function ChoiceField({
  label,
  help,
  value,
  options,
  onChange,
}: {
  label: string;
  help?: string;
  value: string;
  options: ReadonlyArray<{ value: string; label: string }>;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Select value={value} onValueChange={onChange}>
        <SelectTrigger id={id} className="w-full" aria-describedby={help ? helpId : undefined}>
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          {options.map((option) => (
            <SelectItem key={option.value} value={option.value}>
              {option.label}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </FormField>
  );
}
