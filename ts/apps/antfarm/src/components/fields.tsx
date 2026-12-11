import {
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
} from "@antfly/design-system";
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
    <div className="flex min-w-0 flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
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
    </div>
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
    <div className="flex min-w-0 flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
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
    </div>
  );
}

/** A labelled field for text of several lines. */
export function TextAreaField({
  label,
  help,
  value,
  onChange,
  rows = 6,
  mono = false,
}: {
  label: string;
  help?: string;
  value: string;
  onChange: (value: string) => void;
  rows?: number;
  /** True for text that is data, such as JSON. */
  mono?: boolean;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <div className="flex min-w-0 flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Textarea
        id={id}
        rows={rows}
        spellCheck={!mono}
        className={mono ? "font-mono text-xs" : undefined}
        aria-describedby={help ? helpId : undefined}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </div>
  );
}
