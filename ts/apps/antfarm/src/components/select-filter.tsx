import {
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import { useConsole } from "@antfly/design-system/console";
import { useId } from "react";

/** The value of the choice that narrows nothing. A select cannot hold an empty value. */
const EVERY = "__every__";

/**
 * A filter of a list that chooses one of a few values: a visible label and a
 * select. The choice is kept in the address, in place of the entry before it.
 */
export function SelectFilter({
  label,
  every,
  value,
  options,
  hrefFor,
}: {
  /** Names what is chosen: "Type". */
  label: string;
  /** The choice that narrows nothing: "Every type". */
  every: string;
  /** The value the address holds, or empty. */
  value: string;
  options: Array<{ value: string; label: string }>;
  /** The address of the list narrowed to a value, or to none for an empty value. */
  hrefFor: (value: string) => string;
}) {
  const id = useId();
  const { navigate } = useConsole();
  const known = options.some((option) => option.value === value);
  return (
    <div className="flex flex-col gap-1.5" data-slot="select-filter">
      <Label htmlFor={id}>{label}</Label>
      <Select
        value={known ? value : EVERY}
        onValueChange={(next) => navigate(hrefFor(next === EVERY ? "" : next), { replace: true })}
      >
        <SelectTrigger id={id} className="w-56 max-w-full">
          <SelectValue />
        </SelectTrigger>
        <SelectContent>
          <SelectItem value={EVERY}>{every}</SelectItem>
          {options.map((option) => (
            <SelectItem key={option.value} value={option.value}>
              {option.label}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </div>
  );
}
