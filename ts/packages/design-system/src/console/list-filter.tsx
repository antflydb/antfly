"use client";

import { useEffect, useId, useRef, useState } from "react";
import { Field, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { useConsole } from "./provider";

export interface ListFilterProps {
  /** Names what the text is matched against: "Key", "Username". */
  label: string;
  /** The text the address holds: `text` of `readTextFilter`. */
  value: string;
  /**
   * The address of the list narrowed to the given text, at page 1 and in the
   * same order: `sorted.hrefForFilters(filter.with(text))`.
   */
  hrefFor: (text: string) => string;
  className?: string;
}

/**
 * A text filter for the `filters` slot of `ListPage`: a visible label and a
 * field. What is typed is kept in the address, in place of the entry before
 * it, so Back leaves the list and does not step through the letters.
 */
export function ListFilter({
  label,
  value,
  hrefFor,
  className,
}: ListFilterProps): React.JSX.Element {
  const id = useId();
  const { navigate } = useConsole();
  // The field keeps what is typed, so the caret stays put while the address
  // catches up. A change of address made elsewhere (Back, a link) is taken up.
  const [text, setText] = useState(value);
  const written = useRef(value);
  useEffect(() => {
    // Text that is only spaces is not kept in the address, and is still being typed.
    const stillTyping = value === "" && written.current.trim() === "";
    if (value !== written.current && !stillTyping) {
      written.current = value;
      setText(value);
    }
  }, [value]);

  return (
    <div className={className} data-slot="list-filter">
      <Field className="w-64 max-w-full gap-1.5">
        <FieldLabel htmlFor={id}>{label}</FieldLabel>
        <Input
          id={id}
          type="search"
          autoComplete="off"
          spellCheck={false}
          value={text}
          onChange={(event) => {
            const next = event.target.value;
            setText(next);
            written.current = next;
            navigate(hrefFor(next), { replace: true });
          }}
        />
      </Field>
    </div>
  );
}
