"use client";

/**
 * The parts a form may hold, in a create step, a settings section or a
 * workbench request: a field with its label, a repeating group of inputs, and
 * the switch that shows the form's values as JSON.
 */

import { type ReactNode, useEffect, useId, useRef } from "react";
import { Button } from "@/components/ui/button";
import { Field, FieldDescription, FieldError, FieldLabel } from "@/components/ui/field";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { cn } from "@/lib/utils";

/** What ties a control to the label, the line and the error of its field. */
export interface FormFieldControl {
  id: string;
  "aria-describedby"?: string;
  "aria-invalid"?: true;
}

export interface FormFieldProps {
  /** Names the control: "Statement", "Chunk size". */
  label: ReactNode;
  /** One line under the control saying what it takes. */
  description?: string;
  /** What is wrong with the value, in the page's own words. */
  error?: string | null;
  /**
   * The control. A function is given the `id` and the ARIA attributes to
   * spread on it. A control that has an id already is given as it is, with
   * that id in `htmlFor`.
   */
  children: ReactNode | ((control: FormFieldControl) => ReactNode);
  /** The id of a control that is given as it is. */
  htmlFor?: string;
  className?: string;
}

/**
 * One control of a form with its label over it, then the line that says what
 * it takes and what is wrong with it. It is the design system's field, at the
 * spacing the consoles use, with the label and the messages tied to the
 * control.
 */
export function FormField({
  label,
  description,
  error,
  children,
  htmlFor,
  className,
}: FormFieldProps): React.JSX.Element {
  const ownId = useId();
  const id = htmlFor ?? ownId;
  const descriptionId = `${id}-description`;
  const errorId = `${id}-error`;
  const describedBy = [description ? descriptionId : null, error ? errorId : null]
    .filter(Boolean)
    .join(" ");
  const control: FormFieldControl = {
    id,
    ...(describedBy ? { "aria-describedby": describedBy } : {}),
    ...(error ? { "aria-invalid": true as const } : {}),
  };
  return (
    // design-system: allow field-wrapper because this is FormField, the field every page uses in place of a Label beside a control
    <Field className={cn("min-w-0 gap-1.5", className)} data-invalid={error ? true : undefined}>
      <FieldLabel htmlFor={id}>{label}</FieldLabel>
      {typeof children === "function" ? children(control) : children}
      {description ? <FieldDescription id={descriptionId}>{description}</FieldDescription> : null}
      {error ? <FieldError id={errorId}>{error}</FieldError> : null}
    </Field>
  );
}

export interface RepeatingGroupProps<Item> {
  /** Names the group for assistive technology, usually the plural noun: "Fields". */
  label: string;
  /** What one item is, lower case: "field". The buttons read "Add field" and "Remove field". */
  noun: string;
  items: Item[];
  itemKey: (item: Item, index: number) => string;
  /** What tells one item from the others when read out: its name, or its place. */
  itemName?: (item: Item, index: number) => string;
  /** The inputs of one item, in a row. */
  children: (item: Item, index: number) => ReactNode;
  onAdd: () => void;
  onRemove: (index: number) => void;
  /**
   * The fewest items the group may hold. An item cannot be removed below it,
   * and the group says so where Remove is disabled.
   */
  min?: number;
  /** The most items the group may hold. */
  max?: number;
  /** One sentence shown in place of the rows when there are none. */
  empty?: string;
}

/**
 * A group of items that are each a row of inputs. "Add {noun}" follows the
 * last row and each row has its own "Remove {noun}". The group has no save of
 * its own: it is part of the form around it.
 */
export function RepeatingGroup<Item>({
  label,
  noun,
  items,
  itemKey,
  itemName = (_item, index) => `${noun} ${index + 1}`,
  children,
  onAdd,
  onRemove,
  min = 0,
  max,
  empty,
}: RepeatingGroupProps<Item>): React.JSX.Element {
  const limitId = useId();
  const minimumId = useId();
  const atMost = max !== undefined && items.length >= max;
  const atLeast = items.length <= min;
  // The minimum is said only while it is what holds the Remove buttons.
  const saysMinimum = atLeast && min > 0 && items.length > 0;
  const addLabel = `Add ${noun}`;
  const removeLabel = `Remove ${noun}`;

  // A row that is added takes the focus, and a row that is removed hands it to
  // the add button, so the keyboard is never left on something that is gone.
  // The press records the number of rows it expects. A change to any other
  // number was not made by the press, and moves nothing.
  const listRef = useRef<HTMLUListElement>(null);
  const addRef = useRef<HTMLButtonElement>(null);
  const move = useRef<{ kind: "added" | "removed"; count: number } | null>(null);
  const count = items.length;
  useEffect(() => {
    const expected = move.current;
    move.current = null;
    if (!expected || expected.count !== count) return;
    if (expected.kind === "added") {
      const rows = listRef.current?.querySelectorAll<HTMLElement>(":scope > li");
      rows?.[rows.length - 1]
        ?.querySelector<HTMLElement>("input, select, textarea, button")
        ?.focus();
    } else {
      addRef.current?.focus();
    }
  }, [count]);

  return (
    <div className="flex flex-col items-start gap-3" data-slot="repeating-group">
      {items.length > 0 ? (
        <ul ref={listRef} aria-label={label} className="flex w-full flex-col gap-3">
          {items.map((item, index) => {
            const name = itemName(item, index);
            return (
              <li key={itemKey(item, index)} className="flex flex-wrap items-end gap-3">
                <fieldset
                  aria-label={name}
                  // A row narrower than its fields and the remove button puts the button under them.
                  className="flex min-w-0 flex-[1_1_16rem] flex-wrap items-end gap-3"
                >
                  {children(item, index)}
                </fieldset>
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  // Every row carries the same words, so each button is named for its row.
                  aria-label={`${removeLabel}: ${name}`}
                  disabled={atLeast}
                  aria-describedby={saysMinimum ? minimumId : undefined}
                  onClick={() => {
                    move.current = { kind: "removed", count: count - 1 };
                    onRemove(index);
                  }}
                >
                  {removeLabel}
                </Button>
              </li>
            );
          })}
        </ul>
      ) : empty ? (
        <p className="text-sm text-muted-foreground">{empty}</p>
      ) : null}
      {saysMinimum ? (
        <p id={minimumId} className="text-xs text-muted-foreground">
          {`A group holds at least ${min}.`}
        </p>
      ) : null}
      <div className="flex flex-col items-start gap-1">
        <Button
          ref={addRef}
          type="button"
          variant="outline"
          size="sm"
          disabled={atMost}
          aria-describedby={atMost ? limitId : undefined}
          onClick={() => {
            move.current = { kind: "added", count: count + 1 };
            onAdd();
          }}
        >
          {addLabel}
        </Button>
        {atMost ? (
          <p id={limitId} className="text-xs text-muted-foreground">
            {`A group holds at most ${max}.`}
          </p>
        ) : null}
      </div>
    </div>
  );
}

export interface JsonEditableProps {
  /** Names what the JSON is, for the editor: "Schema". The editor reads "{label} as JSON". */
  label: string;
  /** True while the values are shown as JSON. */
  editing: boolean;
  /**
   * Called when the switch is used. Switching back is the page's to allow: when
   * the form cannot show the JSON, the page keeps `editing` true and sets
   * `refused`.
   */
  onEditingChange: (editing: boolean) => void;
  /** The same values as the form holds, as JSON text. */
  json: string;
  onJsonChange: (json: string) => void;
  /**
   * Why the form cannot show this JSON, as one sentence. It is shown at the
   * switch, and the editor stays. Clear it when the JSON changes.
   */
  refused?: string | null;
  /** Why the JSON cannot be used as it is, such as where it fails to parse. */
  error?: string | null;
  disabled?: boolean;
  /** The form's fields. They are shown while the values are not edited as JSON. */
  children: ReactNode;
}

/**
 * A form's fields, with the one switch that shows the same values as JSON in
 * a code editor. A form has one, and only when its values have an API
 * representation.
 */
export function JsonEditable({
  label,
  editing,
  onEditingChange,
  json,
  onJsonChange,
  refused,
  error,
  disabled = false,
  children,
}: JsonEditableProps): React.JSX.Element {
  const switchId = useId();
  const editorId = useId();
  const refusedId = useId();
  const errorId = useId();
  return (
    <div className="flex w-full min-w-0 flex-col gap-4" data-slot="json-editable">
      <div className="flex flex-col gap-1">
        <Field orientation="horizontal" className="w-fit gap-2">
          <Switch
            id={switchId}
            checked={editing}
            onCheckedChange={onEditingChange}
            disabled={disabled}
            aria-describedby={refused ? refusedId : undefined}
          />
          <FieldLabel htmlFor={switchId}>Edit as JSON</FieldLabel>
        </Field>
        {refused ? (
          <p id={refusedId} role="alert" className="max-w-2xl text-sm text-destructive">
            {refused}
          </p>
        ) : null}
      </div>
      {editing ? (
        <Field className="gap-2">
          <Textarea
            id={editorId}
            aria-label={`${label} as JSON`}
            value={json}
            onChange={(event) => onJsonChange(event.target.value)}
            disabled={disabled}
            spellCheck={false}
            autoComplete="off"
            rows={Math.min(24, Math.max(6, json.split("\n").length + 1))}
            aria-invalid={!!error}
            aria-describedby={error ? errorId : undefined}
            className="font-mono text-sm"
          />
          {error ? (
            <FieldError id={errorId} className="max-w-2xl">
              {error}
            </FieldError>
          ) : null}
        </Field>
      ) : (
        children
      )}
    </div>
  );
}
