import {
  Checkbox,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
} from "@antfly/design-system";
import { RepeatingGroup } from "@antfly/design-system/console";
import { useId } from "react";
import {
  FILTER_TYPES,
  type FilterCondition,
  type FilterGroup,
  type FilterType,
  filterTypeHasField,
  filterTypeHasValue,
  newFilterCondition,
} from "@/lib/search-filters";

/** A label over one control of a row. */
export function RowField({
  label,
  className = "",
  children,
}: {
  label: string;
  className?: string;
  children: (id: string) => React.ReactNode;
}) {
  const id = useId();
  return (
    <div className={`flex min-w-0 flex-col gap-1.5 ${className}`}>
      <Label htmlFor={id}>{label}</Label>
      {children(id)}
    </div>
  );
}

const VALUE_LABELS: Partial<Record<FilterType, string>> = {
  match: "Text",
  match_phrase: "Phrase",
  term: "Term",
  prefix: "Prefix",
  wildcard: "Pattern",
  regexp: "Expression",
  fuzzy: "Term",
  query_string: "Query string",
};

function ConditionList({
  label,
  empty,
  items,
  onChange,
  fieldsListId,
  depth,
}: {
  label: string;
  empty?: string;
  items: FilterCondition[];
  onChange: (items: FilterCondition[]) => void;
  fieldsListId: string;
  depth: number;
}) {
  return (
    <RepeatingGroup
      label={label}
      noun="condition"
      items={items}
      itemKey={(item) => item.id}
      itemName={(_item, index) => `${label}, condition ${index + 1}`}
      empty={empty}
      onAdd={() => onChange([...items, newFilterCondition()])}
      onRemove={(index) => onChange(items.filter((_item, at) => at !== index))}
    >
      {(item, index) => (
        <ConditionFields
          condition={item}
          onChange={(next) => onChange(items.map((held, at) => (at === index ? next : held)))}
          fieldsListId={fieldsListId}
          depth={depth}
        />
      )}
    </RepeatingGroup>
  );
}

function ConditionFields({
  condition,
  onChange,
  fieldsListId,
  depth,
}: {
  condition: FilterCondition;
  onChange: (condition: FilterCondition) => void;
  fieldsListId: string;
  depth: number;
}) {
  const set = (change: Partial<FilterCondition>) => onChange({ ...condition, ...change });
  const { type } = condition;
  const inclusiveMinId = useId();
  const inclusiveMaxId = useId();
  const nested = type === "group" || type === "all_of" || type === "any_of";
  return (
    <div className="flex basis-full flex-wrap items-end gap-3 border-l border-border pl-4">
      <RowField label="Condition" className="w-44">
        {(id) => (
          <Select value={type} onValueChange={(value) => set({ type: value as FilterType })}>
            <SelectTrigger id={id} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {FILTER_TYPES.map((entry) => (
                <SelectItem key={entry.value} value={entry.value}>
                  {entry.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        )}
      </RowField>
      {filterTypeHasValue(type) ? (
        <RowField label={VALUE_LABELS[type] ?? "Value"} className="min-w-40 flex-1">
          {(id) => (
            <Input
              id={id}
              autoComplete="off"
              value={condition.value}
              onChange={(event) => set({ value: event.target.value })}
            />
          )}
        </RowField>
      ) : null}
      {type === "fuzzy" ? (
        <RowField label="Fuzziness" className="w-24">
          {(id) => (
            <Input
              id={id}
              inputMode="numeric"
              value={condition.fuzziness}
              onChange={(event) => set({ fuzziness: event.target.value })}
            />
          )}
        </RowField>
      ) : null}
      {type === "numeric_range" ? (
        <>
          <RowField label="Lowest" className="w-28">
            {(id) => (
              <Input
                id={id}
                inputMode="decimal"
                value={condition.min}
                onChange={(event) => set({ min: event.target.value })}
              />
            )}
          </RowField>
          <RowField label="Highest" className="w-28">
            {(id) => (
              <Input
                id={id}
                inputMode="decimal"
                value={condition.max}
                onChange={(event) => set({ max: event.target.value })}
              />
            )}
          </RowField>
        </>
      ) : null}
      {filterTypeHasField(type) ? (
        <RowField label="Field" className="w-44">
          {(id) => (
            <Input
              id={id}
              list={fieldsListId}
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              placeholder="Every field"
              value={condition.field}
              onChange={(event) => set({ field: event.target.value })}
            />
          )}
        </RowField>
      ) : null}
      {type === "numeric_range" ? (
        <div className="flex basis-full flex-wrap gap-x-4 gap-y-2">
          <div className="flex items-center gap-2">
            <Checkbox
              id={inclusiveMinId}
              checked={condition.inclusiveMin}
              onCheckedChange={(checked) => set({ inclusiveMin: checked === true })}
            />
            <Label htmlFor={inclusiveMinId} className="font-normal">
              Include the lowest number
            </Label>
          </div>
          <div className="flex items-center gap-2">
            <Checkbox
              id={inclusiveMaxId}
              checked={condition.inclusiveMax}
              onCheckedChange={(checked) => set({ inclusiveMax: checked === true })}
            />
            <Label htmlFor={inclusiveMaxId} className="font-normal">
              Include the highest number
            </Label>
          </div>
        </div>
      ) : null}
      {type === "json" ? (
        <RowField label="Condition as JSON" className="basis-full">
          {(id) => (
            <Textarea
              id={id}
              className="font-mono text-sm"
              spellCheck={false}
              autoComplete="off"
              rows={Math.min(12, Math.max(3, condition.json.split("\n").length))}
              value={condition.json}
              onChange={(event) => set({ json: event.target.value })}
            />
          )}
        </RowField>
      ) : null}
      {nested ? (
        <div className="flex basis-full flex-col gap-4">
          {type === "group" ? (
            <FilterGroupFields
              group={condition.group}
              onChange={(group) => set({ group })}
              fieldsListId={fieldsListId}
              depth={depth + 1}
            />
          ) : (
            <ConditionList
              label={type === "all_of" ? "All of" : "Any of"}
              items={condition.items}
              onChange={(items) => set({ items })}
              fieldsListId={fieldsListId}
              depth={depth + 1}
            />
          )}
        </div>
      ) : null}
    </div>
  );
}

const PARTS: ReadonlyArray<{
  key: "must" | "should" | "mustNot";
  label: string;
  help: string;
}> = [
  { key: "must", label: "Must match", help: "A document matches every one of these." },
  { key: "should", label: "Should match", help: "A document matches at least one of these." },
  { key: "mustNot", label: "Must not match", help: "A document matches none of these." },
];

/**
 * A filter: the conditions a document must match, should match and must not
 * match, each as a repeating group. A condition of the kind "Group" holds a
 * filter of its own.
 */
export function FilterGroupFields({
  group,
  onChange,
  fieldsListId,
  depth = 0,
}: {
  group: FilterGroup;
  onChange: (group: FilterGroup) => void;
  /** The id of the list of fields a condition's field offers. */
  fieldsListId: string;
  depth?: number;
}) {
  return (
    <div className="flex w-full flex-col gap-4">
      {PARTS.map((part) => (
        <fieldset key={part.key} className="flex min-w-0 flex-col gap-2">
          <legend className="text-sm font-medium text-foreground">{part.label}</legend>
          <p className="text-xs text-muted-foreground">{part.help}</p>
          <ConditionList
            label={depth === 0 ? part.label : `${part.label}, level ${depth + 1}`}
            items={group[part.key]}
            // Adding or removing a condition makes the filter a group.
            onChange={(items) => onChange({ ...group, [part.key]: items })}
            fieldsListId={fieldsListId}
            depth={depth}
          />
        </fieldset>
      ))}
    </div>
  );
}
