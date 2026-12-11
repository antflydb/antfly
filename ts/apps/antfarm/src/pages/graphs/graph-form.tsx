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
import { JsonEditable, RepeatingGroup } from "@antfly/design-system/console";
import { useQueries } from "@tanstack/react-query";
import { type ReactNode, useId, useMemo, useState } from "react";
import { useTables, useTablesApi } from "@/hooks/use-tables";
import {
  definitionJson,
  definitionOfForm,
  definitionOfJson,
  draftOfForm,
  emptyGraphForm,
  formOfDefinition,
  formOfJson,
  GRAPH_LIMITS,
  type GraphDefinition,
  type GraphForm,
  type LabelRow,
  newLabelRow,
  newRelationshipRow,
  type RelationshipRow,
} from "@/lib/graphs";
import { indexesQueryKey, indexName, indexType, listIndexes } from "@/lib/indexes";

/** A graph's definition while it is edited: as a form, or as JSON. */
export interface GraphEditor {
  form: GraphForm;
  setForm: (form: GraphForm) => void;
  /** The JSON text, while the definition is edited as JSON. */
  json: string | null;
  setJson: (json: string) => void;
  /** Switches between the form and JSON. Switching back is refused when the form cannot show the JSON. */
  setEditingJson: (editing: boolean) => void;
  refused: string | null;
  /** The definition to send, or null while something is still needed. */
  definition: GraphDefinition | null;
  /** What is still needed, as one sentence, or null. */
  problem: string | null;
  /** True when the definition differs from the one the editor started with. */
  dirty: boolean;
  /** Starts again from a definition, as after a save. */
  reset: (definition: GraphDefinition) => void;
}

export function useGraphEditor(initial: GraphDefinition | null): GraphEditor {
  const [form, setForm] = useState<GraphForm>(() =>
    initial ? formOfDefinition(initial) : emptyGraphForm()
  );
  const [json, setJsonText] = useState<string | null>(null);
  const [refused, setRefused] = useState<string | null>(null);
  const [saved, setSaved] = useState(() =>
    initial ? JSON.stringify(definitionOfForm(formOfDefinition(initial)).definition ?? initial) : ""
  );
  const read = json === null ? definitionOfForm(form) : definitionOfJson(json);
  return {
    form,
    setForm,
    json,
    setJson: (text) => {
      setJsonText(text);
      setRefused(null);
    },
    setEditingJson: (editing) => {
      if (editing) {
        setJsonText(definitionJson(draftOfForm(form)));
        setRefused(null);
        return;
      }
      const back = formOfJson(json ?? "");
      if (!back.form) {
        setRefused(back.refused);
        return;
      }
      setForm(back.form);
      setJsonText(null);
      setRefused(null);
    },
    refused,
    definition: read.definition,
    problem: read.problem,
    dirty: read.definition === null || JSON.stringify(read.definition) !== saved,
    reset: (definition) => {
      const next = formOfDefinition(definition);
      setForm(next);
      setJsonText(null);
      setRefused(null);
      setSaved(JSON.stringify(definitionOfForm(next).definition ?? definition));
    },
  };
}

function Field({
  label,
  help,
  value,
  suggestions,
  onChange,
}: {
  label: string;
  help?: string;
  value: string;
  /** Values the field offers as it is typed in. Any other value can be typed. */
  suggestions?: string[];
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  const listId = useId();
  return (
    <div className="flex w-full min-w-0 flex-col gap-1.5 sm:w-52">
      <Label htmlFor={id}>{label}</Label>
      <Input
        id={id}
        autoComplete="off"
        autoCapitalize="none"
        spellCheck={false}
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

function LabelChoice({
  label,
  value,
  labels,
  onChange,
}: {
  label: string;
  value: string;
  labels: string[];
  onChange: (value: string) => void;
}) {
  const id = useId();
  return (
    <div className="flex w-full min-w-0 flex-col gap-1.5 sm:w-52">
      <Label htmlFor={id}>{label}</Label>
      <Select value={labels.includes(value) ? value : ""} onValueChange={onChange}>
        <SelectTrigger id={id} className="w-full">
          <SelectValue placeholder="Choose a label" />
        </SelectTrigger>
        <SelectContent>
          {labels.map((name) => (
            <SelectItem key={name} value={name}>
              {name}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </div>
  );
}

function Group({ title, help, children }: { title: string; help: string; children: ReactNode }) {
  return (
    <fieldset className="flex min-w-0 flex-col">
      <legend className="text-sm font-medium text-foreground">{title}</legend>
      <div className="flex flex-col gap-3 pt-2">
        <p className="text-sm text-muted-foreground">{help}</p>
        {children}
      </div>
    </fieldset>
  );
}

/** The graph indexes of the tables the labels read, by table. A table that cannot be read offers none. */
function useGraphIndexNames(tables: string[]): Record<string, string[]> {
  const api = useTablesApi();
  const results = useQueries({
    queries: tables.map((table) => ({
      queryKey: indexesQueryKey(api.connection.apiUrl, table),
      queryFn: () => listIndexes(api, table),
      retry: false,
    })),
  });
  const names: Record<string, string[]> = {};
  tables.forEach((table, at) => {
    names[table] = (results[at]?.data ?? [])
      .filter((index) => indexType(index) === "Graph")
      .map(indexName);
  });
  return names;
}

/**
 * The fields of a graph's definition: its node labels and its relationship
 * types, each a repeating group, with "Edit as JSON".
 */
export function GraphDefinitionFields({ editor }: { editor: GraphEditor }) {
  const { form } = editor;
  const { tables } = useTables();
  const tableNames = useMemo(() => tables.map((table) => table.name), [tables]);
  // Graph indexes are offered for label tables this instance has, in the default namespace.
  const labelTables = useMemo(
    () => [
      ...new Set(
        form.labels
          .filter((row) => !row.database.trim() && !row.namespace.trim())
          .map((row) => row.table.trim())
          .filter((table) => tableNames.includes(table))
      ),
    ],
    [form.labels, tableNames]
  );
  const graphIndexes = useGraphIndexNames(labelTables);
  const labelNames = form.labels.map((row) => row.name.trim()).filter(Boolean);

  const setLabel = (at: number, patch: Partial<LabelRow>) =>
    editor.setForm({
      ...form,
      labels: form.labels.map((row, index) => (index === at ? { ...row, ...patch } : row)),
    });
  const setRelationship = (at: number, patch: Partial<RelationshipRow>) =>
    editor.setForm({
      ...form,
      relationships: form.relationships.map((row, index) =>
        index === at ? { ...row, ...patch } : row
      ),
    });

  return (
    <JsonEditable
      label="Definition"
      editing={editor.json !== null}
      onEditingChange={editor.setEditingJson}
      json={editor.json ?? ""}
      onJsonChange={editor.setJson}
      refused={editor.refused}
      error={editor.json !== null ? editor.problem : null}
    >
      <div className="flex flex-col gap-8">
        <Group
          title="Node labels"
          help="A node label names the documents of one table. Every document of the table is a node with that label, or the ones a filter keeps."
        >
          <RepeatingGroup
            label="Node labels"
            noun="node label"
            items={form.labels}
            itemKey={(row) => row.id}
            itemName={(row, at) => row.name.trim() || `node label ${at + 1}`}
            min={1}
            max={GRAPH_LIMITS.labels}
            onAdd={() => editor.setForm({ ...form, labels: [...form.labels, newLabelRow()] })}
            onRemove={(at) =>
              editor.setForm({ ...form, labels: form.labels.filter((_, index) => index !== at) })
            }
          >
            {(row, at) => (
              <LabelFields row={row} tables={tableNames} set={(patch) => setLabel(at, patch)} />
            )}
          </RepeatingGroup>
        </Group>
        <Group
          title="Relationship types"
          help="A relationship type names the edges of one type that a graph index stores, between the documents of two labels."
        >
          <RepeatingGroup
            label="Relationship types"
            noun="relationship type"
            items={form.relationships}
            itemKey={(row) => row.id}
            itemName={(row, at) => row.name.trim() || `relationship type ${at + 1}`}
            max={GRAPH_LIMITS.relationships}
            empty="No relationship types. The graph then holds nodes alone."
            onAdd={() =>
              editor.setForm({
                ...form,
                relationships: [...form.relationships, newRelationshipRow()],
              })
            }
            onRemove={(at) =>
              editor.setForm({
                ...form,
                relationships: form.relationships.filter((_, index) => index !== at),
              })
            }
          >
            {(row, at) => {
              const source = form.labels.find((label) => label.name.trim() === row.sourceLabel);
              return (
                <div className="flex flex-wrap gap-3">
                  <Field
                    label="Relationship type"
                    value={row.name}
                    onChange={(name) => setRelationship(at, { name })}
                  />
                  <LabelChoice
                    label="Source label"
                    value={row.sourceLabel}
                    labels={labelNames}
                    onChange={(sourceLabel) => setRelationship(at, { sourceLabel })}
                  />
                  <LabelChoice
                    label="Target label"
                    value={row.targetLabel}
                    labels={labelNames}
                    onChange={(targetLabel) => setRelationship(at, { targetLabel })}
                  />
                  <Field
                    label="Source graph index"
                    help="A graph index of the source label's table."
                    value={row.index}
                    suggestions={source ? graphIndexes[source.table.trim()] : undefined}
                    onChange={(index) => setRelationship(at, { index })}
                  />
                  <Field
                    label="Stored edge type"
                    help="The edge type as the index stores it."
                    value={row.storedType}
                    onChange={(storedType) => setRelationship(at, { storedType })}
                  />
                </div>
              );
            }}
          </RepeatingGroup>
        </Group>
      </div>
    </JsonEditable>
  );
}

function LabelFields({
  row,
  tables,
  set,
}: {
  row: LabelRow;
  tables: string[];
  set: (patch: Partial<LabelRow>) => void;
}) {
  const filterId = useId();
  const filterHelpId = useId();
  return (
    <div className="flex flex-col gap-3">
      <div className="flex flex-wrap gap-3">
        <Field label="Label" value={row.name} onChange={(name) => set({ name })} />
        <Field
          label="Document table"
          value={row.table}
          suggestions={tables}
          onChange={(table) => set({ table })}
        />
        <Field
          label="Database"
          help="Optional. Left empty: default."
          value={row.database}
          onChange={(database) => set({ database })}
        />
        <Field
          label="Namespace"
          help="Optional. Left empty: public."
          value={row.namespace}
          onChange={(namespace) => set({ namespace })}
        />
      </div>
      <div className="flex max-w-2xl flex-col gap-1.5">
        <Label htmlFor={filterId}>Filter</Label>
        <Textarea
          id={filterId}
          rows={2}
          className="font-mono"
          spellCheck={false}
          aria-describedby={filterHelpId}
          value={row.filter}
          onChange={(event) => set({ filter: event.target.value })}
        />
        <p id={filterHelpId} className="text-xs text-muted-foreground">
          {
            'Optional. A JSON object of the property values a document must hold, such as {"kind":"person"}. Left empty, every document of the table is a node.'
          }
        </p>
      </div>
    </div>
  );
}
