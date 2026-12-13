import { Button } from "@antfly/design-system";
import { CodeValue, ConsoleLink, StatusLabel } from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { ChoiceField, TextField } from "@/components/fields";
import type { ToolConnection } from "@/hooks/use-model-playground";
import { useModels } from "@/hooks/use-models";
import { connectionName, noModelSentence, suggestedModels } from "@/lib/model-playground";
import type { ModelType } from "@/lib/models";
import { MODELS_PATH, PREFERENCES_API_ANCHOR, PREFERENCES_PATH } from "@/lib/routes";

/**
 * The connection that runs a page's model, with its status. A connection that
 * cannot be reached says why, with "Configure" and "Retry".
 */
export function ConnectionField({
  connection,
  onChoose,
}: {
  connection: ToolConnection;
  /** Called with the connection chosen, before it is in use. */
  onChoose?: (id: string) => void;
}) {
  const options = connection.connections.map((entry) => ({
    value: entry.id,
    label: connectionName(entry),
  }));
  if (connection.id && !options.some((option) => option.value === connection.id)) {
    options.push({ value: connection.id, label: connection.id });
  }
  return (
    <div className="flex w-full flex-col gap-2" data-slot="tool-connection">
      {options.length > 0 ? (
        <ChoiceField
          label="Connection"
          help="The inference connection that runs the model, for every playground page."
          value={connection.id}
          options={options}
          onChange={(id) => {
            onChoose?.(id);
            connection.choose(id);
          }}
        />
      ) : null}
      <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
        {connection.checking ? (
          <StatusLabel kind="neutral" label="Checking" />
        ) : connection.unreachable ? (
          <StatusLabel kind="error" label="Unreachable" />
        ) : (
          <StatusLabel kind="ok" label="Connected" />
        )}
        {connection.unreachable && connection.problem ? (
          <span className="text-xs text-muted-foreground">{connection.problem}</span>
        ) : null}
      </div>
      {connection.unreachable ? (
        <div className="flex flex-wrap gap-2">
          <Button asChild variant="outline" size="sm">
            <ConsoleLink href={`${PREFERENCES_PATH}#${PREFERENCES_API_ANCHOR}`}>
              Configure
            </ConsoleLink>
          </Button>
          <Button type="button" variant="outline" size="sm" onClick={connection.retry}>
            Retry
          </Button>
        </div>
      ) : null}
    </div>
  );
}

/**
 * The model a page runs: a select of the models the connection offers, or a
 * field that takes a name when it offers none or the page allows any name.
 */
export function ModelField({
  label = "Model",
  help,
  value,
  models,
  loading,
  typed = false,
  extra = [],
  onChange,
}: {
  label?: string;
  help?: string;
  value: string;
  models: string[];
  loading: boolean;
  /** True for a page that runs a model the connection does not list, by its name. */
  typed?: boolean;
  /** Choices that are not models of the connection, offered first: the fixed token size chunker. */
  extra?: Array<{ value: string; label: string }>;
  onChange: (model: string) => void;
}) {
  if (typed || (!loading && models.length === 0 && extra.length === 0)) {
    return (
      <TextField
        label={label}
        help={
          help ??
          (models.length > 0
            ? "Choose a model the connection lists, or enter the name of another it can run."
            : "Enter the name of a model the connection can run.")
        }
        value={value}
        suggestions={models}
        onChange={onChange}
      />
    );
  }
  const options = [
    ...extra,
    ...models.map((model) => ({ value: model, label: model })),
    ...(value && !models.includes(value) && !extra.some((choice) => choice.value === value)
      ? [{ value, label: value }]
      : []),
  ];
  return (
    <ChoiceField label={label} help={help} value={value} options={options} onChange={onChange} />
  );
}

/** The models the catalog suggests downloading, each with its command and copy. */
function SuggestedModels({
  type,
  capability,
  exclude = [],
}: {
  type: ModelType;
  capability?: string;
  exclude?: string[];
}) {
  const { models } = useModels();
  const suggestions = suggestedModels(
    models.filter((model) => !exclude.includes(model.name)),
    type,
    capability
  );
  if (suggestions.length === 0) return null;
  return (
    <ul aria-label="Suggested models" className="flex flex-col gap-3">
      {suggestions.map((model) => (
        <li key={model.name} className="flex min-w-0 flex-col gap-1">
          <span className="text-sm font-medium break-all">
            {model.name}
            {model.size ? (
              <span className="ml-2 font-normal text-muted-foreground">{model.size}</span>
            ) : null}
          </span>
          {model.command ? (
            <CodeValue
              value={model.command}
              label={`Command that downloads ${model.name}`}
              copyName="command"
            />
          ) : (
            <span className="text-xs text-muted-foreground">
              Available through {model.connectionName}
            </span>
          )}
        </li>
      ))}
    </ul>
  );
}

/**
 * The notice a page shows when the connection lists no model of its type: one
 * sentence, the models the catalog suggests with the commands that download
 * them, and "Browse models". The request stays usable under it, since a model
 * can be named, and some playground pages run part of their request without one.
 */
export function noModelNotice({
  kind,
  type,
  capability,
  without,
  exclude,
}: {
  /** The kind of model, lower case: "reranking". */
  kind: string;
  type: ModelType;
  capability?: string;
  /** What still works without a model, as one sentence. */
  without?: string;
  /** Models of the type never to suggest: the fixed token size chunker, which the page offers itself. */
  exclude?: string[];
}): {
  sentence: string;
  action: { label: string; href: string };
  keepsRequest: true;
  details: ReactNode;
} {
  return {
    sentence: noModelSentence(kind, without),
    action: { label: "Browse models", href: MODELS_PATH },
    keepsRequest: true,
    details: <SuggestedModels type={type} capability={capability} exclude={exclude} />,
  };
}
