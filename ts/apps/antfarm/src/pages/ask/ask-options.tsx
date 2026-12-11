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
import { FormField } from "@antfly/design-system/console";
import type { ChatToolName } from "@antfly/sdk";
import { type ReactNode, useId } from "react";
import {
  GENERATOR_DEFAULT_CONFIG,
  GeneratorSelector,
} from "@/components/playground/GeneratorSelector";
import { ASK_LIMITS, ASK_TOOLS, type AskOptions, PLANNED_RETRIEVAL_LABEL } from "@/lib/ask";
import type { SearchIndex } from "@/lib/search";

/** The value of the choice that names no vector index. */
const PLANNED = "__planned__";

function Group({ title, children }: { title: string; children: ReactNode }) {
  return (
    <fieldset className="flex min-w-0 flex-col">
      <legend className="text-sm font-medium text-foreground">{title}</legend>
      {/* A legend takes no part in the gap of its fieldset. */}
      <div className="flex flex-col gap-3 pt-2">{children}</div>
    </fieldset>
  );
}

function Check({
  label,
  help,
  checked,
  onChange,
}: {
  label: string;
  help?: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <div className="flex items-start gap-2">
      <Checkbox
        id={id}
        className="mt-0.5"
        checked={checked}
        aria-describedby={help ? helpId : undefined}
        onCheckedChange={(value) => onChange(value === true)}
      />
      <div className="flex min-w-0 flex-col gap-0.5">
        <Label htmlFor={id} className="font-normal">
          {label}
        </Label>
        {help ? (
          <p id={helpId} className="text-xs text-muted-foreground">
            {help}
          </p>
        ) : null}
      </div>
    </div>
  );
}

function NumberField({
  label,
  value,
  limits,
  onChange,
}: {
  label: string;
  value: string;
  limits: { min: number; max: number };
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id} className="w-40">
      <Input
        id={id}
        inputMode="numeric"
        autoComplete="off"
        aria-describedby={helpId}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={helpId} className="text-xs text-muted-foreground">
        From {limits.min} to {limits.max}.
      </p>
    </FormField>
  );
}

function TextField({
  label,
  help,
  value,
  onChange,
}: {
  label: string;
  help: string;
  value: string;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Textarea
        id={id}
        rows={3}
        aria-describedby={helpId}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={helpId} className="text-xs text-muted-foreground">
        {help}
      </p>
    </FormField>
  );
}

/**
 * The settings of a question a person tunes as they ask, which Ask and
 * Answer pipeline share and show beside the question: where the question is
 * searched, the generator, how many documents are read, the steps of the
 * pipeline and agentic mode.
 */
export function AskSettingsFields({
  options,
  onChange,
  indexes,
  defaultGenerator,
}: {
  options: AskOptions;
  onChange: (options: AskOptions) => void;
  /** The table's vector indexes. */
  indexes: SearchIndex[];
  /** How the choice of the generator in Preferences reads. */
  defaultGenerator: { label: string; description: string };
}) {
  const set = (patch: Partial<AskOptions>) => onChange({ ...options, ...patch });
  const indexId = useId();
  const indexHelpId = useId();
  const toggleTool = (tool: ChatToolName, on: boolean) =>
    set({
      tools: on
        ? [...new Set([...options.tools, tool])]
        : options.tools.filter((name) => name !== tool),
    });

  return (
    <>
      <FormField label="Index" htmlFor={indexId}>
        <Select
          value={options.index || PLANNED}
          onValueChange={(value) => set({ index: value === PLANNED ? "" : value })}
        >
          <SelectTrigger id={indexId} className="w-full" aria-describedby={indexHelpId}>
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {indexes.map((index) => (
              <SelectItem key={index.name} value={index.name}>
                {index.label}
              </SelectItem>
            ))}
            <SelectItem value={PLANNED}>{PLANNED_RETRIEVAL_LABEL}</SelectItem>
          </SelectContent>
        </Select>
        <p id={indexHelpId} className="text-xs text-muted-foreground">
          {indexes.length > 0
            ? "With a vector index, the question is searched by meaning in that index."
            : "This table has no vector index, so the model plans full-text searches."}
        </p>
      </FormField>

      <Group title="Generator">
        <GeneratorSelector
          allowPersonalConnections
          value={options.generator}
          onChange={(generator) => set({ generator })}
          defaultConfig={GENERATOR_DEFAULT_CONFIG}
          defaultLabel={defaultGenerator.label}
          defaultDescription={defaultGenerator.description}
          customLabel="A generator chosen here"
          customDescription="Pick the provider and the model that answer on this page."
        />
      </Group>

      <NumberField
        label="Result limit"
        value={options.limit}
        limits={ASK_LIMITS.results}
        onChange={(limit) => set({ limit })}
      />

      <Group title="Pipeline steps">
        <Check
          label="Classify the question"
          help="The model chooses how to search before it searches."
          checked={options.classification}
          onChange={(classification) => set({ classification })}
        />
        {options.classification ? (
          <div className="border-l border-border pl-4">
            <Check
              label="Include the reasoning of the classification"
              checked={options.reasoning}
              onChange={(reasoning) => set({ reasoning })}
            />
          </div>
        ) : null}
        <Check
          label="Suggest follow-up questions"
          checked={options.followUps}
          onChange={(followUps) => set({ followUps })}
        />
        {options.followUps ? (
          <div className="border-l border-border pl-4">
            <NumberField
              label="Follow-up questions"
              value={options.followUpCount}
              limits={ASK_LIMITS.followUps}
              onChange={(followUpCount) => set({ followUpCount })}
            />
          </div>
        ) : null}
        <Check
          label="Rate confidence in the answer"
          checked={options.confidence}
          onChange={(confidence) => set({ confidence })}
        />
      </Group>

      <Group title="Agentic mode">
        <Check
          label="Let the model choose its tools"
          help="The model decides which searches to run, and may run several rounds."
          checked={options.agentic}
          onChange={(agentic) => set({ agentic })}
        />
        {options.agentic ? (
          <div className="flex flex-col gap-3 border-l border-border pl-4">
            <NumberField
              label="Most tool rounds"
              value={options.toolRounds}
              limits={ASK_LIMITS.toolRounds}
              onChange={(toolRounds) => set({ toolRounds })}
            />
            <Group title="Tools">
              {ASK_TOOLS.map((tool) => (
                <Check
                  key={tool.name}
                  label={tool.label}
                  help={tool.description}
                  checked={options.tools.includes(tool.name)}
                  onChange={(on) => toggleTool(tool.name, on)}
                />
              ))}
            </Group>
          </div>
        ) : null}
      </Group>
    </>
  );
}

/**
 * The instructions the model is given, which are set once and kept: the
 * system prompt, what the model knows of the table, and the guidance for its
 * answers. Ask and Answer pipeline keep them under Options.
 */
export function AskInstructionsFields({
  options,
  onChange,
}: {
  options: AskOptions;
  onChange: (options: AskOptions) => void;
}) {
  const set = (patch: Partial<AskOptions>) => onChange({ ...options, ...patch });
  return (
    <>
      <TextField
        label="System prompt"
        help="Instructions the generator follows for every answer. Optional."
        value={options.systemPrompt}
        onChange={(systemPrompt) => set({ systemPrompt })}
      />
      <TextField
        label="Agent knowledge"
        help="What the model should know about this table and its subject. Optional."
        value={options.agentKnowledge}
        onChange={(agentKnowledge) => set({ agentKnowledge })}
      />
      <TextField
        label="Generation context"
        help="Guidance for tone, detail and style of the answer. Optional."
        value={options.generationContext}
        onChange={(generationContext) => set({ generationContext })}
      />
    </>
  );
}

/** Every option of a question, in one group. */
export function AskOptionsFields(props: {
  options: AskOptions;
  onChange: (options: AskOptions) => void;
  indexes: SearchIndex[];
  defaultGenerator: { label: string; description: string };
}) {
  return (
    <>
      <AskSettingsFields {...props} />
      <AskInstructionsFields options={props.options} onChange={props.onChange} />
    </>
  );
}
