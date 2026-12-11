import {
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  Spinner,
  Textarea,
} from "@antfly/design-system";
import { FormField, PageError } from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import { type ReactNode, useId, useState } from "react";
import { useDescribeSearch } from "@/hooks/use-search";
import { type SearchProposal, searchErrorMessage, searchRefusalData } from "@/lib/search";
import { FiltersComparison } from "./filters-comparison";

/**
 * "Describe a search": a model writes the filters of the request from a
 * description in words. What it wrote is shown beside the filters the search
 * has now before it is used, and using it replaces the filters of the form,
 * or replaces them and runs the search.
 */
export function DescribeSearch({
  table,
  fields,
  generator,
  current,
  onUse,
  onUseAndRun,
  modelPicker,
}: {
  table: string;
  /** The fields of the table's schema, which the model may filter on. */
  fields: string[];
  /** The model that writes, or null for the server's own. */
  generator: GeneratorConfig | null;
  /** The filters the form holds now, as the API takes them, or null for none. */
  current: Record<string, unknown> | null;
  onUse: (filter: Record<string, unknown>) => void;
  /** Puts the filters in the form and runs the search with them. */
  onUseAndRun: (filter: Record<string, unknown>) => void;
  /** The choice of the model that writes, shown under the description. */
  modelPicker: ReactNode;
}) {
  const [description, setDescription] = useState("");
  const [proposal, setProposal] = useState<SearchProposal | null>(null);
  const describe = useDescribeSearch(table);
  const descriptionId = useId();
  const helpId = useId();
  const proposalId = useId();
  const typed = description.trim();

  const write = () => {
    if (!typed || describe.isPending) return;
    setProposal(null);
    describe.mutate({ description: typed, fields, generator }, { onSuccess: setProposal });
  };

  return (
    <div className="flex flex-col gap-3" data-slot="describe-search">
      <FormField label="Describe a search" htmlFor={descriptionId}>
        <Textarea
          id={descriptionId}
          rows={2}
          aria-describedby={helpId}
          value={description}
          onChange={(event) => setDescription(event.target.value)}
        />
        <p id={helpId} className="text-xs text-muted-foreground">
          A model writes the filters from what you describe. You read them before they are used.
        </p>
      </FormField>
      {modelPicker}
      <Button
        type="button"
        variant="outline"
        className="w-fit"
        onClick={write}
        disabled={!typed || describe.isPending}
        aria-busy={describe.isPending || undefined}
      >
        {describe.isPending ? <Spinner aria-hidden="true" /> : null}
        Write filters
      </Button>
      {describe.isError && !describe.isPending ? (
        <PageError
          title="Unable to write filters"
          message={searchErrorMessage("describe", describe.error)}
          data={(() => {
            const answer = searchRefusalData(describe.error);
            return answer ? { label: "Server message", value: answer } : undefined;
          })()}
          onRetry={write}
          retrying={describe.isPending}
        />
      ) : null}
      {proposal ? (
        <section aria-labelledby={proposalId} className="flex flex-col gap-3">
          <h3 id={proposalId} className="text-sm font-medium text-foreground">
            Filters the model wrote
          </h3>
          <p className="text-sm text-muted-foreground">
            {[
              `For "${proposal.description}".`,
              proposal.confidence ? `${proposal.confidence}.` : "",
            ]
              .filter(Boolean)
              .join(" ")}
          </p>
          {proposal.explanation ? <p className="text-sm">{proposal.explanation}</p> : null}
          {proposal.warnings.length > 0 ? (
            <ul className="flex list-disc flex-col gap-1 pl-5 text-sm text-muted-foreground">
              {proposal.warnings.map((warning) => (
                <li key={warning}>{warning}</li>
              ))}
            </ul>
          ) : null}
          <FiltersComparison current={current} proposed={proposal.filter} />
          <div className="flex flex-wrap gap-2">
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                onUseAndRun(proposal.filter);
                setProposal(null);
              }}
            >
              Use filters and run
            </Button>
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                onUse(proposal.filter);
                setProposal(null);
              }}
            >
              Use filters
            </Button>
            <Button type="button" variant="ghost" onClick={() => setProposal(null)}>
              Discard filters
            </Button>
          </div>
        </section>
      ) : null}
    </div>
  );
}

/**
 * The model that writes filters, as one line with "Change model", which opens
 * the choice of a model in place under it.
 */
export function FilterModel({ chosen, children }: { chosen: string; children: ReactNode }) {
  const [open, setOpen] = useState(false);
  return (
    <Collapsible
      open={open}
      onOpenChange={setOpen}
      className="flex min-w-0 flex-col gap-3"
      data-slot="filter-model"
    >
      <div className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1 text-sm">
        <span className="text-muted-foreground">Model that writes filters</span>
        <span className="min-w-0 font-medium break-all">{chosen}</span>
        <CollapsibleTrigger asChild>
          <Button type="button" variant="outline" size="sm">
            {open ? "Hide models" : "Change model"}
          </Button>
        </CollapsibleTrigger>
      </div>
      <CollapsibleContent>
        <fieldset className="flex min-w-0 flex-col gap-3">
          <legend className="sr-only">Model that writes filters</legend>
          {children}
        </fieldset>
      </CollapsibleContent>
    </Collapsible>
  );
}
