import { toast } from "@antfly/design-system";
import { CreatePage, JsonEditable, Step, StepError } from "@antfly/design-system/console";
import { zodResolver } from "@hookform/resolvers/zod";
import { useEffect, useMemo, useState } from "react";
import { FormProvider, useForm } from "react-hook-form";
import { useNavigate } from "react-router-dom";
import {
  parseAdvancedIndexConfig,
  usesArtifactBackedIndexSource,
} from "@/components/create-index-config";
import { useArtifactSources, useCreateIndex } from "@/hooks/use-indexes";
import { createIndexArguments } from "@/lib/create-index";
import {
  type ArtifactSources,
  type IndexConfig,
  indexErrorMessage,
  indexesPath,
  indexNameError,
  indexPath,
  RELATIONAL_INDEX_HELP,
} from "@/lib/indexes";
import { schemaFieldNames } from "@/lib/table-schema";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";
import {
  draftIndexConfig,
  type IndexFormData,
  IndexFormFields,
  indexConfigFromForm,
  indexFormDefaults,
  indexFormSchema,
} from "./index-form";

const DESCRIPTION =
  "An index makes a table searchable. A vector index searches by meaning, a full-text index by words, and a graph index by the links between documents.";

const SOURCE_STEP: Record<IndexFormData["indexType"], { title: string; description: string }> = {
  embeddings: {
    title: "Source",
    description: "What the index embeds: one field, a template over several, or artifacts.",
  },
  full_text: {
    title: "Source",
    description: "The text the index searches: one field, the whole document, or artifacts.",
  },
  graph: {
    title: "Graph",
    description: "Where the links between documents come from, and what kind each is.",
  },
};

/** Why an index built from artifacts cannot be created on this server right now, or null. */
function artifactProblem(
  config: IndexConfig | null,
  artifactSources: ArtifactSources | undefined
): string | null {
  if (!config || !usesArtifactBackedIndexSource(config)) return null;
  if (artifactSources === "unsupported") {
    return "This server cannot build an index from artifacts. Choose another source.";
  }
  if (artifactSources === "upgrade_pending") {
    return "An index built from artifacts cannot be created until the server has finished upgrading. Try again shortly.";
  }
  return null;
}

function CreateIndex({
  table,
  changeUnavailable,
}: {
  table: Table;
  changeUnavailable: string | undefined;
}) {
  const navigate = useNavigate();
  const createIndex = useCreateIndex(table.name);
  const capability = useArtifactSources();
  const artifactSources = capability.artifactSources;
  // Artifacts are offered unless the server says it never builds from them.
  const offersArtifacts =
    artifactSources === undefined ? undefined : artifactSources !== "unsupported";

  const form = useForm<IndexFormData>({
    resolver: zodResolver(indexFormSchema),
    defaultValues: indexFormDefaults(offersArtifacts === true),
  });
  const values = form.watch();

  // A graph index starts from artifacts where the server builds from them,
  // unless the person has already chosen where it starts from.
  const { getFieldState, setValue } = form;
  useEffect(() => {
    if (offersArtifacts === true && !getFieldState("graphSourceType").isDirty) {
      setValue("graphSourceType", "artifacts");
    }
  }, [offersArtifacts, getFieldState, setValue]);

  const [editing, setEditing] = useState(false);
  const [json, setJson] = useState("");
  const [jsonFromForm, setJsonFromForm] = useState("");
  const [refused, setRefused] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const parsedJson = useMemo((): { config?: IndexConfig; error?: string } => {
    if (!editing) return {};
    try {
      return { config: parseAdvancedIndexConfig(json) };
    } catch (cause) {
      return {
        error:
          cause instanceof Error && cause.message
            ? cause.message
            : "This index configuration cannot be used.",
      };
    }
  }, [editing, json]);

  const formCheck = useMemo(() => indexFormSchema.safeParse(values), [values]);
  const config = editing
    ? (parsedJson.config ?? null)
    : formCheck.success
      ? indexConfigFromForm(formCheck.data)
      : null;
  const name = editing ? (parsedJson.config?.name ?? "") : (values.name ?? "");

  const needs = editing
    ? (parsedJson.error ?? indexNameError(name) ?? artifactProblem(config, artifactSources))
    : (indexNameError(name) ??
      (formCheck.success ? null : (formCheck.error.issues[0]?.message ?? "Finish the form.")) ??
      artifactProblem(config, artifactSources));

  const onEditingChange = (next: boolean) => {
    if (next) {
      const text = JSON.stringify(draftIndexConfig(form.getValues()), null, 2);
      setJson(text);
      setJsonFromForm(text);
      setRefused(null);
      setEditing(true);
      return;
    }
    if (json !== jsonFromForm) {
      setRefused(
        "The form cannot show changes made to the JSON. Create the index from the JSON, or undo the changes to switch back."
      );
      return;
    }
    setRefused(null);
    setEditing(false);
  };

  const submit = async () => {
    if (!config) return;
    setError(null);
    try {
      const { indexName, request } = createIndexArguments(config);
      await createIndex.mutateAsync({ name: indexName, request });
      toast.success("Index created");
      navigate(indexPath(table.name, indexName));
    } catch (cause) {
      setError(indexErrorMessage("create", cause));
    }
  };

  const schemaFields = schemaFieldNames(table.schema);
  const indexType = values.indexType ?? "embeddings";
  const afterName = indexNameError(name) !== null;
  const fields = { schemaFields, artifactSourcesSupported: offersArtifacts };

  return (
    <FormProvider {...form}>
      <CreatePage
        title="Create index"
        description={DESCRIPTION}
        parents={[tableCrumb(table.name), { label: "Indexes", href: indexesPath(table.name) }]}
        cancelHref={indexesPath(table.name)}
        submit={{
          label: "Create index",
          pending: createIndex.isPending,
          needs,
          unavailableReason: changeUnavailable,
        }}
        onSubmit={() => void submit()}
        onIncomplete={() => void form.trigger()}
        error={error}
      >
        <Step
          title={editing ? "Configuration" : "Type"}
          description={
            editing
              ? `The index as the API takes it, with its name. The type is "embeddings", "full_text", "graph" or "relational". ${RELATIONAL_INDEX_HELP}`
              : "What kind of search the index answers."
          }
        >
          <JsonEditable
            label="Index"
            editing={editing}
            onEditingChange={onEditingChange}
            json={json}
            onJsonChange={(text) => {
              setJson(text);
              setRefused(null);
            }}
            refused={refused}
            error={parsedJson.error ?? null}
          >
            <IndexFormFields part="type" {...fields} />
          </JsonEditable>
        </Step>
        {editing ? null : (
          <Step title="Name" description="What the index is called in searches and in the API.">
            <div className="max-w-md">
              <IndexFormFields part="name" {...fields} />
            </div>
          </Step>
        )}
        {editing ? null : (
          <Step {...SOURCE_STEP[indexType]} inactive={afterName}>
            {capability.isError ? (
              <StepError
                message="Whether this server builds indexes from artifacts could not be checked. The other sources can be used."
                onRetry={capability.refetch}
                retrying={capability.isFetching}
              />
            ) : null}
            <div className="flex w-full max-w-2xl flex-col gap-4">
              <IndexFormFields part="source" {...fields} />
            </div>
          </Step>
        )}
        {editing || indexType !== "embeddings" ? null : (
          <Step
            title="Model"
            description="The model that turns text into vectors, and the provider that runs it."
            inactive={afterName}
          >
            <div className="flex w-full max-w-2xl flex-col gap-4">
              <IndexFormFields part="model" {...fields} />
            </div>
          </Step>
        )}
      </CreatePage>
    </FormProvider>
  );
}

/** Create index: a new index of one table. */
export function CreateIndexPage() {
  const page = useTablePage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Create index"
        parents={[tableCrumb(page.name), { label: "Indexes", href: indexesPath(page.name) }]}
        cancelHref={indexesPath(page.name)}
        notice={page.notice}
        submit={{ label: "Create index" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  return (
    <CreateIndex
      key={page.table.name}
      table={page.table}
      changeUnavailable={page.changeUnavailable}
    />
  );
}
