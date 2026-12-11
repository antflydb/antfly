import { Input, Label, RadioGroup, RadioGroupItem } from "@antfly/design-system";
import {
  ConfirmDialog,
  CreatePage,
  Operation,
  type OperationValue,
  type PageAction,
  type StatusValue,
  Step,
} from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useSearchParams } from "react-router-dom";
import {
  useChangeReprocessJob,
  useReprocessJob,
  useRunReprocessPass,
  useStartReprocessJob,
} from "@/hooks/use-artifacts";
import { useAuth } from "@/hooks/use-auth";
import {
  artifactErrorMessage,
  artifactsPath,
  CANCEL_JOB_CONSEQUENCE,
  DEFAULT_PASS_LIMIT,
  DEFAULT_REPROCESS_ARTIFACT,
  isJobDone,
  parsePassLimit,
  type ReprocessPass,
  reprocessCounts,
  reprocessFailuresJson,
  reprocessJobStatus,
  reprocessPassStatus,
  reprocessUnavailable,
} from "@/lib/artifacts";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

const DESCRIPTION =
  "Build an artifact again for the documents of this table, after its producer or its model changed.";

type RunAs = "job" | "pass";

/** What the last section shows: where the reprocessing is, and what can be done now. */
interface Progress {
  started: boolean;
  loading?: boolean;
  notFound?: string;
  error?: { message: string; onRetry?: () => void; retrying?: boolean } | null;
  status?: StatusValue | null;
  sentence?: string;
  values?: OperationValue[];
  actions?: PageAction[];
}

function failureValues(result: { failures?: unknown[] | null }): OperationValue[] {
  const failures = reprocessFailuresJson(result);
  return failures
    ? [
        {
          label: "Failures",
          description: "The documents that could not be reprocessed, and why.",
          value: failures,
        },
      ]
    : [];
}

function ReprocessTable({ table }: { table: string }) {
  const { hasPermission } = useAuth();
  const unavailable = reprocessUnavailable(hasPermission, table);
  const [params, setParams] = useSearchParams();
  // The job in the address is the one the page shows, so leaving and returning resumes it.
  const jobArtifact = params.get("artifact") ?? "";
  const jobId = params.get("job") ?? "";
  const showsJob = jobArtifact !== "" && jobId !== "";

  const artifactId = useId();
  const fromId = useId();
  const toId = useId();
  const limitId = useId();
  const limitHelpId = useId();
  const jobRadioId = useId();
  const passRadioId = useId();

  const [artifact, setArtifact] = useState(jobArtifact || DEFAULT_REPROCESS_ARTIFACT);
  const [fromKey, setFromKey] = useState("");
  const [toKey, setToKey] = useState("");
  const [limitText, setLimitText] = useState(DEFAULT_PASS_LIMIT);
  const [runAs, setRunAs] = useState<RunAs>("job");
  const [pass, setPass] = useState<ReprocessPass | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [confirmingCancel, setConfirmingCancel] = useState(false);

  const startJob = useStartReprocessJob(table);
  const runPass = useRunReprocessPass(table);
  const loaded = useReprocessJob(table, jobArtifact, jobId);
  const change = useChangeReprocessJob(table, jobArtifact, jobId);

  const limit = parsePassLimit(limitText);
  const name = artifact.trim();
  const needs = !name ? "Enter the artifact name." : (limit.error ?? null);

  const submit = async () => {
    if (!name || limit.error) return;
    setError(null);
    setActionError(null);
    const input = { artifact: name, range: { fromKey, toKey, limit: limit.limit } };
    try {
      if (runAs === "pass") {
        const result = await runPass.mutateAsync(input);
        setPass(result);
        if (showsJob) {
          setParams(
            (held) => {
              const next = new URLSearchParams(held);
              next.delete("artifact");
              next.delete("job");
              return next;
            },
            { preventScrollReset: true }
          );
        }
        return;
      }
      const job = await startJob.mutateAsync(input);
      setPass(null);
      setParams(
        (held) => {
          const next = new URLSearchParams(held);
          next.set("artifact", name);
          next.set("job", String(job.job_id));
          return next;
        },
        { preventScrollReset: true }
      );
    } catch (cause) {
      setError(artifactErrorMessage(runAs === "pass" ? "pass" : "start-job", cause));
    }
  };

  const advance = async () => {
    setActionError(null);
    try {
      await change.advance.mutateAsync();
    } catch (cause) {
      setActionError(artifactErrorMessage("advance-job", cause));
    }
  };

  const cancel = async () => {
    setActionError(null);
    try {
      await change.cancel.mutateAsync();
      setConfirmingCancel(false);
    } catch (cause) {
      setConfirmingCancel(false);
      setActionError(artifactErrorMessage("cancel-job", cause));
    }
  };

  let progress: Progress = { started: false };
  if (showsJob) {
    const job = loaded.job;
    if (loaded.isLoading) {
      progress = { started: true, loading: true };
    } else if (loaded.isError || loaded.denied) {
      progress = {
        started: true,
        error: {
          message: artifactErrorMessage("load-job", loaded.error),
          onRetry: loaded.refetch,
          retrying: loaded.isFetching,
        },
      };
    } else if (!job) {
      progress = {
        started: true,
        notFound: "This job no longer exists. The server keeps a job for a while after it is done.",
      };
    } else {
      const open = !isJobDone(job);
      const busy = change.advance.isPending || change.cancel.isPending;
      progress = {
        started: true,
        status: reprocessJobStatus(job),
        sentence: `Job ${job.job_id} for ${job.artifact_name}. ${reprocessCounts(job)}`,
        values: failureValues(job),
        error: actionError ? { message: actionError } : null,
        actions: open
          ? [
              {
                label: "Advance job",
                onSelect: () => void advance(),
                pending: change.advance.isPending,
                blocked: busy && !change.advance.isPending,
              },
              {
                label: "Cancel job",
                onSelect: () => setConfirmingCancel(true),
                blocked: busy,
              },
            ]
          : undefined,
      };
    }
  } else if (pass) {
    progress = {
      started: true,
      status: reprocessPassStatus(pass),
      sentence: `One pass for ${pass.artifact_name}. ${reprocessCounts(pass)}${
        pass.reprocess_status !== "complete" && pass.next_key
          ? ` The pass stopped at its limit. Run another from the key ${pass.next_key} to continue.`
          : ""
      }`,
      values: failureValues(pass),
    };
  }

  return (
    <>
      <CreatePage
        title="Reprocess table"
        description={DESCRIPTION}
        parents={[tableCrumb(table), { label: "Artifacts", href: artifactsPath(table) }]}
        cancelHref={artifactsPath(table)}
        // The page also cancels a job, so the way back is named for where it leads.
        cancelLabel="Back to artifacts"
        submit={{
          label: "Start reprocessing",
          pending: startJob.isPending || runPass.isPending,
          needs,
          unavailableReason: unavailable,
        }}
        onSubmit={() => void submit()}
        error={error}
      >
        <Step title="Artifact" description="Which artifact is built again.">
          <div className="flex max-w-md flex-col gap-1.5">
            <Label htmlFor={artifactId}>Artifact name</Label>
            <Input
              id={artifactId}
              className="font-mono"
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              value={artifact}
              onChange={(event) => setArtifact(event.target.value)}
            />
          </div>
        </Step>

        <Step
          title="Range"
          description="Which documents are reprocessed, by key. Leave both keys empty for the whole table."
        >
          <div className="flex w-full max-w-md flex-col gap-4">
            <div className="flex flex-col gap-1.5">
              <Label htmlFor={fromId}>From key</Label>
              <Input
                id={fromId}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                value={fromKey}
                onChange={(event) => setFromKey(event.target.value)}
              />
              <p className="text-sm text-muted-foreground">Documents after this key.</p>
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor={toId}>To key</Label>
              <Input
                id={toId}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                value={toKey}
                onChange={(event) => setToKey(event.target.value)}
              />
              <p className="text-sm text-muted-foreground">
                Documents up to and including this key.
              </p>
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor={limitId}>Pass limit</Label>
              <Input
                id={limitId}
                inputMode="numeric"
                autoComplete="off"
                value={limitText}
                onChange={(event) => setLimitText(event.target.value)}
                aria-invalid={limit.error ? true : undefined}
                aria-describedby={limitHelpId}
              />
              <p id={limitHelpId} className="text-sm text-muted-foreground">
                The most documents one pass reads from each shard.
              </p>
              {limit.error ? (
                <p role="alert" className="text-sm text-destructive">
                  {limit.error}
                </p>
              ) : null}
            </div>
          </div>
        </Step>

        <Step title="Run as" description="How far the reprocessing goes.">
          <RadioGroup
            value={runAs}
            onValueChange={(value) => setRunAs(value as RunAs)}
            aria-label="Run as"
            className="flex flex-col gap-3"
          >
            <div className="flex items-start gap-3">
              <RadioGroupItem id={jobRadioId} value="job" className="mt-0.5" />
              <div className="flex flex-col gap-0.5">
                <Label htmlFor={jobRadioId}>A job</Label>
                <p className="text-sm text-muted-foreground">
                  Runs until the range is done. The job can be left and returned to.
                </p>
              </div>
            </div>
            <div className="flex items-start gap-3">
              <RadioGroupItem id={passRadioId} value="pass" className="mt-0.5" />
              <div className="flex flex-col gap-0.5">
                <Label htmlFor={passRadioId}>One bounded pass</Label>
                <p className="text-sm text-muted-foreground">
                  Stops at the pass limit, and says which key to continue from.
                </p>
              </div>
            </div>
          </RadioGroup>
        </Step>

        <Operation
          title="Progress"
          waiting="How many documents were scanned, reprocessed, skipped and failed appears here."
          {...progress}
        />
      </CreatePage>

      <ConfirmDialog
        open={confirmingCancel}
        onOpenChange={setConfirmingCancel}
        title={`Cancel job ${jobId}?`}
        consequence={CANCEL_JOB_CONSEQUENCE}
        confirmLabel="Cancel job"
        cancelLabel="Keep job"
        onConfirm={cancel}
        pending={change.cancel.isPending}
      />
    </>
  );
}

/** Reprocess table: an artifact built again across the documents of one table. */
export function ReprocessTablePage() {
  const page = useTablePage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Reprocess table"
        parents={[tableCrumb(page.name), { label: "Artifacts", href: artifactsPath(page.name) }]}
        cancelHref={artifactsPath(page.name)}
        cancelLabel="Back to artifacts"
        notice={page.notice}
        submit={{ label: "Start reprocessing" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  // A table of another name is another form.
  return <ReprocessTable key={page.table.name} table={page.table.name} />;
}
