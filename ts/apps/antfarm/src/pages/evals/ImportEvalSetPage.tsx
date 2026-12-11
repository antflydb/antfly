import { Input, Label, toast } from "@antfly/design-system";
import { CreatePage, RecordsTable, Step } from "@antfly/design-system/console";
import { useId, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useCreateEvalSet, useEvalSets } from "@/hooks/use-eval-sets";
import {
  EVAL_FILE_FORMATS,
  EVAL_FILE_HELP,
  type EvalFile,
  evalSetErrorMessage,
  evalSetNameError,
  evalSetPath,
  evalSetsPath,
  parseEvalFile,
} from "@/lib/eval-sets";
import { useTablePage } from "../tables/use-table-page";
import { EvalSetNameField } from "./CreateEvalSetPage";
import { evalSetCrumbs } from "./use-eval-page";

const DESCRIPTION =
  "Makes an eval set in this browser from a file: a set exported from Antfarm, or a promptfoo test file.";

/** How many of a file's items the preview shows. */
const PREVIEW_SIZE = 5;

type Chosen =
  | { state: "none" }
  | { state: "reading" }
  | { state: "unreadable"; problem: string }
  | { state: "read"; fileName: string; file: EvalFile };

function count(items: number): string {
  return `${items.toLocaleString("en-US")} ${items === 1 ? "item" : "items"}`;
}

function ImportEvalSet({ table }: { table: string }) {
  const navigate = useNavigate();
  const { sets } = useEvalSets();
  const createEvalSet = useCreateEvalSet();
  const fileId = useId();
  const fileHelpId = useId();
  const reading = useRef(0);
  const [chosen, setChosen] = useState<Chosen>({ state: "none" });
  const [name, setName] = useState("");
  const [error, setError] = useState<string | null>(null);

  const choose = async (file: File | undefined) => {
    const id = ++reading.current;
    setError(null);
    if (!file) {
      setChosen({ state: "none" });
      return;
    }
    setChosen({ state: "reading" });
    let text: string;
    try {
      text = await file.text();
    } catch {
      if (reading.current === id) {
        setChosen({
          state: "unreadable",
          problem: "This file could not be read. Choose it again.",
        });
      }
      return;
    }
    if (reading.current !== id) return;
    const parsed = parseEvalFile(text, file.name);
    if ("problem" in parsed) {
      setChosen({ state: "unreadable", problem: parsed.problem });
      return;
    }
    setChosen({ state: "read", fileName: file.name, file: parsed });
    setName(parsed.name);
  };

  const file = chosen.state === "read" ? chosen.file : null;
  const nameError = evalSetNameError(
    name,
    sets.map((set) => set.name)
  );
  const needs =
    chosen.state === "none"
      ? "Choose a file."
      : chosen.state === "reading"
        ? "The file is being read."
        : chosen.state === "unreadable"
          ? chosen.problem
          : nameError;

  const submit = async () => {
    if (!file) return;
    setError(null);
    try {
      const created = await createEvalSet.mutateAsync({ name, items: file.items });
      toast.success("Eval set imported");
      navigate(evalSetPath(table, created.name));
    } catch (cause) {
      setError(evalSetErrorMessage(cause));
    }
  };

  return (
    <CreatePage
      title="Import eval set"
      description={DESCRIPTION}
      parents={evalSetCrumbs(table)}
      cancelHref={evalSetsPath(table)}
      submit={{ label: "Import eval set", pending: createEvalSet.isPending, needs }}
      onSubmit={() => void submit()}
      error={error}
    >
      <Step title="File" description="The eval set, as a JSON file.">
        <div className="flex w-full max-w-2xl flex-col gap-4">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor={fileId}>JSON file</Label>
            <Input
              id={fileId}
              type="file"
              accept=".json,application/json"
              onChange={(event) => void choose(event.target.files?.[0])}
              aria-invalid={chosen.state === "unreadable" ? true : undefined}
              aria-describedby={fileHelpId}
            />
            <p id={fileHelpId} className="text-sm text-muted-foreground">
              {EVAL_FILE_HELP}
            </p>
            {chosen.state === "unreadable" ? (
              <p role="alert" className="text-sm text-destructive">
                {chosen.problem}
              </p>
            ) : null}
          </div>
          {file ? (
            <div className="flex min-w-0 flex-col gap-2">
              <p className="text-sm font-medium">
                {EVAL_FILE_FORMATS[file.format]}, with {count(file.items.length)}.
                {file.skipped > 0
                  ? ` ${file.skipped.toLocaleString("en-US")} ${file.skipped === 1 ? "entry holds" : "entries hold"} no question with an expected answer and ${file.skipped === 1 ? "is" : "are"} left out.`
                  : ""}
              </p>
              <RecordsTable
                label="Items found in the file"
                rows={file.items.slice(0, PREVIEW_SIZE).map((item, at) => ({ ...item, at }))}
                rowKey={(item) => `${item.at}`}
                columns={[
                  {
                    header: "Question",
                    cell: (item) => (
                      <span className="line-clamp-2 min-w-40 whitespace-normal">
                        {item.question}
                      </span>
                    ),
                  },
                  {
                    header: "Expected answer",
                    cell: (item) => (
                      <span className="line-clamp-2 min-w-40 whitespace-normal">
                        {item.referenceAnswer}
                      </span>
                    ),
                  },
                ]}
              />
              {file.items.length > PREVIEW_SIZE ? (
                <p className="text-sm text-muted-foreground">
                  The first {PREVIEW_SIZE} of {count(file.items.length)}.
                </p>
              ) : null}
            </div>
          ) : null}
        </div>
      </Step>
      <Step
        title="Name"
        description="What the eval set is called in this browser."
        inactive={!file}
      >
        <EvalSetNameField value={name} onChange={setName} error={file ? nameError : null} />
      </Step>
    </CreatePage>
  );
}

/** Import eval set: a new eval set in this browser, made from a file. */
export function ImportEvalSetPage() {
  const page = useTablePage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Import eval set"
        parents={evalSetCrumbs(page.name)}
        cancelHref={evalSetsPath(page.name)}
        notice={page.notice}
        submit={{ label: "Import eval set" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <ImportEvalSet table={page.table.name} />;
}
