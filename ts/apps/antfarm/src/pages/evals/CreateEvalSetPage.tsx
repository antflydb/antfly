import { Input, Label, toast } from "@antfly/design-system";
import { CreatePage, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useCreateEvalSet, useEvalSets } from "@/hooks/use-eval-sets";
import {
  EVAL_SET_NAME_RULE,
  evalSetErrorMessage,
  evalSetNameError,
  evalSetPath,
  evalSetsPath,
} from "@/lib/eval-sets";
import { useTablePage } from "../tables/use-table-page";
import { evalSetCrumbs } from "./use-eval-page";

const DESCRIPTION =
  "An eval set is a list of questions with the answers you expect. It is kept in this browser. You add its items on its page.";

/** The name of a new eval set, with its rule or what is wrong with it beneath. */
export function EvalSetNameField({
  value,
  onChange,
  error,
  onBlur,
}: {
  value: string;
  onChange: (value: string) => void;
  /** What is wrong with the name, shown in place of the rule. */
  error: string | null;
  onBlur?: () => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <div className="flex max-w-md flex-col gap-1.5">
      <Label htmlFor={id}>Eval set name</Label>
      <Input
        id={id}
        autoComplete="off"
        value={value}
        onChange={(event) => onChange(event.target.value)}
        onBlur={onBlur}
        aria-invalid={error ? true : undefined}
        aria-describedby={helpId}
      />
      <p
        id={helpId}
        className={error ? "text-sm text-destructive" : "text-sm text-muted-foreground"}
      >
        {error ?? EVAL_SET_NAME_RULE}
      </p>
    </div>
  );
}

function CreateEvalSet({ table }: { table: string }) {
  const navigate = useNavigate();
  const { sets } = useEvalSets();
  const createEvalSet = useCreateEvalSet();
  const [name, setName] = useState("");
  const [showErrors, setShowErrors] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const needs = evalSetNameError(
    name,
    sets.map((set) => set.name)
  );

  const submit = async () => {
    setError(null);
    try {
      const created = await createEvalSet.mutateAsync({ name });
      toast.success("Eval set created");
      navigate(evalSetPath(table, created.name));
    } catch (cause) {
      setError(evalSetErrorMessage(cause));
    }
  };

  return (
    <CreatePage
      title="Create eval set"
      description={DESCRIPTION}
      parents={evalSetCrumbs(table)}
      cancelHref={evalSetsPath(table)}
      submit={{ label: "Create eval set", pending: createEvalSet.isPending, needs }}
      onSubmit={() => void submit()}
      onIncomplete={() => setShowErrors(true)}
      error={error}
    >
      <Step title="Name" description="What the eval set is called in this browser.">
        <EvalSetNameField
          value={name}
          onChange={setName}
          onBlur={() => setShowErrors(true)}
          error={showErrors ? needs : null}
        />
      </Step>
    </CreatePage>
  );
}

/** Create eval set: a new, empty eval set in this browser. */
export function CreateEvalSetPage() {
  const page = useTablePage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Create eval set"
        parents={evalSetCrumbs(page.name)}
        cancelHref={evalSetsPath(page.name)}
        notice={page.notice}
        submit={{ label: "Create eval set" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <CreateEvalSet table={page.table.name} />;
}
