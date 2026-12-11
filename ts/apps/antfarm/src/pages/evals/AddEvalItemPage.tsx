import { Label, Textarea, toast } from "@antfly/design-system";
import { CreatePage, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useAddEvalItem } from "@/hooks/use-eval-sets";
import { evalSetErrorMessage, evalSetPath } from "@/lib/eval-sets";
import { evalSetPageCrumbs, useEvalSetPage } from "./use-eval-page";

function AddEvalItem({ table, set }: { table: string; set: string }) {
  const navigate = useNavigate();
  const addItem = useAddEvalItem(set);
  const questionId = useId();
  const answerId = useId();
  const answerHelpId = useId();
  const [question, setQuestion] = useState("");
  const [expectedAnswer, setExpectedAnswer] = useState("");
  const [error, setError] = useState<string | null>(null);
  const needs = !question.trim()
    ? "Enter a question."
    : !expectedAnswer.trim()
      ? "Enter the answer you expect."
      : null;

  const submit = async () => {
    setError(null);
    try {
      await addItem.mutateAsync({ question, expectedAnswer });
      toast.success("Item added");
      navigate(evalSetPath(table, set));
    } catch (cause) {
      setError(evalSetErrorMessage(cause));
    }
  };

  return (
    <CreatePage
      title="Add eval item"
      description="An item is one question with the answer you expect. An evaluation asks the question and has a judge compare the answer."
      parents={evalSetPageCrumbs(table, set)}
      cancelHref={evalSetPath(table, set)}
      submit={{ label: "Add item", pending: addItem.isPending, needs }}
      onSubmit={() => void submit()}
      error={error}
    >
      <Step title="Item" description="The question, and what a right answer says.">
        <div className="flex max-w-2xl flex-col gap-1.5">
          <Label htmlFor={questionId}>Question</Label>
          <Textarea
            id={questionId}
            rows={3}
            value={question}
            onChange={(event) => setQuestion(event.target.value)}
          />
        </div>
        <div className="flex max-w-2xl flex-col gap-1.5">
          <Label htmlFor={answerId}>Expected answer</Label>
          <Textarea
            id={answerId}
            rows={4}
            aria-describedby={answerHelpId}
            value={expectedAnswer}
            onChange={(event) => setExpectedAnswer(event.target.value)}
          />
          <p id={answerHelpId} className="text-sm text-muted-foreground">
            The judge model scores an answer by how well it agrees with this one.
          </p>
        </div>
      </Step>
    </CreatePage>
  );
}

/** Add eval item: one more question in an eval set. */
export function AddEvalItemPage() {
  const page = useEvalSetPage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Add eval item"
        parents={evalSetPageCrumbs(page.table, page.set)}
        cancelHref={evalSetPath(page.table, page.set)}
        notice={page.notice}
        submit={{ label: "Add item" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <AddEvalItem table={page.table.name} set={page.set.name} />;
}
