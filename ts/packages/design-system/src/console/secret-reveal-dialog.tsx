"use client";

import { useId } from "react";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";
import { CodeValue, useCopy } from "./copy-value";
import { midSentence } from "./format";

export interface SecretRevealDialogProps {
  open: boolean;
  /** Called by "Done". Nothing else closes the dialog. */
  onDone: () => void;
  /** "Key created". */
  title: string;
  /** Says that the secret is shown once and what to do with it. */
  description: string;
  secret: { label: string; value: string };
  /** A second thing to copy, such as an environment snippet that uses the secret. */
  snippet?: { label: string; value: string };
}

function Snippet({ label, value }: { label: string; value: string }): React.JSX.Element {
  const fieldId = useId();
  const { copied, copy } = useCopy(value);
  return (
    <div className="grid gap-2">
      <div className="flex items-center justify-between gap-2">
        <Label htmlFor={fieldId}>{label}</Label>
        <Button type="button" variant="outline" size="sm" onClick={copy}>
          {copied ? "Copied" : `Copy ${midSentence(label)}`}
        </Button>
      </div>
      <Textarea
        id={fieldId}
        readOnly
        value={value}
        rows={Math.min(6, value.split("\n").length + 1)}
        spellCheck={false}
        className="resize-none font-mono text-sm"
      />
    </div>
  );
}

/**
 * Shows a secret exactly once, after it is created or rotated. It closes only
 * with "Done": not on Escape and not on a click outside.
 */
export function SecretRevealDialog({
  open,
  onDone,
  title,
  description,
  secret,
  snippet,
}: SecretRevealDialogProps): React.JSX.Element {
  const secretLabelId = useId();
  return (
    <AlertDialog open={open}>
      <AlertDialogContent onEscapeKeyDown={(event) => event.preventDefault()}>
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          <AlertDialogDescription>{description}</AlertDialogDescription>
        </AlertDialogHeader>
        <div className="grid min-w-0 gap-2">
          <p id={secretLabelId} className="text-sm font-medium">
            {secret.label}
          </p>
          <CodeValue value={secret.value} label={secret.label} labelledBy={secretLabelId} />
        </div>
        {snippet ? <Snippet label={snippet.label} value={snippet.value} /> : null}
        <AlertDialogFooter>
          <AlertDialogAction onClick={onDone}>Done</AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
