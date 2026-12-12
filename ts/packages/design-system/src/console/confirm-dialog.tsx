"use client";

import { type MouseEvent, useEffect, useId, useRef, useState } from "react";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Field, FieldDescription, FieldError, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Spinner } from "@/components/ui/spinner";
import { CodeValue } from "./copy-value";
import { FormField } from "./form-parts";
import { focusPageStart } from "./page-arrival";

/** How long after the dialog closes the focus is watched for the control being taken away. */
const OPENER_WATCH_MS = 10_000;

/**
 * Keeps the focus on the page when the control it was handed back to is
 * taken away soon after, as a row is once the list is read again after its
 * delete. The focus then goes to the page's heading. Watching stops when the
 * focus moves elsewhere, or after a while.
 */
function followOpener(control: HTMLElement): void {
  if (typeof MutationObserver === "undefined") return;
  const stop = () => {
    observer.disconnect();
    clearTimeout(timer);
  };
  const observer = new MutationObserver(() => {
    const active = document.activeElement;
    if (active && active !== document.body && active !== control) {
      stop();
      return;
    }
    if (!control.isConnected) {
      stop();
      focusPageStart();
    }
  });
  observer.observe(document.body, { childList: true, subtree: true });
  const timer = setTimeout(stop, OPENER_WATCH_MS);
}

/**
 * How a person proved who they are. The password is an empty string when the
 * field was left empty, which only a dialog with `proofOptional` allows.
 */
export interface IdentityProof {
  password: string;
}

interface ConfirmDialogBaseProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Names the action and the object: "Revoke key deploy?". */
  title: string;
  /** One sentence stating what is lost, cut off, interrupted or charged. */
  consequence: string;
  /**
   * Data the consequence refers to, such as the IDs of the work that will be
   * canceled. It is shown whole, in the mono face, under the consequence.
   */
  affected?: { label: string; value: string };
  /** Names the action and the noun: "Revoke key". */
  confirmLabel: string;
  cancelLabel?: string;
  pending?: boolean;
  /** False for confirmations that cost money or interrupt service but destroy nothing. */
  destructive?: boolean;
}

/** A confirmation asks for the object's name, or for proof of identity, never both. */
type ConfirmDialogInput =
  | {
      /**
       * The object's name. When set, the person types it before the confirm
       * button is enabled. Required for actions that destroy data.
       */
      confirmName?: string;
      onConfirm: () => void | Promise<void>;
      proof?: never;
      proofHelp?: never;
      proofOptional?: never;
      proofError?: never;
    }
  | {
      /**
       * Set for an action that changes who controls the account. The dialog
       * then asks for the person's password and hands it to `onConfirm`.
       */
      proof: "password";
      /**
       * One or two sentences under the field saying what is asked for and
       * what else is accepted in its place. Required with `proofOptional`.
       */
      proofHelp?: string;
      /**
       * True when the app accepts something else in place of the password, so
       * the field may be left empty. `proofHelp` then says what that is, and
       * the dialog throws without it.
       */
      proofOptional?: boolean;
      /**
       * Why the proof was refused, as one sentence. It is shown at the field,
       * focus moves to the field, and the dialog stays open. It is taken away
       * when the person changes the field.
       */
      proofError?: string | null;
      onConfirm: (proof: IdentityProof) => void | Promise<void>;
      confirmName?: never;
    };

export type ConfirmDialogProps = ConfirmDialogBaseProps & ConfirmDialogInput;

/**
 * The only dialog a page opens, apart from revealing a secret. It states the
 * consequence, shows the data it affects, and holds no form beyond the name to
 * type or the one proof of identity.
 */
export function ConfirmDialog({
  open,
  onOpenChange,
  title,
  consequence,
  affected,
  confirmLabel,
  cancelLabel = "Cancel",
  confirmName,
  proof,
  proofHelp,
  proofOptional = false,
  proofError,
  onConfirm,
  pending = false,
  destructive = true,
}: ConfirmDialogProps): React.JSX.Element {
  if (proofOptional && !proofHelp) {
    throw new Error(
      "A proof that may be left empty needs proofHelp, which says what is accepted in its place. See DESIGN.md."
    );
  }
  const inputId = useId();
  const affectedId = useId();
  const proofId = useId();
  const proofHelpId = useId();
  const proofErrorId = useId();
  const proofRef = useRef<HTMLInputElement>(null);
  const [typed, setTyped] = useState("");
  // The password is kept in this dialog's state while it is open, and cleared
  // when it closes. It is handed to `onConfirm` and to nothing else here.
  const [password, setPassword] = useState("");
  const [shownProofError, setShownProofError] = useState<string | null>(null);

  // The control that opened the dialog has the focus when it opens. Closing
  // the dialog hands the focus back to it, when it is still on the page. When
  // it is gone, as a deleted row's action is, the focus goes to the page's
  // heading, so it is never left on nothing.
  const opener = useRef<Element | null>(null);
  const wasOpen = useRef(false);
  if (open && !wasOpen.current && typeof document !== "undefined") {
    opener.current = document.activeElement;
  }
  wasOpen.current = open;

  useEffect(() => {
    if (!open) {
      setTyped("");
      setPassword("");
      setShownProofError(null);
    }
  }, [open]);

  // A refusal is said at the field it is about, and focus goes there. The
  // field cannot take focus while the request is still under way.
  useEffect(() => {
    setShownProofError(proofError ?? null);
  }, [proofError]);
  useEffect(() => {
    if (shownProofError && !pending) proofRef.current?.focus();
  }, [shownProofError, pending]);

  const confirm = () => {
    if (proof) void onConfirm({ password });
    else void onConfirm();
  };

  // The name is compared as it reads, without the spaces around it, and exactly
  // otherwise. An object with no name can never be confirmed by typing nothing.
  const expectedName = confirmName?.trim();
  const nameMatches =
    confirmName === undefined || (expectedName !== "" && typed.trim() === expectedName);

  const proofGiven = !proof || proofOptional || password !== "";

  return (
    <AlertDialog open={open} onOpenChange={onOpenChange}>
      <AlertDialogContent
        onCloseAutoFocus={(event) => {
          const control = opener.current;
          if (control instanceof HTMLElement && control !== document.body && control.isConnected) {
            event.preventDefault();
            control.focus();
            followOpener(control);
          } else if (focusPageStart()) {
            event.preventDefault();
          }
        }}
      >
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          <AlertDialogDescription>{consequence}</AlertDialogDescription>
        </AlertDialogHeader>

        {affected ? (
          <div className="grid min-w-0 gap-2">
            <p id={affectedId} className="text-sm font-medium">
              {affected.label}
            </p>
            <CodeValue value={affected.value} label={affected.label} labelledBy={affectedId} />
          </div>
        ) : null}

        {confirmName !== undefined ? (
          <FormField
            label={
              <span>
                Type <span className="font-mono">{confirmName}</span> to confirm.
              </span>
            }
            htmlFor={inputId}
            className="gap-2"
          >
            <Input
              id={inputId}
              value={typed}
              onChange={(event) => setTyped(event.target.value)}
              disabled={pending}
              autoComplete="off"
              spellCheck={false}
            />
          </FormField>
        ) : null}

        {proof ? (
          // design-system: allow field-wrapper because the error stands above the help line, so it is read first, and FormField puts the help first
          <Field className="gap-2">
            <FieldLabel htmlFor={proofId}>Your password</FieldLabel>
            <Input
              ref={proofRef}
              id={proofId}
              type="password"
              value={password}
              onChange={(event) => {
                setPassword(event.target.value);
                setShownProofError(null);
              }}
              onKeyDown={(event) => {
                // Enter in the field confirms, as it would submit a form.
                if (event.key !== "Enter" || pending || !proofGiven) return;
                event.preventDefault();
                confirm();
              }}
              disabled={pending}
              autoComplete="current-password"
              aria-invalid={!!shownProofError}
              aria-describedby={shownProofError ? `${proofErrorId} ${proofHelpId}` : proofHelpId}
            />
            {shownProofError ? <FieldError id={proofErrorId}>{shownProofError}</FieldError> : null}
            <FieldDescription id={proofHelpId}>
              {proofHelp ?? "Enter your password to confirm that it is you."}
            </FieldDescription>
          </Field>
        ) : null}

        <AlertDialogFooter>
          <AlertDialogCancel disabled={pending}>{cancelLabel}</AlertDialogCancel>
          <AlertDialogAction
            onClick={(event: MouseEvent<HTMLButtonElement>) => {
              // The caller closes the dialog once the action succeeds.
              event.preventDefault();
              confirm();
            }}
            disabled={pending || !nameMatches || !proofGiven}
            aria-busy={pending || undefined}
            className={
              destructive ? "bg-destructive hover:bg-destructive/90 focus:ring-destructive" : ""
            }
          >
            {pending ? <Spinner aria-hidden="true" /> : null}
            {confirmLabel}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
