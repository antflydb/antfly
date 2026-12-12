"use client";

import { type ReactNode, useId } from "react";
import { ActionButton, type PageAction, readSections, type SectionName } from "./page-parts";

export interface DangerActionProps {
  /** Names the action and the noun: "Delete table". */
  title: string;
  /** One sentence stating what is lost or cut off. */
  consequence: string;
  /** The button. It opens a ConfirmDialog. */
  action: PageAction;
}

/** One irreversible action: its title, its consequence and its button. */
export function DangerAction({ title, consequence, action }: DangerActionProps): React.JSX.Element {
  return (
    <li className="flex flex-wrap items-start justify-between gap-x-6 gap-y-3 border-b border-destructive/20 p-4 last:border-0">
      <div className="flex min-w-0 max-w-xl flex-col gap-1">
        <h3 className="text-sm font-medium text-foreground">{title}</h3>
        <p className="text-sm text-muted-foreground">{consequence}</p>
      </div>
      <ActionButton action={action} variant="danger" />
    </li>
  );
}
DangerAction.consoleSection = "danger-action" as SectionName;

export interface DangerProps {
  /** DangerAction rows only. */
  children: ReactNode;
}

/**
 * Irreversible actions. Always the last section of the page that carries it.
 * Renders nothing when it has no actions.
 */
export function Danger({ children }: DangerProps): React.JSX.Element | null {
  const headingId = useId();
  const actions = readSections(children, "Danger", ["danger-action"]);
  if (actions.length === 0) return null;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3">
      <h2 id={headingId} className="font-sans text-base font-medium text-foreground">
        Danger zone
      </h2>
      <ul className="rounded-md border border-destructive/40">
        {actions.map((action) => action.element)}
      </ul>
    </section>
  );
}
Danger.consoleSection = "danger" as SectionName;
