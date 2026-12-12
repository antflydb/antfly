import { StatusDot, type StatusDotKind } from "@/components/ui/status-dot";

export type StatusKind = StatusDotKind;

export interface StatusValue {
  kind: StatusKind;
  /** One word, sentence case. */
  label: string;
}

/** A status is a colored dot and one word. The word carries the meaning. */
export function StatusLabel({ kind, label }: StatusValue): React.JSX.Element {
  return (
    <span className="inline-flex items-center whitespace-nowrap text-sm" data-status={kind}>
      <StatusDot kind={kind} />
      {label}
    </span>
  );
}
