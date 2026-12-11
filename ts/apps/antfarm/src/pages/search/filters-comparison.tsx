import {
  CodeBlock,
  CodeBlockActions,
  CodeBlockContent,
  CodeBlockCopyButton,
  CodeBlockLine,
  useHighlightedCode,
} from "@antfly/design-system";
import { useId } from "react";

/** One side of the comparison. A line the other side does not have is marked. */
function Side({
  title,
  code,
  otherLines,
  mark,
  note,
}: {
  title: string;
  code: string;
  otherLines: Set<string>;
  mark: "added" | "removed";
  note?: string;
}) {
  const titleId = useId();
  const highlighted = useHighlightedCode(code, "json");
  const raw = code.split("\n");
  // The plain lines are shown until the highlighter has loaded.
  const lines = highlighted.length === raw.length ? highlighted : raw;
  return (
    <div className="flex min-w-0 flex-col gap-1.5">
      <h4 id={titleId} className="text-xs font-medium text-muted-foreground">
        {title}
      </h4>
      <CodeBlock size="sm">
        <CodeBlockActions>
          <CodeBlockCopyButton value={code} aria-label={`Copy ${title.toLowerCase()}`} />
        </CodeBlockActions>
        <CodeBlockContent className="max-h-64" aria-labelledby={titleId} role="group">
          {lines.map((line, index) => (
            <CodeBlockLine
              // biome-ignore lint/suspicious/noArrayIndexKey: a line is known by its position
              key={index}
              variant={otherLines.has(raw[index] ?? "") ? "default" : mark}
            >
              {line}
            </CodeBlockLine>
          ))}
        </CodeBlockContent>
      </CodeBlock>
      {note ? <p className="text-xs text-muted-foreground">{note}</p> : null}
    </div>
  );
}

/**
 * The filters the search has now beside the filters a model wrote: side by
 * side where there is room, and one above the other at phone width. A line
 * that is on one side alone is marked with a minus or a plus.
 */
export function FiltersComparison({
  current,
  proposed,
}: {
  /** The filters of the form as the API takes them, or null when it has none. */
  current: Record<string, unknown> | null;
  proposed: Record<string, unknown>;
}) {
  const currentCode = JSON.stringify(current ?? {}, null, 2);
  const proposedCode = JSON.stringify(proposed, null, 2);
  return (
    <div className="grid grid-cols-1 gap-3 sm:grid-cols-2" data-slot="filters-comparison">
      <Side
        title="Current filters"
        code={currentCode}
        otherLines={new Set(proposedCode.split("\n"))}
        mark="removed"
        note={current ? undefined : "The search has no filters now."}
      />
      <Side
        title="Proposed filters"
        code={proposedCode}
        otherLines={new Set(currentCode.split("\n"))}
        mark="added"
      />
    </div>
  );
}
