import { CodeBlock, CodeBlockContent } from "@antfly/design-system";

/**
 * A workbench result drawn as JSON. The result's own "Copy" button copies the
 * same text, so the code carries no copy button of its own.
 */
export function ResultJson({ value, label }: { value: string; label: string }) {
  return (
    <CodeBlock>
      <CodeBlockContent
        role="group"
        aria-label={label}
        wrap
        className="max-h-[32rem] px-3 py-2 break-all"
      >
        {value}
      </CodeBlockContent>
    </CodeBlock>
  );
}
