"use client";

import { Check, Copy } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { CodeBlock, CodeBlockContent } from "@/components/ui/code-block";
import { cn } from "@/lib/utils";
import { midSentence } from "./format";

export interface CopyValueProps {
  /** The data to show and copy: an ID, URL, table name or version. */
  value: string;
  /** Names the value for assistive technology: "Copy {label}". */
  label: string;
}

/** Copies text and reports "copied" for two seconds. */
export function useCopy(value: string): { copied: boolean; copy: () => Promise<void> } {
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => {
    return () => {
      if (timer.current) clearTimeout(timer.current);
    };
  }, []);

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(value);
    } catch {
      return;
    }
    setCopied(true);
    if (timer.current) clearTimeout(timer.current);
    timer.current = setTimeout(() => setCopied(false), 2000);
  };

  return { copied, copy };
}

/** The copy control alone, for a value the page already shows beside it. */
export function CopyControl({ value, label }: CopyValueProps): React.JSX.Element {
  const { copied, copy } = useCopy(value);

  return (
    <>
      <Button
        type="button"
        variant="ghost"
        size="icon-xs"
        className="shrink-0"
        onClick={copy}
        aria-label={`Copy ${label}`}
      >
        {copied ? <Check aria-hidden="true" /> : <Copy aria-hidden="true" />}
      </Button>
      <span role="status" className="sr-only">
        {copied ? `Copied ${label}` : ""}
      </span>
    </>
  );
}

/** A value in the mono face with its copy control. */
export function CopyValue({ value, label }: CopyValueProps): React.JSX.Element {
  return (
    <span className="inline-flex max-w-full min-w-0 items-center gap-1">
      <code className="min-w-0 truncate font-mono text-sm">{value}</code>
      <CopyControl value={value} label={label} />
    </span>
  );
}

export interface CodeValueProps {
  /** Text that must be readable in full: a secret, or a JSON filter. */
  value: string;
  /** Names the value: the button reads "Copy {label}". */
  label: string;
  /** The element that already names the value on the page, when there is one. */
  labelledBy?: string;
  /**
   * What the value is called on the button, when its label in lower case
   * would misspell it: "JSON". The button then reads "Copy JSON".
   */
  copyName?: string;
  /**
   * True for a block a person reads at length, as a workbench's request and
   * response are: it is twice as tall before it scrolls.
   */
  tall?: boolean;
}

/**
 * A value shown whole in a code block, with a copy button that has a visible
 * label. Used where a value is too long or too important to cut to one line.
 * The block is the design system's code block. Its own copy control is an
 * icon that shows on hover, so the labelled button stands under it instead.
 */
export function CodeValue({
  value,
  label,
  labelledBy,
  copyName,
  tall = false,
}: CodeValueProps): React.JSX.Element {
  const { copied, copy } = useCopy(value);
  const name = copyName ?? midSentence(label);

  return (
    <div className="flex min-w-0 flex-col items-start gap-2">
      <CodeBlock>
        <CodeBlockContent
          role="group"
          aria-label={labelledBy ? undefined : label}
          aria-labelledby={labelledBy}
          wrap
          className={cn(tall ? "max-h-[32rem]" : "max-h-64", "px-3 py-2 break-all")}
        >
          {value}
        </CodeBlockContent>
      </CodeBlock>
      <Button type="button" variant="outline" size="sm" onClick={copy}>
        {copied ? "Copied" : `Copy ${name}`}
      </Button>
      <span role="status" className="sr-only">
        {copied ? `Copied ${name}` : ""}
      </span>
    </div>
  );
}
