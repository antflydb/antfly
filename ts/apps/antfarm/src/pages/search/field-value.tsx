import { Button } from "@antfly/design-system";
import { Check, Copy } from "lucide-react";
import { useEffect, useRef, useState } from "react";

/** The most characters of a long text shown before "Show more". */
const LONG_TEXT = 200;

function isVectorField(field: string): boolean {
  const name = field.toLowerCase();
  return name.includes("embedding") || name.includes("vector");
}

function isNumbers(value: unknown): value is number[] {
  return (
    Array.isArray(value) && value.length > 0 && value.every((item) => typeof item === "number")
  );
}

function webAddress(value: string): string | null {
  if (!value.startsWith("http://") && !value.startsWith("https://")) return null;
  try {
    return new URL(value).href;
  } catch {
    return null;
  }
}

/** What a value copies as: text as it is, anything else as JSON. */
export function fieldValueText(value: unknown): string {
  if (typeof value === "string") return value;
  return JSON.stringify(value, null, 2) ?? "";
}

function CopyField({ field, text }: { field: string; text: string }) {
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => void (timer.current && clearTimeout(timer.current)), []);
  return (
    <>
      <Button
        type="button"
        variant="ghost"
        size="icon-xs"
        className="shrink-0"
        aria-label={`Copy ${field}`}
        onClick={async () => {
          try {
            await navigator.clipboard.writeText(text);
          } catch {
            return;
          }
          setCopied(true);
          if (timer.current) clearTimeout(timer.current);
          timer.current = setTimeout(() => setCopied(false), 2000);
        }}
      >
        {copied ? <Check aria-hidden="true" /> : <Copy aria-hidden="true" />}
      </Button>
      <span role="status" className="sr-only">
        {copied ? `Copied ${field}` : ""}
      </span>
    </>
  );
}

/**
 * One value of a document, drawn by what it is: a vector by its length, an
 * address as a link, a long text cut with "Show more", a list or an object as
 * JSON. `compact` is the one line a table cell holds.
 */
export function FieldValue({
  field,
  value,
  compact = false,
}: {
  field: string;
  value: unknown;
  compact?: boolean;
}) {
  const [open, setOpen] = useState(false);

  if (value === null || value === undefined) {
    return <span className="text-sm text-muted-foreground">No value</span>;
  }
  if (typeof value === "boolean")
    return <span className="text-sm">{value ? "True" : "False"}</span>;
  if (typeof value === "number") {
    return <span className="font-mono text-sm">{value.toLocaleString("en-US")}</span>;
  }

  let vector: number[] | null = isNumbers(value) && isVectorField(field) ? value : null;
  if (typeof value === "string" && isVectorField(field) && value.startsWith("[")) {
    try {
      const parsed: unknown = JSON.parse(value);
      if (isNumbers(parsed)) vector = parsed;
    } catch {
      // The text is shown as text.
    }
  }
  if (vector) {
    return (
      <span className="text-sm text-muted-foreground">
        {`Vector of ${vector.length.toLocaleString("en-US")} numbers`}
      </span>
    );
  }

  if (typeof value === "string") {
    const address = webAddress(value);
    if (address) {
      const image = /\.(jpg|jpeg|png|gif|webp|svg)$/i.test(new URL(address).pathname);
      return (
        <span className="flex min-w-0 items-center gap-2">
          {image && !compact ? (
            <img
              src={address}
              alt=""
              className="size-12 shrink-0 rounded-md border object-cover"
              onError={(event) => {
                event.currentTarget.style.display = "none";
              }}
            />
          ) : null}
          <a
            href={address}
            target="_blank"
            rel="noopener noreferrer"
            className="min-w-0 truncate text-sm text-primary underline-offset-4 hover:underline"
          >
            {value}
          </a>
          {compact ? null : <CopyField field={field} text={value} />}
        </span>
      );
    }
    if (compact) return <span className="line-clamp-2 text-sm break-words">{value}</span>;
    const long = value.length > LONG_TEXT;
    return (
      <span className="flex min-w-0 items-start gap-2">
        <span className="flex min-w-0 flex-col items-start gap-1">
          <span className="text-sm break-words whitespace-pre-wrap">
            {long && !open ? `${value.slice(0, LONG_TEXT)}…` : value}
          </span>
          {long ? (
            <Button
              type="button"
              variant="link"
              size="sm"
              className="h-auto p-0 text-xs"
              aria-label={`${open ? "Show less" : "Show more"} of ${field}`}
              onClick={() => setOpen(!open)}
            >
              {open ? "Show less" : "Show more"}
            </Button>
          ) : null}
        </span>
        <CopyField field={field} text={value} />
      </span>
    );
  }

  const json = fieldValueText(value);
  if (compact) {
    return (
      <span className="line-clamp-2 font-mono text-xs break-all">{JSON.stringify(value)}</span>
    );
  }
  return (
    <span className="flex min-w-0 items-start gap-2">
      <pre
        // biome-ignore lint/a11y/noNoninteractiveTabindex: a long value scrolls, so it must be reachable by keyboard
        tabIndex={0}
        role="group"
        aria-label={field}
        className="max-h-48 min-w-0 flex-1 overflow-auto rounded-md border bg-muted/30 px-3 py-2 font-mono text-xs break-all whitespace-pre-wrap"
      >
        {json}
      </pre>
      <CopyField field={field} text={json} />
    </span>
  );
}
