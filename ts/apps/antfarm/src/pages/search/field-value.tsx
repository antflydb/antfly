import {
  Badge,
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  HighlightedCodeBlock,
} from "@antfly/design-system";
import { Check, ChevronRight, Copy } from "lucide-react";
import { useEffect, useRef, useState } from "react";

/** The most characters of a long text shown before "Show more". */
const LONG_TEXT = 200;
/** The most plain values of a list shown as badges. A longer list opens to show its items. */
const SHORT_LIST = 5;
/** An object with more fields than this, or a longer JSON text, opens to show its JSON. */
const SMALL_OBJECT = { fields: 3, characters: 200 };

function isVectorField(field: string): boolean {
  const name = field.toLowerCase();
  return name.includes("embedding") || name.includes("vector");
}

function isNumbers(value: unknown): value is number[] {
  return (
    Array.isArray(value) && value.length > 0 && value.every((item) => typeof item === "number")
  );
}

function isPlain(value: unknown): value is string | number | boolean {
  return typeof value === "string" || typeof value === "number" || typeof value === "boolean";
}

function webAddress(value: string): string | null {
  if (!value.startsWith("http://") && !value.startsWith("https://")) return null;
  try {
    return new URL(value).href;
  } catch {
    return null;
  }
}

function count(amount: number, noun: string): string {
  return `${amount.toLocaleString("en-US")} ${amount === 1 ? noun : `${noun}s`}`;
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

/** A list or an object that opens to show what it holds, under a line that says its size. */
function Opening({
  field,
  summary,
  copyText,
  children,
}: {
  field: string;
  summary: string;
  copyText: string;
  children: React.ReactNode;
}) {
  const [open, setOpen] = useState(false);
  return (
    <Collapsible open={open} onOpenChange={setOpen} className="flex min-w-0 flex-col gap-2">
      <span className="flex min-w-0 items-center gap-2">
        <CollapsibleTrigger asChild>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="group h-auto min-h-6 px-1 py-0.5 text-xs font-normal"
            aria-label={`${summary} in ${field}`}
          >
            <ChevronRight
              aria-hidden="true"
              className="transition-transform group-data-[state=open]:rotate-90"
            />
            {summary}
          </Button>
        </CollapsibleTrigger>
        <CopyField field={field} text={copyText} />
      </span>
      <CollapsibleContent className="min-w-0">{open ? children : null}</CollapsibleContent>
    </Collapsible>
  );
}

/** An image address drawn as its picture. A picture that does not load is left out. */
function Thumbnail({ address, small }: { address: string; small: boolean }) {
  const [failed, setFailed] = useState(false);
  if (failed) return null;
  return (
    <img
      src={address}
      alt=""
      className={`${small ? "size-8" : "size-12"} shrink-0 rounded-md border object-cover`}
      onError={() => setFailed(true)}
    />
  );
}

/**
 * One value of a document, drawn by what it is: a vector by its length, an
 * address as a link with its picture when it is an image, a long text cut
 * with "Show more", a short list as badges, and a longer list or a larger
 * object behind a line that opens it. `compact` is what a table cell holds.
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
        {`Vector of ${count(vector.length, "number")}`}
      </span>
    );
  }

  if (typeof value === "string") {
    const address = webAddress(value);
    if (address) {
      const image = /\.(jpg|jpeg|png|gif|webp|svg)$/i.test(new URL(address).pathname);
      return (
        <span className="flex min-w-0 items-center gap-2">
          {image ? <Thumbnail address={address} small={compact} /> : null}
          <a
            href={address}
            target="_blank"
            rel="noopener noreferrer"
            className="min-w-0 truncate text-sm leading-6 text-primary underline-offset-4 hover:underline"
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
              className="h-auto min-h-6 p-0 text-xs"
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

  if (Array.isArray(value)) {
    if (value.length === 0)
      return <span className="text-sm text-muted-foreground">Empty list</span>;
    if (value.every(isPlain) && value.length <= SHORT_LIST) {
      return (
        <ul aria-label={field} className="flex min-w-0 flex-wrap gap-1">
          {value.map((item, index) => (
            // biome-ignore lint/suspicious/noArrayIndexKey: a list may hold the same value twice
            <li key={index} className="min-w-0">
              <Badge className="max-w-full truncate font-normal">{String(item)}</Badge>
            </li>
          ))}
        </ul>
      );
    }
    if (compact) {
      return <span className="text-sm text-muted-foreground">{count(value.length, "item")}</span>;
    }
    return (
      <Opening
        field={field}
        summary={`List of ${count(value.length, "item")}`}
        copyText={fieldValueText(value)}
      >
        <ol className="flex min-w-0 flex-col gap-2 border-l border-border pl-3">
          {value.map((item, index) => (
            // biome-ignore lint/suspicious/noArrayIndexKey: an item is known by its position
            <li key={index} className="flex min-w-0 items-start gap-2">
              <span className="shrink-0 font-mono text-xs text-muted-foreground">{index + 1}</span>
              <span className="min-w-0 flex-1">
                <FieldValue field={`${field} ${index + 1}`} value={item} compact />
              </span>
            </li>
          ))}
        </ol>
      </Opening>
    );
  }

  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length === 0) {
    return <span className="text-sm text-muted-foreground">Empty object</span>;
  }
  const json = fieldValueText(value);
  if (compact) {
    return (
      <span className="line-clamp-2 font-mono text-xs break-all">{JSON.stringify(value)}</span>
    );
  }
  if (entries.length <= SMALL_OBJECT.fields && json.length <= SMALL_OBJECT.characters) {
    return (
      <dl className="flex min-w-0 flex-col gap-1 border-l border-border pl-3">
        {entries.map(([key, entry]) => (
          <div key={key} className="flex min-w-0 flex-wrap items-baseline gap-x-2">
            <dt className="font-mono text-xs text-muted-foreground">{key}</dt>
            <dd className="min-w-0">
              <FieldValue field={`${field}.${key}`} value={entry} compact />
            </dd>
          </div>
        ))}
      </dl>
    );
  }
  return (
    <Opening
      field={field}
      summary={`Object with ${count(entries.length, "field")}`}
      copyText={json}
    >
      <HighlightedCodeBlock
        code={json}
        language="json"
        size="sm"
        copyable={false}
        wrap
        contentClassName="max-h-64"
      />
    </Opening>
  );
}
