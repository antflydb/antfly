import { cn } from "@/lib/utils";

/** One marked stretch of a text. */
export interface HighlightedSpan {
  /** Where the span starts, as a character offset into the text. */
  start: number;
  /** Where it ends, as the offset of the character after its last. */
  end: number;
  /**
   * The kind of thing the span is, when spans are of several kinds: "Person",
   * "Place". Spans of one kind share a color, and the legend lists the kinds.
   */
  label?: string;
}

export interface HighlightedTextProps {
  /** The text the spans are marked in. */
  text: string;
  /** The spans. One that starts inside an earlier one is cut to start where that one ends. */
  spans: HighlightedSpan[];
  /** What one span is, lower case: "chunk", "entity". */
  noun: string;
  className?: string;
}

/**
 * The tints a span takes, from the chart colors of the theme. The text keeps
 * its own color over them, in light and in dark.
 */
const tints = [
  { band: "bg-chart-1/20", swatch: "bg-chart-1" },
  { band: "bg-chart-2/20", swatch: "bg-chart-2" },
  { band: "bg-chart-4/25", swatch: "bg-chart-4" },
  { band: "bg-chart-6/25", swatch: "bg-chart-6" },
  { band: "bg-chart-5/25", swatch: "bg-chart-5" },
  { band: "bg-chart-3/40", swatch: "bg-chart-3" },
] as const;

function tintAt(index: number): (typeof tints)[number] {
  return tints[index % tints.length] ?? tints[0];
}

interface Piece {
  /** The place of the span among the spans that are drawn, from 1. Zero for text between spans. */
  number: number;
  text: string;
  label?: string;
}

/** The text cut into its spans and what lies between them, in reading order. */
function piecesOf(text: string, spans: HighlightedSpan[]): Piece[] {
  const pieces: Piece[] = [];
  let at = 0;
  let number = 0;
  for (const span of [...spans].sort((a, b) => a.start - b.start)) {
    const start = Math.max(at, Math.max(0, span.start));
    const end = Math.min(text.length, span.end);
    if (end <= start) continue;
    if (start > at) pieces.push({ number: 0, text: text.slice(at, start) });
    number += 1;
    pieces.push({ number, text: text.slice(start, end), label: span.label });
    at = end;
  }
  if (at < text.length) pieces.push({ number: 0, text: text.slice(at) });
  return pieces;
}

/**
 * A text with stretches of it marked: the chunks it was cut into, or the
 * entities found in it. Every span carries its number, so none is told apart
 * by color alone. Spans with a `label` are colored by kind, and the legend
 * lists each kind with the numbers of its spans. Spans with no label take
 * turns between two tints, so neighbors can be told apart.
 */
export function HighlightedText({
  text,
  spans,
  noun,
  className,
}: HighlightedTextProps): React.JSX.Element {
  const pieces = piecesOf(text, spans);
  const marked = pieces.filter((piece) => piece.number > 0);
  const kinds = [...new Set(marked.flatMap((piece) => (piece.label ? [piece.label] : [])))];
  const tintOf = (piece: Piece) =>
    piece.label ? tintAt(kinds.indexOf(piece.label)) : tintAt((piece.number - 1) % 2);

  return (
    <figure className={cn("flex min-w-0 flex-col gap-2", className)} data-slot="highlighted-text">
      <p className="rounded-md border p-3 text-sm leading-7 break-words whitespace-pre-wrap text-foreground">
        {pieces.map((piece, index) =>
          piece.number === 0 ? (
            // biome-ignore lint/suspicious/noArrayIndexKey: the pieces of one text keep their order
            <span key={`text-${index}`}>{piece.text}</span>
          ) : (
            <mark
              key={`span-${piece.number}`}
              className={cn(
                "rounded-sm box-decoration-clone py-0.5 text-foreground",
                tintOf(piece).band
              )}
              data-slot="highlighted-span"
            >
              <sup className="px-0.5 font-mono text-[10px] font-medium select-none">
                <span className="sr-only">
                  {piece.label ? `${piece.label}, ${noun} ` : `${noun} `}
                </span>
                {piece.number}
              </sup>
              {piece.text}
            </mark>
          )
        )}
      </p>
      <figcaption className="text-xs text-muted-foreground" data-slot="highlighted-text-legend">
        {kinds.length > 0 ? (
          <ul aria-label="Legend" className="flex flex-wrap gap-x-4 gap-y-1">
            {kinds.map((kind, index) => (
              <li key={kind} className="inline-flex items-center gap-1.5">
                <span
                  aria-hidden="true"
                  className={cn("size-2 rounded-full", tintAt(index).swatch)}
                />
                <span className="font-medium text-foreground">{kind}</span>
                <span className="tabular-nums">
                  {marked
                    .filter((piece) => piece.label === kind)
                    .map((piece) => piece.number)
                    .join(", ")}
                </span>
              </li>
            ))}
          </ul>
        ) : (
          `Each band is one ${noun}, numbered in order.`
        )}
      </figcaption>
    </figure>
  );
}
