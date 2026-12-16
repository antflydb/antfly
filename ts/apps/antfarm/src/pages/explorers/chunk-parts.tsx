/**
 * The chunks of one text, drawn for the Chunking explorer and for Chunk text:
 * as a table, and as the text with each chunk marked above the chunks listed
 * in the tints of their bands.
 */

import { HighlightedText, RecordsTable } from "@antfly/design-system/console";
import { type Chunk, type ChunkedDocument, chunkNumbers } from "@/lib/explorers";

/** The two tints HighlightedText gives unlabeled spans in turn, so a chunk's number matches its band. */
const BANDS = ["bg-chart-1/20", "bg-chart-2/20"] as const;

export function ChunkTable({ document }: { document: ChunkedDocument }) {
  return (
    <RecordsTable<Chunk & { at: number }>
      label={`Chunks of ${document.key || "the text"}`}
      rows={document.chunks.map((chunk, at) => ({ ...chunk, at }))}
      rowKey={(chunk) => `${chunk.at}`}
      columns={[
        { header: "Chunk", cell: (chunk) => chunk.at + 1 },
        { header: "Tokens", align: "end", cell: (chunk) => `About ${chunk.tokens}` },
        {
          header: "Characters",
          cell: (chunk) => (
            <span className="font-mono text-xs tabular-nums">
              {chunk.start} to {chunk.end}
            </span>
          ),
        },
        {
          header: "Text",
          cell: (chunk) => (
            <span className="line-clamp-3 max-w-xl min-w-64 whitespace-normal text-xs">
              {chunk.text}
            </span>
          ),
        },
      ]}
    />
  );
}

/**
 * A text with each chunk marked and numbered where it starts, and under it
 * the chunks, each numbered in the tint of its band.
 */
export function ChunkText({ document }: { document: ChunkedDocument }) {
  const numbers = chunkNumbers(document);
  return (
    <div className="flex flex-col gap-3">
      <div className="max-h-96 overflow-y-auto">
        <HighlightedText
          text={document.text}
          spans={document.chunks.map((chunk) => ({ start: chunk.start, end: chunk.end }))}
          noun="chunk"
        />
      </div>
      <ol
        aria-label={`Chunks of ${document.key || "the text"}`}
        className="flex flex-col divide-y divide-border border-y border-border"
      >
        {document.chunks.map((chunk, at) => {
          const number = numbers[at] ?? null;
          return (
            <li
              key={`${chunk.id}:${chunk.start}:${chunk.end}`}
              className="flex flex-col gap-1 py-2"
            >
              <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs">
                <span
                  className={`rounded px-1.5 py-0.5 text-sm font-medium text-foreground ${
                    number === null ? "" : BANDS[(number - 1) % 2]
                  }`}
                >
                  Chunk {at + 1}
                </span>
                <span className="text-muted-foreground">About {chunk.tokens} tokens</span>
                <span className="font-mono tabular-nums text-muted-foreground">
                  Characters {chunk.start} to {chunk.end}
                </span>
                {number === null ? (
                  <span className="text-muted-foreground">Inside the chunk before it</span>
                ) : null}
              </div>
              <p className="line-clamp-3 whitespace-pre-wrap text-xs text-foreground">
                {chunk.text}
              </p>
            </li>
          );
        })}
      </ol>
    </div>
  );
}
