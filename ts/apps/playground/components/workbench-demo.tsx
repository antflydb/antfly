"use client";

import { Input, Label, Textarea } from "@antfly/design-system";
import {
  type ConsoleLinkProps,
  ConsoleProvider,
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import Link from "next/link";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import type { WORKBENCH_DEMOS } from "@/lib/workbench-demos";

type DemoLayout = (typeof WORKBENCH_DEMOS)[number]["layout"];

function RouterLink({ href, ...props }: ConsoleLinkProps) {
  return <Link href={href} {...props} />;
}

/** The view the address names, and the address of this page with a view chosen. */
function useView(first: string) {
  const pathname = usePathname();
  const params = useSearchParams();
  const view = params.get("view") ?? first;
  const hrefFor = useCallback(
    (value: string) => (value === first ? pathname : `${pathname}?view=${value}`),
    [pathname, first]
  );
  return { view, hrefFor };
}

/** A run that takes a moment and can be stopped. */
function useFakeRun() {
  const [running, setRunning] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const cancel = useCallback(() => {
    if (timer.current) clearTimeout(timer.current);
    timer.current = null;
    setRunning(false);
  }, []);
  const start = useCallback(
    (done: () => void, after = 600) => {
      cancel();
      setRunning(true);
      timer.current = setTimeout(() => {
        timer.current = null;
        setRunning(false);
        done();
      }, after);
    },
    [cancel]
  );
  useEffect(() => cancel, [cancel]);
  return { running, start, cancel };
}

// Beside: text cut into chunks as the person types

const SAMPLES = [
  {
    name: "Field notes",
    description: "Three short paragraphs about a walk.",
    text: "The trail starts at the river and climbs for an hour. Water is scarce after the first bridge, so fill up there.\n\nThe ridge is open to the wind. On a clear day the whole valley is in view, and the path is easy to follow.\n\nThe way down is steep and loose. Allow more time than the way up took.",
  },
  {
    name: "Contract clause",
    description: "One long numbered clause with few breaks.",
    text: "1.1 The supplier delivers the goods to the address named in the order within thirty days of the order date, unless the parties have agreed another date in writing, in which case that date applies and the supplier tells the buyer at once of anything that may delay delivery beyond it.",
  },
];

interface Chunk {
  start: number;
  end: number;
  text: string;
}

interface Chunked {
  text: string;
  size: number;
  chunks: Chunk[];
  took: string;
}

/** Cuts text into pieces of about `size` characters, at the end of a word. */
function chunk(text: string, size: number): Chunk[] {
  const chunks: Chunk[] = [];
  let start = 0;
  while (start < text.length) {
    let end = Math.min(text.length, start + size);
    if (end < text.length) {
      const space = text.lastIndexOf(" ", end);
      if (space > start) end = space + 1;
    }
    chunks.push({ start, end, text: text.slice(start, end) });
    start = end;
  }
  return chunks;
}

function ChunkViews({ result, view }: { result: Chunked; view: string }) {
  if (view === "table") {
    return (
      <RecordsTable<Chunk & { at: number }>
        label="Chunks"
        rows={result.chunks.map((piece, at) => ({ ...piece, at: at + 1 }))}
        rowKey={(row) => `${row.at}`}
        columns={[
          { header: "Chunk", cell: (row) => row.at },
          { header: "Characters", cell: (row) => `${row.start} to ${row.end}` },
          { header: "Text", cell: (row) => <span className="whitespace-normal">{row.text}</span> },
        ]}
      />
    );
  }
  return (
    <div className="flex flex-col gap-2">
      <p className="text-xs text-muted-foreground">
        Each band is one chunk, numbered in order. Sizes are in characters, and the Table view lists
        them.
      </p>
      <p className="rounded-md border p-3 text-sm leading-7 whitespace-pre-wrap">
        {result.chunks.map((piece, at) => (
          <span
            key={piece.start}
            // Neighbouring chunks take turns between two tints of the text color.
            style={{
              backgroundColor: `color-mix(in oklab, currentColor ${at % 2 === 0 ? 8 : 20}%, transparent)`,
            }}
          >
            <sup className="px-0.5 font-mono text-[10px]">{at + 1}</sup>
            {piece.text}
          </span>
        ))}
      </p>
    </div>
  );
}

function BesideDemo() {
  const [text, setText] = useState("");
  const [size, setSize] = useState(80);
  const [result, setResult] = useState<Chunked>();
  const [kept, setKept] = useState<Chunked | null>(null);
  const { running, start, cancel } = useFakeRun();
  const { view, hrefFor } = useView("text");
  const textId = useId();
  const sizeId = useId();

  const request = useMemo(() => JSON.stringify({ text, size }, null, 2), [text, size]);
  const run = () => {
    const started = performance.now();
    start(() => {
      const chunks = chunk(text, size);
      setResult({ text, size, chunks, took: `${Math.round(performance.now() - started)} ms` });
    });
  };
  const reset = () => {
    cancel();
    setText("");
    setSize(80);
    setResult(undefined);
    setKept(null);
  };
  const sums = (run: Chunked) => `${run.text.length} characters, size ${run.size}`;

  return (
    <WorkbenchPage
      title="Chunk text"
      description="Cut a text into chunks and see where each one starts and ends."
      samples={SAMPLES.map((sample) => ({
        name: sample.name,
        description: sample.description,
        onSelect: () => setText(sample.text),
      }))}
      reset={{ label: "Reset request", onSelect: reset }}
      run={{
        on: "typing",
        request,
        running,
        needs: text.trim() ? null : "Enter a text, or load a sample.",
      }}
      onRun={run}
      onCancel={cancel}
    >
      <WorkbenchRequest>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={textId}>Text</Label>
          <Textarea
            id={textId}
            rows={8}
            value={text}
            onChange={(event) => setText(event.target.value)}
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={sizeId}>Chunk size: {size} characters</Label>
          <input
            id={sizeId}
            type="range"
            min={20}
            max={200}
            step={10}
            value={size}
            onChange={(event) => setSize(Number(event.target.value))}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Chunks"
        before="Chunking shows the text with each chunk marked, and the chunks as a table."
        summary={result ? `${result.chunks.length} chunks in ${result.took}.` : undefined}
        ran={
          result
            ? {
                count: { label: "Chunks", value: `${result.chunks.length}` },
                time: result.took,
              }
            : undefined
        }
        views={{
          value: view,
          options: [
            { value: "text", label: "Text" },
            { value: "table", label: "Table" },
          ],
          hrefFor,
        }}
        raw={{
          request: text.trim() ? request : null,
          response: result ? JSON.stringify(result.chunks, null, 2) : null,
        }}
        copy={
          result
            ? { label: "Copy chunks", value: result.chunks.map((piece) => piece.text).join("\n") }
            : undefined
        }
        keep={{
          request: result ? sums(result) : "",
          kept: kept
            ? {
                request: sums(kept),
                summary: `${kept.chunks.length} chunks.`,
                children: <ChunkViews result={kept} view={view} />,
              }
            : null,
          onKeep: () => setKept(result ?? null),
          onStop: () => setKept(null),
        }}
      >
        {result ? <ChunkViews result={result} view={view} /> : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

// Stacked: a statement, run or explained

const PLANETS = [
  { name: "Mercury", moons: 0, day: "1,408 hours" },
  { name: "Venus", moons: 0, day: "5,832 hours" },
  { name: "Earth", moons: 1, day: "24 hours" },
  { name: "Mars", moons: 2, day: "25 hours" },
];

type Answer =
  | { kind: "rows"; rows: typeof PLANETS; took: string }
  | { kind: "plan"; plan: string; took: string };

function StackedDemo() {
  const [statement, setStatement] = useState("SELECT name, moons, day FROM planets LIMIT 4");
  const [answer, setAnswer] = useState<Answer>();
  const [failure, setFailure] = useState<string | null>(null);
  const [explaining, setExplaining] = useState(false);
  const { running, start, cancel } = useFakeRun();
  const { view, hrefFor } = useView("table");
  const statementId = useId();

  const send = (explain: boolean) => {
    setFailure(null);
    setExplaining(explain);
    start(() => {
      setExplaining(false);
      if (!/^\s*select\b/i.test(statement)) {
        setAnswer(undefined);
        setFailure(
          JSON.stringify(
            { code: "42601", message: "This demo reads statements that begin with SELECT." },
            null,
            2
          )
        );
        return;
      }
      setAnswer(
        explain
          ? { kind: "plan", plan: "Limit 4\n  Scan planets (4 rows)", took: "2 ms" }
          : { kind: "rows", rows: PLANETS, took: "3 ms" }
      );
    });
  };

  return (
    <WorkbenchPage
      title="Statements"
      description="Run one statement against a table of planets. Begin one with another word to see a refusal."
      layout="stacked"
      reset={{
        label: "Reset statement",
        onSelect: () => {
          cancel();
          setStatement("");
          setAnswer(undefined);
          setFailure(null);
        },
      }}
      run={{
        label: "Run statement",
        running: running && !explaining,
        needs: statement.trim() ? null : "Enter a statement.",
        also: [
          {
            label: "Explain statement",
            onRun: () => send(true),
            running: running && explaining,
          },
        ],
      }}
      onRun={() => send(false)}
      onCancel={cancel}
    >
      <WorkbenchRequest>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={statementId}>Statement</Label>
          <Textarea
            id={statementId}
            rows={6}
            className="font-mono"
            spellCheck={false}
            value={statement}
            onChange={(event) => setStatement(event.target.value)}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        before="Running a statement shows its rows. Explaining it shows how it would be run."
        summary={
          answer
            ? answer.kind === "rows"
              ? `${answer.rows.length} rows in ${answer.took}.`
              : `Plan in ${answer.took}.`
            : undefined
        }
        ran={
          answer
            ? {
                count:
                  answer.kind === "rows"
                    ? { label: "Rows", value: `${answer.rows.length}` }
                    : undefined,
                time: answer.took,
              }
            : undefined
        }
        error={
          failure
            ? {
                title: "Unable to run this statement",
                message: "The server refused it. Its message is shown below.",
                data: { label: "Server message", value: failure },
              }
            : null
        }
        views={{ value: view, options: [{ value: "table", label: "Table" }], hrefFor }}
        raw={{
          request: statement.trim() ? statement : null,
          response: answer ? JSON.stringify(answer, null, 2) : null,
        }}
      >
        {answer ? (
          answer.kind === "rows" ? (
            <RecordsTable
              label="Rows"
              rows={answer.rows}
              rowKey={(row) => row.name}
              columns={[
                { header: "name", cell: (row) => row.name },
                { header: "moons", cell: (row) => row.moons },
                { header: "day", cell: (row) => row.day },
              ]}
            />
          ) : (
            <pre className="rounded-md border p-3 font-mono text-sm">{answer.plan}</pre>
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

// Conversation: turns first, the question under them

interface Turn {
  id: number;
  question: string;
  answer: string;
}

const REPLY =
  "This answer is made up in the browser. It arrives a few words at a time, the way an answer from a model does, and the page follows it.";

function ConversationDemo() {
  const [question, setQuestion] = useState("");
  const [topic, setTopic] = useState("Planets");
  const [turns, setTurns] = useState<Turn[]>([]);
  const [running, setRunning] = useState(false);
  const timer = useRef<ReturnType<typeof setInterval> | null>(null);
  const questionId = useId();
  const topicId = useId();

  const stop = useCallback(() => {
    if (timer.current) clearInterval(timer.current);
    timer.current = null;
    setRunning(false);
  }, []);
  useEffect(() => stop, [stop]);

  const ask = () => {
    const asking = question.trim();
    if (!asking) return;
    const id = Date.now();
    const words = `About ${topic.toLowerCase()}: ${REPLY}`.split(" ");
    let shown = 0;
    setQuestion("");
    setRunning(true);
    setTurns((current) => [...current, { id, question: asking, answer: "" }]);
    timer.current = setInterval(() => {
      shown += 2;
      const answer = words.slice(0, shown).join(" ");
      setTurns((current) => current.map((turn) => (turn.id === id ? { ...turn, answer } : turn)));
      if (shown >= words.length) stop();
    }, 120);
  };

  return (
    <WorkbenchPage
      title="Ask"
      description="Ask a question and read the answer as it arrives. Enter sends, and Shift+Enter starts a new line."
      layout="conversation"
      reset={{
        label: "Reset request",
        onSelect: () => {
          stop();
          setQuestion("");
          setTopic("Planets");
        },
      }}
      run={{
        label: "Ask question",
        running,
        needs: question.trim() ? null : "Enter a question.",
      }}
      onRun={ask}
      onCancel={stop}
    >
      <WorkbenchRequest
        options={
          <div className="flex flex-col gap-1.5">
            <Label htmlFor={topicId}>Topic</Label>
            <Input id={topicId} value={topic} onChange={(event) => setTopic(event.target.value)} />
          </div>
        }
      >
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={questionId}>Question</Label>
          <Textarea
            id={questionId}
            rows={3}
            value={question}
            onChange={(event) => setQuestion(event.target.value)}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Conversation"
        before="Asking a question shows the answer under it, and each later turn after that."
        summary={turns.length === 1 ? "1 question asked." : `${turns.length} questions asked.`}
        partial
        conversation={{
          onClear: () => {
            stop();
            setTurns([]);
          },
        }}
      >
        {turns.length > 0 ? (
          <ol className="flex flex-col divide-y divide-border border-y">
            {turns.map((turn) => (
              <li key={turn.id} className="flex flex-col gap-2 py-4">
                <p className="text-sm font-medium text-foreground">{turn.question}</p>
                <p className="text-sm text-foreground">{turn.answer || "…"}</p>
              </li>
            ))}
          </ol>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

export function WorkbenchDemo({ layout }: { layout: DemoLayout }) {
  const router = useRouter();
  const pathname = usePathname();
  const navigate = useCallback(
    (href: string, options?: { replace?: boolean }) => {
      if (options?.replace) router.replace(href, { scroll: false });
      else router.push(href, { scroll: false });
    },
    [router]
  );
  return (
    <ConsoleProvider Link={RouterLink} navigate={navigate} pathname={pathname}>
      {layout === "beside" ? (
        <BesideDemo />
      ) : layout === "stacked" ? (
        <StackedDemo />
      ) : (
        <ConversationDemo />
      )}
    </ConsoleProvider>
  );
}
