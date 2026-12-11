import {
  Alert,
  AlertDescription,
  Input,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Textarea,
} from "@antfly/design-system";
import {
  CodeValue,
  CopyValue,
  FormField,
  type PageAction,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import SQLGraphPreview from "@/components/SQLGraphPreview";
import { useSql } from "@/hooks/use-sql";
import { SQL_PATH } from "@/lib/routes";
import {
  DEFAULT_DATABASE,
  DEFAULT_NAMESPACE,
  defaultSqlForm,
  readSqlAddress,
  readSqlView,
  SESSION_LOCKS_SCOPE,
  SESSION_STATEMENTS,
  SQL_BEFORE,
  SQL_DESCRIPTION,
  SQL_NO_ROWS,
  SQL_VIEWS,
  type SqlForm,
  type SqlResult,
  sessionNotice,
  sqlCell,
  sqlFormNeeds,
  sqlGraphValues,
  sqlNoColumns,
  sqlOutcome,
  sqlParameters,
  sqlPath,
  sqlRawRequest,
  sqlRowsText,
  sqlSummary,
  sqlTime,
  sqlTransactionStatus,
  UNKNOWN_OUTCOME_NOTICE,
} from "@/lib/sql";

const RUN = "Run statement";
const HELD = "The outcome of the last statement is not known.";

function Field({
  label,
  help,
  value,
  disabled,
  onChange,
}: {
  label: string;
  help?: string;
  value: string;
  disabled?: boolean;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Input
        id={id}
        className="font-mono"
        autoComplete="off"
        autoCapitalize="none"
        spellCheck={false}
        disabled={disabled}
        aria-describedby={help ? helpId : undefined}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </FormField>
  );
}

function CodeField({
  label,
  help,
  rows,
  tall = false,
  value,
  onChange,
}: {
  label: string;
  help: string;
  rows: number;
  /** True for the statement, which is written at length. */
  tall?: boolean;
  value: string;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Textarea
        id={id}
        rows={rows}
        className={tall ? "min-h-40 font-mono" : "font-mono"}
        autoCapitalize="none"
        spellCheck={false}
        aria-describedby={helpId}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={helpId} className="text-xs text-muted-foreground">
        {help}
      </p>
    </FormField>
  );
}

/**
 * The rows of a result. A column is named with its type, and the names stay
 * on a result with no rows. A cell keeps its line breaks.
 */
function ResultTable({ result }: { result: SqlResult }) {
  if (result.columns.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">
        {result.rows.length === 0 ? SQL_NO_ROWS : sqlNoColumns(result.rows.length)}
      </p>
    );
  }
  return (
    <div className="flex min-w-0 flex-col gap-3">
      <Table aria-label="Rows">
        <TableHeader>
          <TableRow>
            {result.columns.map((column, columnAt) => (
              // biome-ignore lint/suspicious/noArrayIndexKey: two columns may share a name, and a column keeps its place in a result
              <TableHead key={columnAt} scope="col">
                {column.name}{" "}
                <span className="font-normal text-muted-foreground">({column.type})</span>
              </TableHead>
            ))}
          </TableRow>
        </TableHeader>
        <TableBody>
          {result.rows.map((row, rowAt) => (
            // biome-ignore lint/suspicious/noArrayIndexKey: rows have no key of their own, and a row keeps its place in a result
            <TableRow key={rowAt} className="hover:bg-transparent">
              {row.map((_, columnAt) => (
                // biome-ignore lint/suspicious/noArrayIndexKey: a cell is known by its place in the row
                <TableCell key={columnAt} className="align-top">
                  <span className="font-mono text-xs whitespace-pre-wrap">
                    {sqlCell(result, rowAt, columnAt)}
                  </span>
                </TableCell>
              ))}
            </TableRow>
          ))}
        </TableBody>
      </Table>
      {result.rows.length === 0 ? (
        <p className="text-sm text-muted-foreground">{SQL_NO_ROWS}</p>
      ) : null}
    </div>
  );
}

/** What a result carries beside its rows: the receipt of its transaction and of a schema change. */
function Receipts({ result }: { result: SqlResult }) {
  const receiptId = useId();
  const outcome = sqlOutcome(result);
  if (!result.transaction_id && !result.ddl_receipt && !outcome) return null;
  return (
    <div className="flex flex-col gap-3">
      {outcome ? <p className="text-sm text-foreground">{outcome}</p> : null}
      {result.transaction_id ? (
        <p className="flex flex-wrap items-center gap-2 text-sm">
          <span className="text-muted-foreground">Transaction receipt</span>
          <CopyValue value={result.transaction_id} label="transaction receipt" />
        </p>
      ) : null}
      {result.ddl_receipt ? (
        <div className="flex flex-col gap-1.5">
          <p id={receiptId} className="text-sm text-muted-foreground">
            Schema change receipt
          </p>
          <CodeValue
            value={JSON.stringify(result.ddl_receipt, null, 2)}
            label="schema change receipt"
            labelledBy={receiptId}
          />
        </div>
      ) : null}
    </div>
  );
}

type SessionStatement = keyof typeof SESSION_STATEMENTS;

/** SQL: one statement at a time, with the rows it returns. */
export function SqlPage() {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const sql = useSql();
  const { result, took, failure, session, held, isRunning } = sql;

  // The statement in the address is the one that was run last. It is never run from the address.
  const addressKey = ["statement", "database", "namespace"]
    .map((name) => params.get(name) ?? "")
    .join("\n");
  const [form, setForm] = useState<SqlForm>(() => ({
    ...defaultSqlForm(),
    ...readSqlAddress(params),
  }));
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setForm((current) => ({ ...current, ...readSqlAddress(params) }));
  }, [addressKey]);
  const set = (patch: Partial<SqlForm>) => setForm((current) => ({ ...current, ...patch }));

  const graphValues = useMemo(() => (result ? sqlGraphValues(result) : []), [result]);
  const drawable = graphValues.length > 0;
  const view = readSqlView(params, drawable);
  const needs = sqlFormNeeds(form);

  // The address the page last wrote, until the router has drawn it. A view
  // chosen at once after a run keeps the statement that was just run.
  const wrote = useRef<string | null>(null);
  const drawnQuery = params.toString();
  useEffect(() => {
    if (wrote.current === drawnQuery) wrote.current = null;
  }, [drawnQuery]);

  const run = () => {
    if (needs || held) return;
    const next = sqlPath(form, view);
    wrote.current = next.includes("?") ? next.slice(next.indexOf("?") + 1) : "";
    written.current = [
      form.statement.trim() ? form.statement : "",
      form.database.trim() === DEFAULT_DATABASE ? "" : form.database.trim(),
      form.namespace.trim() === DEFAULT_NAMESPACE ? "" : form.namespace.trim(),
    ].join("\n");
    navigate(next, { replace: true, preventScrollReset: true });
    sql.run({
      statement: form.statement,
      parameters: sqlParameters(form.parameters),
      database: form.database.trim(),
      namespace: form.namespace.trim(),
    });
  };

  // The header's statement that is running, so its own button shows it.
  const [sending, setSending] = useState<SessionStatement | null>(null);
  useEffect(() => {
    if (!isRunning) setSending(null);
  }, [isRunning]);
  /** A statement of the header's actions. It takes no parameters and is not kept in the address. */
  const send = (which: SessionStatement) => {
    setSending(which);
    sql.run({
      statement: SESSION_STATEMENTS[which],
      parameters: [],
      database: form.database.trim(),
      namespace: form.namespace.trim(),
    });
  };
  const sessionAction = (label: string, which: SessionStatement): PageAction => ({
    label,
    onSelect: () => send(which),
    pending: isRunning && sending === which,
    blocked: isRunning && sending !== which,
    unavailableReason: held ? HELD : undefined,
  });
  // The ways to end a transaction stand in the header while it is open, in reach without a menu.
  const actions: PageAction[] = [
    ...(held ? [{ label: "Allow new statements", onSelect: sql.release }] : []),
    ...(session
      ? [sessionAction("Commit session", "commit"), sessionAction("Roll back session", "rollBack")]
      : [sessionAction("Begin transaction", "begin")]),
  ];

  const viewHref = (chosen: string) => {
    const next = new URLSearchParams(wrote.current ?? drawnQuery);
    if (chosen === "table") next.delete("view");
    else next.set("view", chosen);
    const query = next.toString();
    return query ? `${SQL_PATH}?${query}` : SQL_PATH;
  };

  return (
    <WorkbenchPage
      title="SQL"
      description={SQL_DESCRIPTION}
      layout="stacked"
      actions={actions}
      run={{ label: RUN, running: isRunning, needs, unavailableReason: held ? HELD : undefined }}
      onRun={run}
      onCancel={sql.cancel}
    >
      <WorkbenchRequest>
        {held ? (
          <Alert variant="warning" role="status">
            <AlertDescription>{UNKNOWN_OUTCOME_NOTICE}</AlertDescription>
          </Alert>
        ) : null}
        {session ? (
          <Alert role="status">
            <AlertDescription>{sessionNotice(session)}</AlertDescription>
          </Alert>
        ) : null}
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <Field
            label="Database"
            help={session ? SESSION_LOCKS_SCOPE : undefined}
            value={form.database}
            disabled={isRunning || !!session}
            onChange={(database) => set({ database })}
          />
          <Field
            label="Namespace"
            value={form.namespace}
            disabled={isRunning || !!session}
            onChange={(namespace) => set({ namespace })}
          />
        </div>
        <CodeField
          label="Statement"
          help="One statement. A whole number is returned as text, so it keeps every digit."
          rows={8}
          tall
          value={form.statement}
          onChange={(statement) => set({ statement })}
        />
        <CodeField
          label="Positional parameters"
          help='A JSON array, in the order of $1, $2 and so on. Write a large whole number as quoted text: ["9007199254740993"].'
          rows={2}
          value={form.parameters}
          onChange={(parameters) => set({ parameters })}
        />
      </WorkbenchRequest>
      <WorkbenchResult
        before={SQL_BEFORE}
        summary={result ? sqlSummary(result) : undefined}
        ran={
          result
            ? {
                count: { label: "Rows", value: result.rows.length.toLocaleString("en-US") },
                time: took === undefined ? undefined : sqlTime(took),
                more: [
                  { label: "Command", value: result.command_tag },
                  { label: "Affected", value: result.rows_affected.toLocaleString("en-US") },
                  { label: "Transaction", status: sqlTransactionStatus(result) },
                ],
              }
            : undefined
        }
        error={
          failure
            ? {
                title: failure.unknownOutcome
                  ? "This statement was not confirmed"
                  : "Unable to run this statement",
                message: failure.message,
                data: failure.data
                  ? { label: "Server diagnostic", value: failure.data }
                  : undefined,
                unconfirmed: failure.unknownOutcome,
              }
            : null
        }
        views={{
          value: view,
          options: SQL_VIEWS.filter((option) => option.value !== "graph" || drawable),
          hrefFor: viewHref,
        }}
        raw={{
          request: sqlRawRequest(form, session),
          response: result ? JSON.stringify(result, null, 2) : null,
        }}
        copy={
          result && result.columns.length > 0
            ? { label: "Copy rows", value: sqlRowsText(result) }
            : undefined
        }
      >
        {result ? (
          <div className="flex flex-col gap-4">
            <Receipts result={result} />
            {view === "graph" && drawable ? (
              <SQLGraphPreview values={graphValues} />
            ) : (
              <ResultTable result={result} />
            )}
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}
