import { Button, Spinner, toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  DetailPageError,
  formatCount,
  PageError,
  SettingsPage,
  SettingsSection,
} from "@antfly/design-system/console";
import { useEffect, useId, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import {
  useDropTable,
  useRecheckTable,
  useReplaceTableSchema,
  useSampleTableDocuments,
} from "@/hooks/use-tables";
import { isOutcomeUnknown } from "@/lib/api-request";
import { addDetectedFields, type DetectedField } from "@/lib/table-schema";
import {
  DROP_TABLE_CONSEQUENCE,
  DROP_TABLE_OUTCOME_UNKNOWN,
  SAMPLE_SIZE,
  SAVE_SCHEMA_OUTCOME_UNKNOWN,
  SCHEMA_CHECKED_CHANGED,
  SCHEMA_CHECKED_UNCHANGED,
  TABLES_PATH,
  type Table,
  type TableSchema,
  tableErrorMessage,
  tablePath,
} from "@/lib/tables";
import {
  DetectedFields,
  documentTypesSentence,
  SchemaFields,
  useSchemaEditor,
} from "./schema-editor";
import { useTablePage } from "./use-table-page";

const SCHEMA_DESCRIPTION =
  "The document types this table holds, and how the fields of each are indexed. Saving replaces the schema, and the table rebuilds its full-text index for it.";

function TableSettings({
  table,
  changeUnavailable,
}: {
  table: Table;
  changeUnavailable: string | undefined;
}) {
  const navigate = useNavigate();
  const replaceSchema = useReplaceTableSchema(table.name);
  const sample = useSampleTableDocuments(table.name);
  const dropTable = useDropTable();
  const recheck = useRecheckTable(table.name);
  const editor = useSchemaEditor(table.schema);
  const [saveError, setSaveError] = useState<string | null>(null);
  // What "Detect from data" did: a sentence, with the fields it found, or why
  // the documents could not be read.
  const [detected, setDetected] = useState<
    { sentence: string; fields?: DetectedField[] } | { failed: string } | null
  >(null);
  const detectHelpId = useId();
  const [confirmingDrop, setConfirmingDrop] = useState(false);
  // When it is not known whether a change was applied, nothing is sent again
  // until the table has been read again. `before` is the schema the table
  // held when the save was sent.
  const [unknownSave, setUnknownSave] = useState<{ before: TableSchema | undefined } | null>(null);
  const [unknownDrop, setUnknownDrop] = useState(false);
  const [checking, setChecking] = useState(false);

  // A schema the server holds a newer version of is taken up, unless it is being edited.
  const version = table.schema?.version;
  const shownVersion = useRef(version);
  const { dirty, reset } = editor;
  useEffect(() => {
    if (shownVersion.current === version) return;
    shownVersion.current = version;
    if (!dirty) reset(table.schema);
  }, [version, dirty, reset, table.schema]);

  const save = async () => {
    if (!editor.schema) return;
    setSaveError(null);
    const before = table.schema;
    try {
      await replaceSchema.mutateAsync(editor.schema);
      editor.reset(editor.schema);
      toast.success("Schema saved");
    } catch (cause) {
      if (isOutcomeUnknown(cause)) setUnknownSave({ before });
      else setSaveError(tableErrorMessage("save-schema", cause));
    }
  };

  // Reads the table again after a save whose outcome is not known. A table
  // that holds another schema than before shows it in the form.
  const checkSave = async () => {
    if (!unknownSave) return;
    setChecking(true);
    try {
      const now = await recheck();
      // A table that could not be read is shown as a failed load by the page,
      // and one that is gone as not found.
      if (now === undefined) return;
      setUnknownSave(null);
      if (now === null) return;
      if (JSON.stringify(now.schema ?? null) !== JSON.stringify(unknownSave.before ?? null)) {
        shownVersion.current = now.schema?.version;
        editor.reset(now.schema);
        toast.info(SCHEMA_CHECKED_CHANGED);
      } else {
        toast.info(SCHEMA_CHECKED_UNCHANGED);
      }
    } finally {
      setChecking(false);
    }
  };

  // Reads the table again after a drop whose outcome is not known. A table
  // that is gone is shown as not found by the page.
  const checkDrop = async () => {
    setChecking(true);
    try {
      if ((await recheck()) !== undefined) setUnknownDrop(false);
    } finally {
      setChecking(false);
    }
  };

  const detect = async () => {
    setDetected(null);
    try {
      const documents = await sample.mutateAsync();
      if (documents.length === 0) {
        setDetected({ sentence: "This table has no documents to detect fields from." });
        return;
      }
      const found = addDetectedFields(editor.form, documents);
      editor.setForm(found.form);
      const read = `${formatCount(documents.length)} ${documents.length === 1 ? "document" : "documents"} of ${documentTypesSentence(found.types)}`;
      setDetected({
        sentence:
          found.added === 0
            ? `The form already has every field found in ${read}.`
            : found.added === 1
              ? `1 field was added from ${read}.`
              : `${found.added} fields were added from ${read}.`,
        fields: found.detected,
      });
    } catch (cause) {
      setDetected({ failed: tableErrorMessage("sample", cause) });
    }
  };

  const drop = async () => {
    try {
      await dropTable.mutateAsync(table.name);
      setConfirmingDrop(false);
      toast.success("Table dropped");
      navigate(TABLES_PATH);
    } catch (cause) {
      if (isOutcomeUnknown(cause)) {
        setConfirmingDrop(false);
        setUnknownDrop(true);
      } else {
        toast.error(tableErrorMessage("drop", cause));
      }
    }
  };

  // The drop is not offered again until the table has been read again.
  if (unknownDrop) {
    return (
      <DetailPageError
        title={DROP_TABLE_OUTCOME_UNKNOWN.title}
        message={DROP_TABLE_OUTCOME_UNKNOWN.message}
        onRetry={() => void checkDrop()}
        retrying={checking}
        back={{ label: "Back to tables", href: TABLES_PATH }}
      />
    );
  }

  return (
    <>
      <SettingsPage title="Settings" back={{ label: table.name, href: tablePath(table.name) }}>
        <SettingsSection
          title="Schema"
          description={SCHEMA_DESCRIPTION}
          dirty={editor.dirty}
          saving={replaceSchema.isPending}
          onSave={() => void save()}
          saveLabel="Save schema"
          saveUnavailableReason={editor.problem}
          error={saveError}
          checkError={
            unknownSave
              ? {
                  message: SAVE_SCHEMA_OUTCOME_UNKNOWN,
                  onRetry: () => void checkSave(),
                  retrying: checking,
                }
              : null
          }
          saveDeniedReason={changeUnavailable}
        >
          <SchemaFields
            editor={editor}
            detect={
              <div className="flex flex-col items-start gap-2">
                <Button
                  type="button"
                  variant="outline"
                  disabled={sample.isPending}
                  onClick={() => void detect()}
                  aria-describedby={detectHelpId}
                >
                  {sample.isPending ? <Spinner aria-hidden="true" /> : null}
                  Detect from data
                </Button>
                <p id={detectHelpId} className="text-sm text-muted-foreground">
                  {`Reads up to ${SAMPLE_SIZE} of this table's documents and adds the fields they hold.`}
                </p>
                {/* The sentence is announced whenever it changes. */}
                <p role="status" className="text-sm text-muted-foreground">
                  {detected && "sentence" in detected ? detected.sentence : ""}
                </p>
                {detected && "failed" in detected ? (
                  <PageError
                    title="Unable to detect fields"
                    message={detected.failed}
                    onRetry={() => void detect()}
                    retrying={sample.isPending}
                  />
                ) : null}
                {detected && "fields" in detected && detected.fields ? (
                  <DetectedFields fields={detected.fields} />
                ) : null}
              </div>
            }
          />
        </SettingsSection>
        <Danger>
          <DangerAction
            title="Drop table"
            consequence={DROP_TABLE_CONSEQUENCE}
            action={{
              label: "Drop table",
              onSelect: () => setConfirmingDrop(true),
              unavailableReason: changeUnavailable,
            }}
          />
        </Danger>
      </SettingsPage>

      <ConfirmDialog
        open={confirmingDrop}
        onOpenChange={setConfirmingDrop}
        title={`Drop table ${table.name}?`}
        consequence={DROP_TABLE_CONSEQUENCE}
        confirmName={table.name}
        confirmLabel="Drop table"
        onConfirm={drop}
        pending={dropTable.isPending}
      />
    </>
  );
}

/** Table settings: the table's schema, and dropping the table. */
export function TableSettingsPage() {
  const page = useTablePage("settings");
  if (page.state === "notice") {
    return (
      <SettingsPage
        title="Settings"
        back={{ label: page.name, href: tablePath(page.name) }}
        notice={page.notice}
      />
    );
  }
  if (page.state === "standing") return page.stand;
  // A table of another name is another form.
  return (
    <TableSettings
      key={page.table.name}
      table={page.table}
      changeUnavailable={page.changeUnavailable}
    />
  );
}
