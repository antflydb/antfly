import { Button, toast } from "@antfly/design-system";
import {
  CodeValue,
  ConfirmDialog,
  Danger,
  DangerAction,
  SettingsPage,
  SettingsSection,
} from "@antfly/design-system/console";
import { useEffect, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useDropTable, useReplaceTableSchema, useSampleTableDocuments } from "@/hooks/use-tables";
import { addDetectedFields, schemaJson } from "@/lib/table-schema";
import {
  DROP_TABLE_CONSEQUENCE,
  SAMPLE_SIZE,
  TABLES_PATH,
  type Table,
  tableErrorMessage,
  tablePath,
} from "@/lib/tables";
import { SchemaFields, useSchemaEditor } from "./schema-editor";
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
  const editor = useSchemaEditor(table.schema);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [detected, setDetected] = useState<{ ok: boolean; sentence: string } | null>(null);
  const [confirmingDrop, setConfirmingDrop] = useState(false);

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
    try {
      await replaceSchema.mutateAsync(editor.schema);
      editor.reset(editor.schema);
      toast.success("Schema saved");
    } catch (cause) {
      setSaveError(tableErrorMessage("save-schema", cause));
    }
  };

  const detect = async () => {
    setDetected(null);
    try {
      const documents = await sample.mutateAsync();
      if (documents.length === 0) {
        setDetected({ ok: false, sentence: "This table has no documents to detect fields from." });
        return;
      }
      const found = addDetectedFields(editor.form, documents);
      editor.setForm(found.form);
      setDetected({
        ok: true,
        sentence:
          found.added === 0
            ? `The form already has every field found in ${documents.length} documents.`
            : found.added === 1
              ? `1 field was added from ${documents.length} documents.`
              : `${found.added} fields were added from ${documents.length} documents.`,
      });
    } catch (cause) {
      setDetected({ ok: false, sentence: tableErrorMessage("sample", cause) });
    }
  };

  const drop = async () => {
    try {
      await dropTable.mutateAsync(table.name);
      setConfirmingDrop(false);
      toast.success("Table dropped");
      navigate(TABLES_PATH);
    } catch (cause) {
      toast.error(tableErrorMessage("drop", cause));
    }
  };

  const documentTypes = Object.keys(table.schema?.document_schemas ?? {});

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
          unavailable={
            changeUnavailable
              ? {
                  reason: changeUnavailable,
                  currentValues: [
                    { label: "Document types", value: documentTypes.join(", ") || "None" },
                    { label: "Default document type", value: table.schema?.default_type || "None" },
                    {
                      label: "Schema",
                      value: <CodeValue label="schema" value={schemaJson(table.schema)} />,
                    },
                  ],
                }
              : null
          }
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
                >
                  Detect from data
                </Button>
                <p className="text-sm text-muted-foreground">
                  {`Reads up to ${SAMPLE_SIZE} of this table's documents and adds the fields they hold.`}
                </p>
                {detected ? (
                  <p
                    role={detected.ok ? "status" : "alert"}
                    className={
                      detected.ok ? "text-sm text-muted-foreground" : "text-sm text-destructive"
                    }
                  >
                    {detected.sentence}
                  </p>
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
