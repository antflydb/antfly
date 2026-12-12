import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  DetailPageError,
  RepeatingGroup,
  SettingsPage,
  SettingsPageSkeleton,
  SettingsSection,
} from "@antfly/design-system/console";
import { useState } from "react";
import { ChoiceField, TextField } from "@/components/fields";
import { useSaveRuntimeProfile } from "@/hooks/use-runtime-profile";
import { type Model, modelErrorMessage, modelTypeName } from "@/lib/models";
import {
  type DeviceForm,
  deviceForm,
  EMPTY_MEASUREMENT,
  type MeasurementForm,
  measurementForms,
  modelProfileKey,
  parseDeviceForm,
  parseMeasurementForms,
  type RuntimeProfile,
  runtimeProfilePath,
  STORAGE_UNAVAILABLE,
} from "@/lib/runtime-profile";
import { type ProfileConnection, useRuntimeProfilePage } from "./use-runtime-profile-page";

const CLEAR_CONSEQUENCE =
  "Every measurement recorded for this connection in this browser is removed. The device is kept. This cannot be undone.";

type Row = MeasurementForm & { id: string };

let nextRow = 0;
const newRow = (form: MeasurementForm): Row => ({ ...form, id: `measurement-${++nextRow}` });

function MeasurementFields({
  row,
  options,
  set,
}: {
  row: Row;
  options: Array<{ value: string; label: string }>;
  set: (patch: Partial<MeasurementForm>) => void;
}) {
  return (
    <div className="grid min-w-0 flex-1 gap-3 sm:grid-cols-2">
      <ChoiceField
        label="Model"
        value={row.model}
        options={options}
        onChange={(model) => set({ model })}
      />
      <TextField
        label="Quantization"
        value={row.quantization}
        onChange={(quantization) => set({ quantization })}
      />
      <TextField
        label="Evaluation score (%)"
        numeric
        value={row.qualityPercent}
        onChange={(qualityPercent) => set({ qualityPercent })}
      />
      <TextField
        label="Decode speed (tokens per second)"
        numeric
        value={row.decodeTokensPerSecond}
        onChange={(decodeTokensPerSecond) => set({ decodeTokensPerSecond })}
      />
      <TextField
        label="Prefill speed (tokens per second)"
        numeric
        value={row.prefillTokensPerSecond}
        onChange={(prefillTokensPerSecond) => set({ prefillTokensPerSecond })}
      />
      <TextField
        label="Peak memory (GB)"
        numeric
        value={row.peakMemoryGB}
        onChange={(peakMemoryGB) => set({ peakMemoryGB })}
      />
      <TextField
        label="Tested context (tokens)"
        numeric
        value={row.contextTokens}
        onChange={(contextTokens) => set({ contextTokens })}
      />
      <TextField
        label="Source of the measurement"
        help="The workload, the evaluation and the date."
        value={row.notes}
        onChange={(notes) => set({ notes })}
      />
    </div>
  );
}

function ProfileSettings({
  connection,
  models,
  profile,
  nameOf,
}: {
  connection: ProfileConnection;
  models: Model[];
  profile: RuntimeProfile;
  nameOf: (key: string) => string;
}) {
  const save = useSaveRuntimeProfile(connection.id);
  const [device, setDevice] = useState<DeviceForm>(() => deviceForm(profile.device));
  const [rows, setRows] = useState<Row[]>(() => measurementForms(profile).map(newRow));
  const [deviceError, setDeviceError] = useState<string | null>(null);
  const [rowsError, setRowsError] = useState<string | null>(null);
  const [confirmingClear, setConfirmingClear] = useState(false);

  const savedDevice = deviceForm(profile.device);
  const deviceDirty = JSON.stringify(device) !== JSON.stringify(savedDevice);
  const parsedDevice = parseDeviceForm(device);
  const savedRows = measurementForms(profile);
  const held = rows.map(({ id: _id, ...form }) => form);
  const rowsDirty = JSON.stringify(held) !== JSON.stringify(savedRows);
  const parsedRows = parseMeasurementForms(held);
  const measured = Object.keys(profile.models).length;

  // A measurement of a model the connection no longer lists keeps its place.
  const listed = new Set(models.map(modelProfileKey));
  const options = [
    ...models.map((model) => ({
      value: modelProfileKey(model),
      label: `${model.name} (${modelTypeName(model.type).toLowerCase()})`,
    })),
    ...Object.keys(profile.models)
      .filter((key) => !listed.has(key))
      .map((key) => ({ value: key, label: nameOf(key) })),
  ];

  const store = async (next: RuntimeProfile, done: string, fail: (reason: string) => void) => {
    try {
      await save.mutateAsync(next);
      toast.success(done);
      return true;
    } catch {
      fail(STORAGE_UNAVAILABLE);
      return false;
    }
  };

  const saveDevice = async () => {
    if (!parsedDevice.device) return;
    setDeviceError(null);
    // Measurements are of one device, so another device starts with none.
    const stored = await store(
      { ...profile, device: parsedDevice.device, models: {} },
      "Device saved",
      setDeviceError
    );
    if (stored) setRows([]);
  };

  const saveRows = async () => {
    if (!parsedRows.models) return;
    setRowsError(null);
    await store({ ...profile, models: parsedRows.models }, "Measurements saved", setRowsError);
  };

  const clear = async () => {
    const stored = await store({ ...profile, models: {} }, "Measurements cleared", (reason) =>
      toast.error(reason)
    );
    if (stored) {
      setRows([]);
      setConfirmingClear(false);
    }
  };

  const setRow = (at: number, patch: Partial<MeasurementForm>) =>
    setRows((current) => current.map((row, index) => (index === at ? { ...row, ...patch } : row)));

  return (
    <>
      <SettingsPage
        title="Runtime profile settings"
        back={{ label: "Runtime profile", href: runtimeProfilePath(connection.id) }}
      >
        <SettingsSection
          title="Device"
          description={`The hardware that runs ${connection.name}. A browser cannot read it, so you enter it.`}
          dirty={deviceDirty}
          saving={save.isPending}
          onSave={() => void saveDevice()}
          saveLabel="Save device"
          note={
            deviceDirty && measured > 0
              ? "Saving another device removes the measurements of this connection, since they were made on the device saved now."
              : null
          }
          saveUnavailableReason={parsedDevice.problem ?? null}
          error={deviceError}
        >
          <div className="grid max-w-2xl gap-3 sm:grid-cols-2">
            <TextField
              label="Device name"
              value={device.name}
              onChange={(name) => setDevice({ ...device, name })}
            />
            <TextField
              label="Chip or GPU"
              value={device.chip}
              onChange={(chip) => setDevice({ ...device, chip })}
            />
            <TextField
              label="CPU cores"
              numeric
              value={device.cpuCores}
              onChange={(cpuCores) => setDevice({ ...device, cpuCores })}
            />
            <TextField
              label="Memory (GB)"
              numeric
              value={device.memoryGB}
              onChange={(memoryGB) => setDevice({ ...device, memoryGB })}
            />
            <TextField
              label="Memory bandwidth (GB per second)"
              numeric
              value={device.bandwidthGBs}
              onChange={(bandwidthGBs) => setDevice({ ...device, bandwidthGBs })}
            />
          </div>
        </SettingsSection>
        <SettingsSection
          title="Measurements"
          description="What you measured of each model on this device. Leave a value you did not measure empty."
          dirty={rowsDirty}
          saving={save.isPending}
          onSave={() => void saveRows()}
          saveLabel="Save measurements"
          saveUnavailableReason={parsedRows.problem ?? null}
          error={rowsError}
        >
          <RepeatingGroup
            label="Measurements"
            noun="measurement"
            items={rows}
            itemKey={(row) => row.id}
            itemName={(row, at) => (row.model ? nameOf(row.model) : `measurement ${at + 1}`)}
            max={Math.max(options.length, 1)}
            empty={
              options.length > 0
                ? "No measurements yet."
                : "This connection lists no models to measure."
            }
            onAdd={() =>
              setRows((current) => [
                ...current,
                newRow({
                  ...EMPTY_MEASUREMENT,
                  model:
                    options.find((option) => !current.some((row) => row.model === option.value))
                      ?.value ?? "",
                }),
              ])
            }
            onRemove={(at) => setRows((current) => current.filter((_, index) => index !== at))}
          >
            {(row, at) => (
              <MeasurementFields row={row} options={options} set={(patch) => setRow(at, patch)} />
            )}
          </RepeatingGroup>
        </SettingsSection>
        {measured > 0 ? (
          <Danger>
            <DangerAction
              title="Clear measurements"
              consequence={CLEAR_CONSEQUENCE}
              action={{ label: "Clear measurements", onSelect: () => setConfirmingClear(true) }}
            />
          </Danger>
        ) : null}
      </SettingsPage>
      <ConfirmDialog
        open={confirmingClear}
        onOpenChange={setConfirmingClear}
        title={`Clear the measurements of ${connection.name}?`}
        consequence={CLEAR_CONSEQUENCE}
        confirmLabel="Clear measurements"
        onConfirm={() => void clear()}
        pending={save.isPending}
      />
    </>
  );
}

/** Runtime profile settings: the device of one connection and the measurements of its models. */
export function RuntimeProfileSettingsPage() {
  const page = useRuntimeProfilePage();
  if (page.isLoading) return <SettingsPageSkeleton />;
  if (page.isError) {
    return (
      <DetailPageError
        title="Unable to load the runtime profile"
        message={modelErrorMessage("load", null)}
        onRetry={page.refetch}
        back={{ label: "Back to the runtime profile", href: runtimeProfilePath() }}
      />
    );
  }
  if (!page.connection) {
    return (
      <SettingsPage
        title="Runtime profile settings"
        back={{ label: "Runtime profile", href: runtimeProfilePath() }}
        notice="A runtime profile is kept for a connection that lists models. This instance has none yet."
      />
    );
  }
  return (
    <ProfileSettings
      key={page.connection.id}
      connection={page.connection}
      models={page.models}
      profile={page.profile}
      nameOf={page.nameOf}
    />
  );
}
