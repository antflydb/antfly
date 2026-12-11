import {
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  toast,
} from "@antfly/design-system";
import { SettingsPage, SettingsSection } from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import { useId, useState } from "react";
import {
  GENERATOR_DEFAULT_CONFIG,
  GeneratorSelector,
} from "@/components/playground/GeneratorSelector";
import { useApiConfig } from "@/hooks/use-api-config";
import { DENSITIES, type Density, useDensity } from "@/hooks/use-density";
import { useGeneratorPreference } from "@/hooks/use-generator-preference";
import { useTheme } from "@/hooks/use-theme";
import { PREFERENCES_API_ANCHOR } from "@/lib/routes";
import { getAntfarmRuntimeConfig } from "@/runtime-config";

type Theme = "system" | "light" | "dark";

const THEMES: ReadonlyArray<{ value: Theme; label: string }> = [
  { value: "system", label: "System" },
  { value: "light", label: "Light" },
  { value: "dark", label: "Dark" },
];

/** Appearance: the theme and the density. */
function useAppearanceSection(): React.JSX.Element {
  const { theme, setTheme } = useTheme();
  const { density, setDensity } = useDensity();
  const themeId = useId();
  const densityId = useId();
  // A choice not yet saved. Without one, the field shows what is in use.
  const [themeDraft, setThemeDraft] = useState<Theme | null>(null);
  const [densityDraft, setDensityDraft] = useState<Density | null>(null);
  const chosenTheme = themeDraft ?? theme;
  const chosenDensity = densityDraft ?? density;

  const save = () => {
    setTheme(chosenTheme);
    setDensity(chosenDensity);
    setThemeDraft(null);
    setDensityDraft(null);
    toast.success("Appearance saved");
  };

  return (
    <SettingsSection
      title="Appearance"
      description="How Antfarm looks in this browser."
      dirty={chosenTheme !== theme || chosenDensity !== density}
      onSave={save}
      saveLabel="Save appearance"
    >
      <div className="flex max-w-xs flex-col gap-1.5">
        <Label htmlFor={themeId}>Theme</Label>
        <Select value={chosenTheme} onValueChange={(value) => setThemeDraft(value as Theme)}>
          <SelectTrigger id={themeId} className="w-full">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {THEMES.map((entry) => (
              <SelectItem key={entry.value} value={entry.value}>
                {entry.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <p className="text-sm text-muted-foreground">System follows this device's setting.</p>
      </div>
      <div className="flex max-w-xs flex-col gap-1.5">
        <Label htmlFor={densityId}>Density</Label>
        <Select value={chosenDensity} onValueChange={(value) => setDensityDraft(value as Density)}>
          <SelectTrigger id={densityId} className="w-full">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {DENSITIES.map((entry) => (
              <SelectItem key={entry.value} value={entry.value}>
                {entry.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <p className="text-sm text-muted-foreground">How closely rows and controls are packed.</p>
      </div>
    </SettingsSection>
  );
}

function sameGenerator(a: GeneratorConfig | null, b: GeneratorConfig | null): boolean {
  return JSON.stringify(a) === JSON.stringify(b);
}

/** Default generator: the model the retrieval pages generate with. */
function useGeneratorSection(): React.JSX.Element {
  const { dashboardGenerator, setDashboardGenerator } = useGeneratorPreference();
  // A choice not yet saved. `undefined` shows what is in use.
  const [draft, setDraft] = useState<GeneratorConfig | null | undefined>(undefined);
  const chosen = draft === undefined ? dashboardGenerator : draft;

  const save = () => {
    setDashboardGenerator(chosen);
    setDraft(undefined);
    toast.success("Default generator saved");
  };

  return (
    <SettingsSection
      title="Default generator"
      description="The model that Search, Ask, Answer pipeline and Evaluate use unless the page chooses its own. Kept in this browser."
      dirty={!sameGenerator(chosen, dashboardGenerator)}
      onSave={save}
      saveLabel="Save generator"
    >
      <div className="max-w-xl">
        <GeneratorSelector
          allowPersonalConnections
          value={chosen}
          onChange={setDraft}
          defaultLabel="Server default"
          defaultDescription="The server chooses the generator it is configured with."
          customLabel="A generator chosen here"
          customDescription="Pick the provider and the model every page starts with."
          defaultConfig={GENERATOR_DEFAULT_CONFIG}
        />
      </div>
    </SettingsSection>
  );
}

const DEFAULT_DATA_API = "/db/v1";
const SAME_SERVER = "This server";
const FIXED_REASON =
  "The server that serves Antfarm sets these addresses, so they cannot be changed here.";

/** API: where this browser sends its requests. */
function useApiSection(): React.JSX.Element {
  const {
    apiUrl,
    setApiUrl,
    resetToDefault,
    inferenceApiUrl,
    setInferenceApiUrl,
    resetInferenceApiUrl,
  } = useApiConfig();
  const runtime = getAntfarmRuntimeConfig();
  const dataFixed = Boolean(runtime.apiUrl);
  const inferenceFixed = Boolean(runtime.inferenceApiUrl);
  const dataId = useId();
  const dataHelpId = useId();
  const inferenceId = useId();
  const inferenceHelpId = useId();
  // What is typed and not yet saved. Without it, a field shows the address in use.
  const [dataDraft, setDataDraft] = useState<string | null>(null);
  const [inferenceDraft, setInferenceDraft] = useState<string | null>(null);
  const data = dataDraft ?? apiUrl;
  const inference = inferenceDraft ?? inferenceApiUrl;

  const dataChanged = !dataFixed && data.trim() !== apiUrl;
  const inferenceChanged = !inferenceFixed && inference.trim() !== inferenceApiUrl;
  const dataMissing = !dataFixed && data.trim() === "";
  const atDefaults =
    (dataFixed || apiUrl === DEFAULT_DATA_API) && (inferenceFixed || inferenceApiUrl === "");

  const save = () => {
    if (dataChanged) setApiUrl(data);
    if (inferenceChanged) setInferenceApiUrl(inference);
    setDataDraft(null);
    setInferenceDraft(null);
    toast.success("API addresses saved");
  };

  const reset = () => {
    if (!dataFixed) resetToDefault();
    if (!inferenceFixed) resetInferenceApiUrl();
    setDataDraft(null);
    setInferenceDraft(null);
    toast.success("API addresses reset");
  };

  const fixedRows = [
    ...(dataFixed ? [{ label: "Data API URL", value: <code>{apiUrl}</code> }] : []),
    ...(inferenceFixed
      ? [{ label: "Inference API URL", value: <code>{inferenceApiUrl}</code> }]
      : []),
  ];

  return (
    <SettingsSection
      title="API"
      anchor={PREFERENCES_API_ANCHOR}
      description="Where this browser sends its requests. Change these to use Antfarm with an Antfly server at another address."
      facts={dataFixed && inferenceFixed ? [] : fixedRows}
      dirty={dataChanged || inferenceChanged}
      onSave={save}
      saveLabel="Save API addresses"
      saveUnavailableReason={dataMissing ? "Enter the data API URL." : null}
      note={
        dataChanged && !dataMissing
          ? "Antfarm reads from the new address at once. A server that asks for sign-in asks again."
          : null
      }
      secondaryAction={{
        label: "Reset API addresses",
        onSelect: reset,
        unavailableReason: atDefaults ? "These are the addresses Antfarm starts with." : undefined,
      }}
      unavailable={
        dataFixed && inferenceFixed ? { reason: FIXED_REASON, currentValues: fixedRows } : null
      }
    >
      {dataFixed ? null : (
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={dataId}>Data API URL</Label>
          <Input
            id={dataId}
            className="font-mono"
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={data}
            onChange={(event) => setDataDraft(event.target.value)}
            aria-invalid={dataMissing ? true : undefined}
            aria-describedby={dataHelpId}
          />
          <p id={dataHelpId} className="text-sm text-muted-foreground">
            A path on this server, such as /db/v1, or a full address, such as
            http://localhost:8080/db/v1.
          </p>
        </div>
      )}
      {inferenceFixed ? null : (
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={inferenceId}>Inference API URL</Label>
          <Input
            id={inferenceId}
            className="font-mono"
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            placeholder={SAME_SERVER}
            value={inference}
            onChange={(event) => setInferenceDraft(event.target.value)}
            aria-describedby={inferenceHelpId}
          />
          <p id={inferenceHelpId} className="text-sm text-muted-foreground">
            The address of the server that runs models, without /ai/v1. Leave it empty to use this
            server.
          </p>
        </div>
      )}
    </SettingsSection>
  );
}

/**
 * Preferences: what this browser keeps about Antfarm. Each section is built
 * by a hook, so the page hands the template its sections and nothing else.
 */
export function PreferencesPage() {
  const appearance = useAppearanceSection();
  const generator = useGeneratorSection();
  const api = useApiSection();
  return (
    <SettingsPage title="Preferences">
      {appearance}
      {generator}
      {api}
    </SettingsPage>
  );
}
