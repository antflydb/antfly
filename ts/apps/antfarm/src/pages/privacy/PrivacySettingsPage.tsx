import {
  Checkbox,
  Input,
  Label,
  RadioGroup,
  RadioGroupItem,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
  toast,
} from "@antfly/design-system";
import { SettingsPage, SettingsSection } from "@antfly/design-system/console";
import { useEffect, useId, useState } from "react";
import { usePreviewPrivacyPolicy, usePrivacy, useSavePrivacyPolicy } from "@/hooks/use-privacy";
import {
  CATEGORY_GROUPS,
  formFromPolicy,
  MODES,
  type PolicyForm,
  PRIVACY_DESCRIPTION,
  type Privacy,
  type PrivacyPolicy,
  type PrivacyPreview,
  policyFromForm,
  privacyErrorMessage,
  privacyPath,
  REDACTION_IMPACT,
  REPLACEMENTS,
  raiseCategoryThreshold,
  SAMPLE_KEYS_LIMIT,
  SAMPLE_LIMIT,
  SENSITIVITIES,
  samePolicyForm,
  sampleKeys,
} from "@/lib/privacy";
import { tableCrumb } from "../tables/use-table-page";
import { PrivacySample } from "./privacy-sample";
import { usePrivacyPage } from "./use-privacy-page";

function PrivacySettings({ table, loaded }: { table: string; loaded: Privacy }) {
  // The policy that is being edited, and the tag it was read with. A policy
  // saved elsewhere meanwhile is taken up only when the person reloads.
  const [base, setBase] = useState(loaded);
  const saved = formFromPolicy(base.status.policy);
  const [form, setForm] = useState<PolicyForm>(saved);
  const [keys, setKeys] = useState("");
  const [sample, setSample] = useState<{ preview: PrivacyPreview; policy: string } | null>(null);
  const [accepted, setAccepted] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [raised, setRaised] = useState<string | null>(null);

  const current = usePrivacy(table);
  const savePolicy = useSavePrivacyPolicy(table);
  const scanSample = usePreviewPrivacyPolicy(table);

  const fieldsId = useId();
  const fieldsHelpId = useId();
  const sensitivityId = useId();
  const replacementId = useId();
  const categoriesId = useId();
  const categoriesHelpId = useId();
  const producerId = useId();
  const producerHelpId = useId();
  const keysId = useId();
  const keysHelpId = useId();
  const acceptId = useId();
  const groupId = useId();

  // A table with no policy is saved from the starting form as it stands.
  const dirty = !base.status.configured || !samePolicyForm(form, saved);
  const built = policyFromForm(form, { execution: base.status.policy?.execution });
  const policyJson = built.policy ? JSON.stringify(built.policy) : "";
  const changedElsewhere = !!current.privacy && current.privacy.etag !== base.etag;
  const redacts = form.mode !== "monitor";
  const sampledThisPolicy = sample !== null && sample.policy === policyJson;
  const typedKeys = sampleKeys(keys);

  // A policy saved elsewhere replaces one that was not being edited.
  const latest = current.privacy;
  useEffect(() => {
    if (latest && latest.etag !== base.etag && !dirty) {
      setBase(latest);
      setForm(formFromPolicy(latest.status.policy));
    }
  }, [latest, base.etag, dirty]);

  const change = (next: Partial<PolicyForm>) => {
    setForm((held) => ({ ...held, ...next }));
    setSaveError(null);
    setRaised(null);
    if (next.mode) setAccepted(false);
  };

  const adopt = (privacy: Privacy) => {
    setBase(privacy);
    setForm(formFromPolicy(privacy.status.policy));
    setSample(null);
    setAccepted(false);
    setSaveError(null);
    setRaised(null);
    scanSample.reset();
  };

  const reload = async () => {
    setSaveError(null);
    try {
      adopt(await current.reload());
    } catch (cause) {
      setSaveError(privacyErrorMessage("load", cause));
    }
  };

  const runSample = async (policy: PrivacyPolicy) => {
    const policyAtRun = JSON.stringify(policy);
    try {
      const preview = await scanSample.mutateAsync({ policy, keys: typedKeys });
      setSample({ preview, policy: policyAtRun });
    } catch {
      // The preview shows why it could not be worked out.
    }
  };

  const save = async () => {
    if (!built.policy) return;
    setSaveError(null);
    try {
      const privacy = await savePolicy.mutateAsync({ policy: built.policy, etag: base.etag });
      setBase(privacy);
      setForm(formFromPolicy(privacy.status.policy));
      setAccepted(false);
      setRaised(null);
      toast.success("Policy saved");
    } catch (cause) {
      setSaveError(privacyErrorMessage("save", cause));
    }
  };

  const raise = (category: string) => {
    const next = raiseCategoryThreshold(form, category);
    if (!next) {
      setRaised("The custom categories are not valid JSON, so the threshold was not changed.");
      return;
    }
    setForm(next.form);
    setRaised(
      `The threshold of ${category} is now ${next.threshold}. Scan the sample again to see its effect.`
    );
  };

  const saveUnavailable = built.error
    ? built.error
    : changedElsewhere
      ? "The saved policy was changed elsewhere while you were editing. Reload the policy before saving."
      : redacts && !sampledThisPolicy
        ? "Scan a sample with this policy before saving, to see what it replaces."
        : redacts && !accepted
          ? "Confirm what redaction can do to search and AI before saving."
          : null;

  return (
    <SettingsPage
      title="Privacy settings"
      back={{ label: "Privacy", href: privacyPath(table) }}
      parents={[tableCrumb(table)]}
    >
      <SettingsSection
        title="Policy"
        description={PRIVACY_DESCRIPTION}
        dirty={dirty}
        saving={savePolicy.isPending}
        onSave={() => void save()}
        saveLabel="Save policy"
        note="Saving starts a scan of the table's documents with this policy. New documents are inspected as they arrive."
        saveUnavailableReason={saveUnavailable}
        error={saveError}
        secondaryAction={{
          label: "Reload policy",
          onSelect: () => void reload(),
          pending: current.isFetching && changedElsewhere,
        }}
        preview={{
          title: "Scan sample",
          sentence: `What this policy finds in a few of the table's documents, before it is saved. A sample is never the whole table.`,
          fields: (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor={keysId}>Sample document keys</Label>
              <Textarea
                id={keysId}
                rows={3}
                className="font-mono text-sm"
                spellCheck={false}
                autoComplete="off"
                value={keys}
                onChange={(event) => setKeys(event.target.value)}
                aria-describedby={keysHelpId}
              />
              <p id={keysHelpId} className="text-sm text-muted-foreground">
                {`One key to a line, ${SAMPLE_KEYS_LIMIT} at most. Leave it empty to sample the first ${SAMPLE_LIMIT} documents by key.`}
              </p>
            </div>
          ),
          run: {
            label: "Scan sample",
            onSelect: () => {
              if (built.policy) void runSample(built.policy);
            },
            pending: scanSample.isPending,
            unavailableReason:
              built.error ??
              (typedKeys.length > SAMPLE_KEYS_LIMIT
                ? `A sample takes ${SAMPLE_KEYS_LIMIT} keys at most.`
                : undefined),
          },
          loading: scanSample.isPending,
          error: scanSample.isError
            ? {
                message: privacyErrorMessage("preview", scanSample.error),
                onRetry: () => {
                  if (built.policy) void runSample(built.policy);
                },
                retrying: scanSample.isPending,
              }
            : null,
          content: sample ? (
            <div className="flex flex-col gap-4">
              {sampledThisPolicy ? null : (
                <p role="status" className="text-sm text-muted-foreground">
                  The policy has changed since this sample was scanned. Scan the sample again to see
                  what it finds now.
                </p>
              )}
              {raised ? (
                <p role="status" className="text-sm text-foreground">
                  {raised}
                </p>
              ) : null}
              <PrivacySample
                preview={sample.preview}
                onRaiseThreshold={raise}
                disabled={savePolicy.isPending}
              />
            </div>
          ) : undefined,
        }}
      >
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={fieldsId}>Fields</Label>
          <Input
            id={fieldsId}
            className="font-mono"
            autoComplete="off"
            spellCheck={false}
            value={form.fields}
            onChange={(event) => change({ fields: event.target.value })}
            aria-describedby={fieldsHelpId}
          />
          <p id={fieldsHelpId} className="text-sm text-muted-foreground">
            The document fields to inspect, separated by commas. 64 at most.
          </p>
        </div>

        <fieldset className="flex flex-col gap-2">
          <legend id={groupId} className="mb-2 text-sm font-medium">
            Category groups
          </legend>
          {CATEGORY_GROUPS.map((group) => {
            const id = `${groupId}-${group.value}`;
            return (
              <div key={group.value} className="flex items-center gap-2">
                <Checkbox
                  id={id}
                  checked={form.groups.includes(group.value)}
                  onCheckedChange={(checked) =>
                    change({
                      groups:
                        checked === true
                          ? [...form.groups, group.value]
                          : form.groups.filter((value) => value !== group.value),
                    })
                  }
                />
                <Label htmlFor={id} className="font-normal">
                  {group.label}
                </Label>
              </div>
            );
          })}
        </fieldset>

        <fieldset className="flex flex-col gap-2">
          <legend className="mb-2 text-sm font-medium">Mode</legend>
          <RadioGroup
            value={form.mode}
            onValueChange={(value) => change({ mode: value as PolicyForm["mode"] })}
            aria-label="Mode"
            className="flex flex-col gap-3"
          >
            {MODES.map((mode) => {
              const id = `${groupId}-mode-${mode.value}`;
              return (
                <div key={mode.value} className="flex items-start gap-3">
                  <RadioGroupItem
                    id={id}
                    value={mode.value}
                    className="mt-0.5"
                    disabled={!!mode.unavailable && form.mode !== mode.value}
                  />
                  <div className="flex flex-col gap-0.5">
                    <Label htmlFor={id}>{mode.label}</Label>
                    <p className="text-sm text-muted-foreground">
                      {mode.unavailable ? `${mode.help} ${mode.unavailable}` : mode.help}
                    </p>
                  </div>
                </div>
              );
            })}
          </RadioGroup>
        </fieldset>

        {redacts ? (
          <div className="flex items-start gap-2">
            <Checkbox
              id={acceptId}
              className="mt-0.5"
              checked={accepted}
              onCheckedChange={(checked) => setAccepted(checked === true)}
            />
            <Label htmlFor={acceptId} className="font-normal leading-snug">
              {REDACTION_IMPACT}
            </Label>
          </div>
        ) : null}

        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={sensitivityId}>Sensitivity</Label>
          <Select
            value={form.sensitivity}
            onValueChange={(value) => change({ sensitivity: value as PolicyForm["sensitivity"] })}
          >
            <SelectTrigger id={sensitivityId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {SENSITIVITIES.map((entry) => (
                <SelectItem key={entry.value} value={entry.value}>
                  {entry.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <p className="text-sm text-muted-foreground">
            How sure the detector must be before it reports a finding. Thorough reports the most.
          </p>
        </div>

        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={replacementId}>Replacement</Label>
          <Select
            value={form.replacement}
            onValueChange={(value) => change({ replacement: value as PolicyForm["replacement"] })}
          >
            <SelectTrigger id={replacementId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {REPLACEMENTS.map((entry) => (
                <SelectItem key={entry.value} value={entry.value}>
                  {entry.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <p className="text-sm text-muted-foreground">
            What stands in for the text that was found.
          </p>
        </div>

        <div className="flex flex-col gap-1.5">
          <Label htmlFor={categoriesId}>Custom categories (JSON)</Label>
          <Textarea
            id={categoriesId}
            rows={Math.min(16, Math.max(4, form.categories.split("\n").length + 1))}
            className="font-mono text-sm"
            spellCheck={false}
            autoComplete="off"
            value={form.categories}
            onChange={(event) => change({ categories: event.target.value })}
            aria-describedby={categoriesHelpId}
          />
          <p id={categoriesHelpId} className="text-sm text-muted-foreground">
            {
              "Optional. An array of categories to add, or to give a group's category its own description and threshold: "
            }
            <code className="font-mono text-xs">
              {'[{"name":"customer_id","description":"Customer account numbers","threshold":0.7}]'}
            </code>
          </p>
        </div>

        <div className="flex flex-col gap-1.5">
          <Label htmlFor={producerId}>Producer (JSON)</Label>
          <Textarea
            id={producerId}
            rows={Math.min(16, Math.max(4, form.producer.split("\n").length + 1))}
            className="font-mono text-sm"
            spellCheck={false}
            autoComplete="off"
            value={form.producer}
            onChange={(event) => change({ producer: event.target.value })}
            aria-describedby={producerHelpId}
          />
          <p id={producerHelpId} className="text-sm text-muted-foreground">
            {
              "Optional. Leave it empty to use the server's own detector. An extractor or a generator of your own is named with its type, its revision and its configuration: "
            }
            <code className="font-mono text-xs">
              {
                '{"type":"extractor","revision":"v1","config":{"provider":"antfly","model":"my-model"}}'
              }
            </code>
            {
              " A provider outside this server is sent the text of the fields. Name credentials by secret, never by value."
            }
          </p>
        </div>
      </SettingsSection>
    </SettingsPage>
  );
}

/** Privacy settings: the policy of one table, with a sample of what it would find. */
export function PrivacySettingsPage() {
  const page = usePrivacyPage("settings");
  if (page.state === "notice") {
    return (
      <SettingsPage
        title="Privacy settings"
        back={{ label: "Privacy", href: privacyPath(page.table) }}
        parents={[tableCrumb(page.table)]}
        notice={page.notice}
      />
    );
  }
  if (page.state === "standing") return page.stand;
  // A table of another name is another form.
  return <PrivacySettings key={page.table} table={page.table} loaded={page.privacy} />;
}
