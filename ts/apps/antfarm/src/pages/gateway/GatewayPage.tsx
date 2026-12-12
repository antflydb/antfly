import { HighlightedCodeBlock, Textarea } from "@antfly/design-system";
import {
  FormField,
  RecordsTable,
  type WorkbenchFact,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
  type WorkbenchSample,
} from "@antfly/design-system/console";
import type { InferenceGatewayModel, InferenceGatewayOperation } from "@antfly/sdk";
import { useCallback, useEffect, useMemo, useRef } from "react";
import { useSearchParams } from "react-router-dom";
import { ChoiceField, TextField } from "@/components/fields";
import { useAddressForm } from "@/hooks/use-address-form";
import { useAudioAddress, useGatewayCatalog, useGatewayRun } from "@/hooks/use-gateway";
import { readView } from "@/lib/explorers";
import {
  clearGatewayDraft,
  DECISION_BATCH,
  DECISION_IMAGE,
  decides,
  decidesImages,
  defaultGatewayForm,
  formatBytes,
  GATEWAY_BEFORE,
  GATEWAY_DESCRIPTION,
  GATEWAY_EMPTY,
  GATEWAY_OFF,
  GATEWAY_OLD_PARAMS,
  GATEWAY_OPERATIONS,
  GATEWAY_PATH,
  GATEWAY_SAMPLE_LINES,
  GATEWAY_VIEWS,
  type GatewayForm,
  type GatewayResponse,
  gatewayDecisionSample,
  gatewayDraft,
  gatewayEdited,
  gatewayErrorMessage,
  gatewayFailureData,
  gatewayLanguage,
  gatewayModelDefaults,
  gatewayOperation,
  gatewayOperationPath,
  gatewayParams,
  gatewayRawResponse,
  gatewayRequest,
  gatewaySummary,
  keepGatewayDraft,
  readGatewayForm,
} from "@/lib/gateway";
import { formatToolTime, MODEL_PARAM } from "@/lib/model-playground";
import { MODELS_PATH } from "@/lib/routes";

const RUN = "Run request";

/** The address of a request, with its model. */
function gatewayAddress(form: GatewayForm): URLSearchParams {
  const params = gatewayParams(form);
  if (form.model.trim()) params.set(MODEL_PARAM, form.model.trim());
  return params;
}

/** The address without the chosen view: what tells one request from another. */
function requestKey(params: URLSearchParams): string {
  const request = new URLSearchParams(params);
  request.delete("view");
  return request.toString();
}

/** One line on the model chosen: whether it is available, how fresh the list is, what it supports. */
function availability(model: InferenceGatewayModel): string {
  const supported = Object.entries(model.gateway_capabilities ?? {})
    .filter(([, support]) => support === "supported")
    .map(([name]) => name.replaceAll("_", " "));
  return [
    `Availability: ${model.availability ?? "unknown"}.`,
    `Catalog: ${model.freshness ?? "unknown"}.`,
    supported.length > 0 ? `Supports ${supported.join(", ")}.` : "",
  ]
    .filter(Boolean)
    .join(" ");
}

/** Inference gateway: a JSON request to one of the gateway's operations, with its response. */
export function GatewayPage() {
  const catalog = useGatewayCatalog();
  const { models } = catalog;
  const gateway = useGatewayRun();
  const { cancel, clear } = gateway;
  const [params] = useSearchParams();
  const address = useAddressForm<GatewayForm>({
    path: GATEWAY_PATH,
    read: (addressParams, held) => readGatewayForm(addressParams, held, models),
    write: gatewayAddress,
    // The draft kept for the model the address names starts the form. Without
    // one, a model the address names, such as one the Models page opens here,
    // starts it.
    initial: () =>
      gatewayDraft(params) ?? defaultGatewayForm(params.get(MODEL_PARAM) ?? "", models),
    strip: GATEWAY_OLD_PARAMS,
  });
  const { form, setForm } = address;
  // The request is kept as a draft while the page is open, never in the
  // address and never in the browser's storage: it can hold an API key.
  useEffect(() => {
    keepGatewayDraft(form);
  }, [form]);
  const selected = models.find((entry) => entry.id === form.model);

  // The list of models chooses the operation and the sample of a model the
  // person has not overridden, whichever model the form holds when it arrives.
  useEffect(() => {
    if (models.length === 0) return;
    setForm((held) => gatewayModelDefaults(held, held.model, models));
  }, [models, setForm]);

  // Another request in the address, by a link or the back button, stops the
  // running request and lets its response go. The page's own runs do not.
  const key = requestKey(address.params);
  const mine = useRef(key);
  useEffect(() => {
    if (key === mine.current) return;
    mine.current = key;
    clear();
  }, [key, clear]);

  const current = gatewayRequest(form);
  const view = readView(address.params, GATEWAY_VIEWS);
  const response = gateway.response;
  const audioAddress = useAudioAddress(response?.audio ?? null);

  const runRequest = () => {
    if (!current.body) return;
    const input = { operation: form.operation, body: current.body, model: form.model.trim() };
    const next = gatewayAddress(form);
    mine.current = next.toString();
    // The address takes the request's choices, and the request is sent from here.
    address.submit(() => undefined, next);
    gateway.run(input);
  };

  const chooseModel = useCallback(
    (model: string) => {
      cancel();
      setForm((held) => gatewayModelDefaults(held, model, models));
    },
    [cancel, setForm, models]
  );

  const samples = useMemo<WorkbenchSample[]>(() => {
    const list: WorkbenchSample[] = GATEWAY_OPERATIONS.map((operation) => ({
      name: operation,
      description: GATEWAY_SAMPLE_LINES[operation],
      onSelect: () => setForm((held) => gatewayOperation(held, operation, models)),
    }));
    if (decides(selected)) {
      if (decidesImages(selected)) {
        list.push({
          name: DECISION_IMAGE,
          description: "A question about a one-pixel image.",
          onSelect: () => setForm((held) => gatewayDecisionSample(held, DECISION_IMAGE, selected)),
        });
      }
      list.push({
        name: DECISION_BATCH,
        description: "One question asked of two inputs, answered in order.",
        onSelect: () => setForm((held) => gatewayDecisionSample(held, DECISION_BATCH, selected)),
      });
    }
    return list;
  }, [models, selected, setForm]);

  const off = catalog.enabled === false;
  const failed = !!gateway.error && !gateway.running;
  const arrived = gateway.arriving;
  const nothing =
    !!response && arrived === null && !response.audio && !response.text.trim() && !failed;
  const batch = form.operation === "generate/batch";

  return (
    <WorkbenchPage
      title="Inference gateway"
      description={GATEWAY_DESCRIPTION}
      layout="stacked"
      samples={off ? undefined : samples}
      reset={
        off
          ? undefined
          : {
              label: "Reset request",
              onSelect: () => {
                clear();
                mine.current = "";
                clearGatewayDraft();
                address.reset();
                // The reset form names no model, though the address it leaves did.
                setForm(defaultGatewayForm("", models));
              },
            }
      }
      run={{
        label: RUN,
        running: gateway.running,
        needs: catalog.loading ? "Reading the server's list of models." : current.needs,
      }}
      onRun={runRequest}
      onCancel={cancel}
      missing={
        off
          ? {
              sentence: GATEWAY_OFF,
              action: { label: "Browse models", href: MODELS_PATH },
              details: models.length > 0 ? <InstalledModels models={models} /> : undefined,
            }
          : null
      }
    >
      <WorkbenchRequest>
        <TextField
          label={batch ? "Default model (optional)" : "Model"}
          help={
            selected
              ? availability(selected)
              : catalog.failed
                ? "The server's list of models could not be read. Enter a model's ID."
                : batch
                  ? "The model of each request in the batch that names none."
                  : "The model's public ID. The server's models are offered as it is typed."
          }
          value={form.model}
          suggestions={models.map((entry) => entry.id)}
          onChange={chooseModel}
        />
        <ChoiceField
          label="Operation"
          help={`Sent to ${gatewayOperationPath(form.operation)}.`}
          value={form.operation}
          options={GATEWAY_OPERATIONS.map((operation) => ({ value: operation, label: operation }))}
          onChange={(operation) =>
            setForm((held) =>
              gatewayOperation(held, operation as InferenceGatewayOperation, models)
            )
          }
        />
        <FormField
          label="JSON request"
          description="The request without its model, which the Model field adds."
          className="w-full"
        >
          {(control) => (
            <Textarea
              {...control}
              className="max-h-[60vh] min-h-56 font-mono text-sm"
              spellCheck={false}
              value={form.request}
              onChange={(event) => {
                const request = event.target.value;
                setForm((held) => gatewayEdited(held, request));
              }}
            />
          )}
        </FormField>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Response"
        before={GATEWAY_BEFORE}
        summary={response && arrived === null ? gatewaySummary(response) : undefined}
        ran={response && arrived === null ? ranFacts(response) : undefined}
        partial={arrived !== null}
        empty={nothing ? GATEWAY_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this request",
                message: gatewayErrorMessage(gateway.error),
                data: gatewayFailureData(gateway.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...GATEWAY_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "response"),
        }}
        raw={{
          request: current.body ? JSON.stringify(current.body, null, 2) : null,
          response: arrived ?? (response ? gatewayRawResponse(response) : null),
        }}
        copy={
          response && arrived === null && response.text.trim()
            ? { label: "Copy response", value: response.text }
            : undefined
        }
      >
        {arrived !== null ? (
          // The workbench announces the response once it has arrived whole.
          <HighlightedCodeBlock code={arrived} language={gatewayLanguage(arrived)} wrap />
        ) : response && !nothing ? (
          response.audio ? (
            audioAddress ? (
              <audio controls src={audioAddress} aria-label="Audio response" className="w-full">
                <track kind="captions" />
              </audio>
            ) : undefined
          ) : (
            <HighlightedCodeBlock
              code={response.text}
              language={gatewayLanguage(response.text)}
              wrap
            />
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

function ranFacts(response: GatewayResponse) {
  const more: WorkbenchFact[] = [];
  if (response.requestId) more.push({ label: "Request ID", value: response.requestId });
  more.push({ label: "Size", value: formatBytes(response.size) });
  if (response.stopped)
    more.push({ label: "Response", status: { kind: "warn", label: "Stopped" } });
  return {
    model: response.model || undefined,
    time: formatToolTime(response.took),
    more,
  };
}

/** The models installed on this server, which it does not run while public inference is off. */
function InstalledModels({ models }: { models: InferenceGatewayModel[] }) {
  return (
    <RecordsTable<InferenceGatewayModel>
      label="Installed models"
      rows={models}
      rowKey={(model) => model.id}
      columns={[
        {
          header: "Model",
          cell: (model) => <span className="break-all font-mono text-xs">{model.id}</span>,
        },
        { header: "Task", cell: (model) => model.task ?? model.tasks?.join(", ") ?? "" },
      ]}
    />
  );
}
