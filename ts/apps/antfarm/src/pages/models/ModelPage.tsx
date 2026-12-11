import { toast } from "@antfly/design-system";
import {
  type Column,
  ConfirmDialog,
  ConsoleLink,
  CopyValue,
  DetailAlert,
  DetailPage,
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  Fact,
  Facts,
  formatCount,
  Log,
  type MenuAction,
  RecordsTable,
  Related,
  StatusLabel,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useParams } from "react-router-dom";
import { isProductEnabled } from "@/config/products";
import {
  useHuggingFaceStats,
  useLoadModel,
  useModelInstances,
  useModels,
  useUnloadInstance,
} from "@/hooks/use-models";
import {
  capabilityName,
  downloadCommand,
  hardwareTargets,
  huggingFaceRepo,
  instanceStatus,
  instancesOfModel,
  loadAbsentReason,
  MODELS_PATH,
  type Model,
  type ModelInstance,
  type ModelVariant,
  modelErrorMessage,
  modelStatus,
  modelTypeName,
  modelVariants,
  tryModelPath,
  unloadUnavailable,
} from "@/lib/models";
import { connectionPath } from "@/lib/routes";

const BACK = { label: "Back to models", href: MODELS_PATH };

const RESIDENCY: Record<ModelInstance["residency_mode"], string> = {
  backend_managed: "Kept by the backend",
  streamed: "Streamed from disk",
  resident: "Held in memory",
};

const instanceColumns: Column<ModelInstance>[] = [
  { header: "ID", cell: (instance) => <span className="font-mono">{instance.id}</span> },
  { header: "Status", cell: (instance) => <StatusLabel {...instanceStatus(instance)} /> },
  { header: "Task", cell: (instance) => instance.tasks.map(modelTypeNameOfTask).join(", ") },
  { header: "Backend", cell: (instance) => instance.backend ?? "" },
  { header: "Weights", cell: (instance) => RESIDENCY[instance.residency_mode] ?? "" },
];

function modelTypeNameOfTask(task: string): string {
  return `${task.charAt(0).toUpperCase()}${task.slice(1)}`;
}

const variantColumns = (model: Model): Column<ModelVariant>[] => [
  { header: "Variant", cell: (variant) => variant.name },
  { header: "Quantization", cell: (variant) => <span className="font-mono">{variant.type}</span> },
  { header: "What it is", cell: (variant) => variant.description },
  { header: "Recommended", cell: (variant) => (variant.recommended ? "Yes" : "") },
  {
    // Each variant carries the command that downloads it.
    header: "Download command",
    cell: (variant) => {
      const command = downloadCommand(model, variant.type);
      return command ? <CopyValue value={command} label={`command for ${variant.name}`} /> : "";
    },
  },
];

function ModelDetail({ model }: { model: Model }) {
  const local = loadAbsentReason(model, true) === null;
  const loaded = useModelInstances(local);
  const loadModel = useLoadModel();
  const unloadInstance = useUnloadInstance();
  const stats = useHuggingFaceStats(huggingFaceRepo(model));
  const [unloading, setUnloading] = useState<ModelInstance | null>(null);

  const instances = instancesOfModel(loaded.instances, model);
  const absent = loadAbsentReason(model, loaded.supported);
  const loading = instances.some((instance) => instance.state === "loading");
  const command = downloadCommand(model);
  const tryPath = tryModelPath(model);
  const variants = modelVariants(model);
  const hardware = hardwareTargets(model.backends);

  const load = async () => {
    try {
      await loadModel.mutateAsync(model);
      toast.success("Model loaded");
    } catch (cause) {
      toast.error(modelErrorMessage("start", cause));
    }
  };

  const unload = async () => {
    if (!unloading) return;
    try {
      await unloadInstance.mutateAsync(unloading.id);
      toast.success("Instance unloaded");
      setUnloading(null);
    } catch (cause) {
      toast.error(modelErrorMessage("unload", cause));
    }
  };

  const menu: MenuAction[] = [];
  if (tryPath) menu.push({ label: "Try model", href: tryPath });
  if (model.sourceUrl) {
    menu.push({
      label: "View on Hugging Face",
      onSelect: () => window.open(model.sourceUrl, "_blank", "noopener,noreferrer"),
    });
  }

  return (
    <>
      <DetailPage
        title={model.name}
        status={modelStatus(model)}
        statusDetail={absent}
        identity={[{ label: "Source", value: model.source, copy: true }]}
        primaryAction={
          absent === null && instances.length === 0 && !loaded.isLoading && !loaded.isError
            ? {
                label: "Load model",
                onSelect: () => void load(),
                pending: loadModel.isPending || loading,
              }
            : undefined
        }
        menu={menu}
      >
        {loaded.isError ? (
          <DetailAlert
            kind="error"
            title="Unable to read the loaded instances"
            retry={{ onRetry: loaded.refetch, retrying: loaded.isFetching }}
          >
            {modelErrorMessage("instances", loaded.error)}
          </DetailAlert>
        ) : null}
        <Facts>
          <Fact label="Type" value={modelTypeName(model.type)} />
          <Fact
            label="Connection"
            value={
              isProductEnabled("antfly") ? (
                <ConsoleLink
                  href={connectionPath(model.connectionId)}
                  className="underline underline-offset-4"
                >
                  {model.connectionName}
                </ConsoleLink>
              ) : (
                model.connectionName
              )
            }
          />
          {model.size ? <Fact label="Size" value={model.size} /> : null}
          {model.capabilities?.length ? (
            <Fact label="Capabilities" value={model.capabilities.map(capabilityName).join(", ")} />
          ) : null}
          {model.inputs?.length ? (
            <Fact label="Inputs" value={model.inputs.map(capabilityName).join(", ")} />
          ) : null}
          {hardware ? <Fact label="Hardware targets" value={hardware} /> : null}
          {model.architecture ? <Fact label="Architecture" value={model.architecture} /> : null}
          {stats ? (
            <Fact label="Hugging Face downloads" value={formatCount(stats.downloads)} />
          ) : null}
          {stats ? <Fact label="Hugging Face likes" value={formatCount(stats.likes)} /> : null}
        </Facts>
        <Related
          title="Instances"
          description="Each instance is this model loaded by the inference server. Other people's requests use the same instances."
        >
          <RecordsTable
            label="Instances"
            rows={instances}
            rowKey={(instance) => instance.id}
            columns={instanceColumns}
            rowAction={(instance) => ({
              label: "Unload instance",
              rowName: instance.id,
              onSelect: () => setUnloading(instance),
              unavailableReason: unloadUnavailable(instance),
            })}
          />
        </Related>
        <Related title="Variants" description="The forms this model can be downloaded in.">
          <RecordsTable
            label="Variants"
            rows={variants}
            rowKey={(variant) => variant.type}
            columns={variantColumns(model)}
          />
        </Related>
        <Log
          title="Download command"
          description={
            model.inRegistry
              ? "Run it where the inference server runs."
              : "Run it where the inference server runs. It downloads the model from Hugging Face and converts it."
          }
          value={command}
          copyName="command"
        />
      </DetailPage>
      <ConfirmDialog
        open={unloading !== null}
        onOpenChange={(open) => {
          if (!open) setUnloading(null);
        }}
        title={`Unload ${model.name}?`}
        consequence="Requests that use this model wait while it is loaded again. Other people who use this server are affected too."
        confirmLabel="Unload instance"
        onConfirm={() => void unload()}
        pending={unloadInstance.isPending}
      />
    </>
  );
}

/** Model: one model, the instances of it that are loaded and how to download it. */
export function ModelPage() {
  const id = useParams<{ modelId: string }>().modelId ?? "";
  const loaded = useModels();
  if (loaded.isLoading) return <DetailPageSkeleton />;
  if (loaded.isError) {
    return (
      <DetailPageError
        title="Unable to load this model"
        message={modelErrorMessage("load", null)}
        onRetry={loaded.refetch}
        back={BACK}
      />
    );
  }
  const model = loaded.models.find((candidate) => candidate.id === id);
  if (!model) {
    return (
      <DetailPageNotFound
        title="Model not found"
        message="No connection of this instance lists this model. It may have been removed, or its connection may be unreachable."
        back={BACK}
      />
    );
  }
  return <ModelDetail key={model.id} model={model} />;
}
