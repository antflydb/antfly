import {
  Badge,
  Button,
  Item,
  ItemActions,
  ItemContent,
  ItemDescription,
  ItemGroup,
  ItemTitle,
} from "@antfly/design-system";
import { Check, Copy, ExternalLink, PackageSearch } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router-dom";
import {
  type ExtractorCapability,
  getDownloadCommand,
  getModelsByType,
  getModelsWithCapability,
  type ModelType,
} from "@/data/inference-models";
import { useInferenceRegistry } from "@/hooks/use-inference-registry";
import { MODELS_PATH } from "@/lib/routes";

function CopyCommandButton({ command }: { command: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    await navigator.clipboard.writeText(command);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  return (
    <button
      type="button"
      onClick={handleCopy}
      className="shrink-0 p-1.5 rounded-md hover:bg-black/10 dark:hover:bg-white/10 transition-colors"
      title="Copy command"
    >
      {copied ? (
        <Check className="h-3.5 w-3.5 af-status-icon-success" />
      ) : (
        <Copy className="h-3.5 w-3.5 text-muted-foreground" />
      )}
    </button>
  );
}

interface NoModelsGuideProps {
  modelType: ModelType;
  requiredCapability?: ExtractorCapability;
  typeName: string;
  /** Use muted palette instead of amber (for playgrounds with a fallback mode) */
  soft?: boolean;
}

export function NoModelsGuide({
  modelType,
  requiredCapability,
  typeName,
  soft = false,
}: NoModelsGuideProps) {
  const { models, loading } = useInferenceRegistry();

  // Don't flash while loading
  if (loading) return null;

  // Get recommended models from the registry
  let recommended = getModelsByType(models, modelType);
  if (requiredCapability) {
    recommended = getModelsWithCapability(recommended, requiredCapability);
  }

  // Show up to 2 recommendations
  const suggestions = recommended.slice(0, 2);

  const containerClasses = soft
    ? "mb-4 p-4 rounded-lg border bg-muted/30 border-border"
    : "mb-4 p-4 rounded-lg border af-status-badge-warning";

  const titleClasses = soft ? "text-sm font-medium text-foreground" : "text-sm font-medium";

  const descClasses = soft ? "text-xs text-muted-foreground" : "text-xs opacity-80";

  return (
    <div className={containerClasses}>
      <div className="flex items-start gap-3">
        <PackageSearch
          className={`h-4 w-4 mt-0.5 shrink-0 ${soft ? "text-muted-foreground" : "af-status-icon-warning"}`}
        />
        <div className="flex-1 min-w-0">
          <p className={titleClasses}>No compatible {typeName} model is available</p>
          <p className={`${descClasses} mt-1`}>
            {soft
              ? `Add a compatible model for semantic ${typeName}. The fixed-token mode remains available without one.`
              : `Connect or install a ${typeName} model, then refresh model discovery.`}
          </p>

          {suggestions.length > 0 && (
            <ItemGroup className="mt-3 gap-2">
              {suggestions.map((model) => {
                const command = model.allowDownloads ? getDownloadCommand(model) : "";
                return (
                  <Item
                    key={model.id}
                    variant="outline"
                    size="xs"
                    className="gap-2 bg-background/80 p-2"
                  >
                    <ItemContent className="min-w-0">
                      <ItemTitle className="text-xs">
                        <span className="truncate font-mono">{model.name}</span>
                        {model.size && (
                          <Badge className="text-[10px] px-1.5 py-0 h-4 shrink-0">
                            {model.size}
                          </Badge>
                        )}
                      </ItemTitle>
                      <ItemDescription className="text-[11px] line-clamp-1">
                        {command ? (
                          <code className="font-mono block truncate">{command}</code>
                        ) : (
                          <>Available through {model.connectionName}</>
                        )}
                      </ItemDescription>
                    </ItemContent>
                    {command ? (
                      <ItemActions>
                        <CopyCommandButton command={command} />
                      </ItemActions>
                    ) : null}
                  </Item>
                );
              })}
            </ItemGroup>
          )}

          <div className="mt-3">
            <Button variant="link" size="sm" className="h-auto p-0 text-xs" asChild>
              <Link to={MODELS_PATH}>
                Browse all models
                <ExternalLink className="h-3 w-3 ml-1" />
              </Link>
            </Button>
          </div>
        </div>
      </div>
    </div>
  );
}
