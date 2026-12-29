import {
  Accordion,
  AccordionContent,
  AccordionItem,
  AccordionTrigger,
  FormControl,
  FormField,
  FormItem,
  FormLabel,
  FormMessage,
  Input,
  RadioGroup,
  RadioGroupItem,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import { RepeatingGroup } from "@antfly/design-system/console";
import { type IndexEmbedderProvider, indexEmbedderProviders } from "@antfly/sdk";
import type React from "react";
import { useMemo } from "react";
import { useFieldArray, useFormContext } from "react-hook-form";
import { liveModelSuggestions, useConnectedModels } from "@/hooks/use-connections";
import ChunkingForm from "./ChunkingForm";
import { Combobox } from "./Combobox";

const staticModelSuggestions: Record<IndexEmbedderProvider, string[]> = {
  cloudflare: ["@cf/baai/bge-base-en-v1.5", "@cf/qwen/qwen3-embedding-0.6b"],
  antfly: ["all-MiniLM-L6-v2"],
  ollama: ["all-minilm", "nomic-embed-text", "embeddinggemma"],
  openai: ["text-embedding-3-small", "text-embedding-3-large"],
  openrouter: ["openai/text-embedding-3-small", "openai/text-embedding-3-large"],
  trustedrouter: ["openai/text-embedding-3-small", "openai/text-embedding-3-large"],
  gemini: ["gemini-embedding-001"],
  vertex: ["gemini-embedding-001", "text-embedding-005"],
  cohere: ["embed-v4.0", "embed-english-v3.0", "embed-multilingual-v3.0"],
  bedrock: [
    "amazon.titan-embed-text-v2:0",
    "amazon.titan-embed-image-v1",
    "cohere.embed-multilingual-v3",
    "cohere.embed-english-v3",
  ],
};

interface IndexFormProps {
  fieldPrefix?: string;
  schemaFields?: string[];
  showName?: boolean;
  allowArtifactSources?: boolean;
  /**
   * Shows one part of the form, for a page that gives each its own step: what
   * the index embeds, or the model it embeds with. Without it both are shown.
   */
  part?: "source" | "model";
}

const IndexForm: React.FC<IndexFormProps> = ({
  fieldPrefix = "",
  schemaFields = [],
  showName = true,
  allowArtifactSources = false,
  part,
}) => {
  const { control, watch, setValue } = useFormContext();
  const prefix = fieldPrefix ? `${fieldPrefix}.` : "";
  const artifactSources = useFieldArray({
    control,
    name: `${prefix}artifactSources`,
  });

  // Live model lists per configured provider from /db/v1/connections.
  const { providers: connectedProviders, loading: inferenceModelsLoading } = useConnectedModels();
  const liveEmbedders = useMemo(
    () => liveModelSuggestions(connectedProviders, "embedder"),
    [connectedProviders]
  );

  const modelSuggestions = useMemo(() => {
    const merged: Record<IndexEmbedderProvider, string[]> = {
      ...staticModelSuggestions,
    };
    // Live provider listings win over static suggestions; unconfigured or
    // failing providers keep their static lists.
    for (const [providerType, models] of Object.entries(liveEmbedders)) {
      if (models.length > 0 && providerType in merged) {
        merged[providerType as IndexEmbedderProvider] = models;
      }
    }
    return merged;
  }, [liveEmbedders]);

  const sourceType = watch(`${prefix}sourceType`, "field");
  const provider = watch(`${prefix}embedder.provider`, "ollama");

  return (
    <>
      {part !== "source" && (
        <FormField
          control={control}
          name={`${prefix}embedder.provider`}
          defaultValue="ollama"
          render={({ field }) => (
            <FormItem>
              <FormLabel>Provider</FormLabel>
              <Select
                value={field.value}
                onValueChange={(value) => {
                  field.onChange(value as IndexEmbedderProvider);
                  if (value !== "cloudflare") {
                    setValue(`${prefix}embedder.account_id`, undefined);
                    setValue(`${prefix}embedder.gateway_id`, undefined);
                  }
                }}
              >
                <FormControl>
                  <SelectTrigger>
                    <SelectValue placeholder="Select a provider" />
                  </SelectTrigger>
                </FormControl>
                <SelectContent>
                  {indexEmbedderProviders.map((p) => (
                    <SelectItem key={p} value={p}>
                      {p}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              <FormMessage />
            </FormItem>
          )}
        />
      )}
      {showName && (
        <FormField
          control={control}
          name={`${prefix}name`}
          render={({ field }) => (
            <FormItem>
              <FormLabel>Index Name</FormLabel>
              <FormControl>
                <Input placeholder="Enter index name" {...field} />
              </FormControl>
              <FormMessage />
            </FormItem>
          )}
        />
      )}
      {part !== "model" && (
        <>
          <FormField
            control={control}
            name={`${prefix}sourceType`}
            defaultValue="field"
            render={({ field }) => (
              <FormItem className="space-y-3">
                <FormLabel>Source Type</FormLabel>
                <FormControl>
                  <RadioGroup
                    onValueChange={field.onChange}
                    value={field.value}
                    className="flex space-x-2"
                  >
                    <FormItem className="flex items-center space-x-3 space-y-0">
                      <FormControl>
                        <RadioGroupItem value="field" />
                      </FormControl>
                      <FormLabel className="font-normal">Field</FormLabel>
                    </FormItem>
                    <FormItem className="flex items-center space-x-3 space-y-0">
                      <FormControl>
                        <RadioGroupItem value="template" />
                      </FormControl>
                      <FormLabel className="font-normal">Template</FormLabel>
                    </FormItem>
                    {allowArtifactSources && (
                      <FormItem className="flex items-center space-x-3 space-y-0">
                        <FormControl>
                          <RadioGroupItem value="artifacts" />
                        </FormControl>
                        <FormLabel className="font-normal">Artifacts</FormLabel>
                      </FormItem>
                    )}
                  </RadioGroup>
                </FormControl>
                <FormMessage />
              </FormItem>
            )}
          />

          {sourceType === "field" ? (
            <FormField
              control={control}
              name={`${prefix}field`}
              render={({ field }) => (
                <FormItem>
                  <FormLabel>Field</FormLabel>
                  <FormControl>
                    <Combobox
                      options={schemaFields.map((f) => ({
                        value: f,
                        label: f,
                      }))}
                      value={field.value}
                      onChange={field.onChange}
                      placeholder="Select or enter field name"
                      searchPlaceholder="Search fields..."
                      emptyText="No fields found."
                      allowCustomValue={true}
                    />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />
          ) : sourceType === "template" ? (
            <FormField
              control={control}
              name={`${prefix}template`}
              render={({ field }) => (
                <FormItem>
                  <FormLabel>Template</FormLabel>
                  <FormControl>
                    <Input type="text" {...field} />
                  </FormControl>
                  <FormMessage />
                </FormItem>
              )}
            />
          ) : (
            <div className="space-y-3 rounded-md border p-3">
              <div>
                <FormLabel>Embedding artifact streams</FormLabel>
                <p className="text-xs text-muted-foreground">
                  Add document- and chunk-level embedding outputs that share this vector space.
                </p>
              </div>
              <RepeatingGroup
                label="Artifact sources"
                noun="artifact source"
                items={artifactSources.fields}
                itemKey={(source) => source.id}
                min={1}
                max={64}
                onAdd={() =>
                  artifactSources.append({ artifact: "", sourceArtifact: "", field: "text" })
                }
                onRemove={(index) => artifactSources.remove(index)}
              >
                {(_source, index) => (
                  <div className="basis-full space-y-2 border-l border-border pl-4">
                    <FormField
                      control={control}
                      name={`${prefix}artifactSources.${index}.artifact`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>Embedding artifact</FormLabel>
                          <FormControl>
                            <Input placeholder="document_dense_v1" {...field} />
                          </FormControl>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                    <FormField
                      control={control}
                      name={`${prefix}artifactSources.${index}.sourceArtifact`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>Upstream artifact (optional)</FormLabel>
                          <FormControl>
                            <Input placeholder="document_chunks_v1" {...field} />
                          </FormControl>
                          <p className="text-xs text-muted-foreground">
                            Leave empty for a document-level vector; set a chunk artifact for chunk
                            vectors.
                          </p>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                    <FormField
                      control={control}
                      name={`${prefix}artifactSources.${index}.field`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>Embedding input field</FormLabel>
                          <FormControl>
                            <Input placeholder="text" {...field} />
                          </FormControl>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                  </div>
                )}
              </RepeatingGroup>
            </div>
          )}
        </>
      )}

      {part !== "source" && (
        <>
          <FormField
            control={control}
            name={`${prefix}embedder.model`}
            render={({ field }) => (
              <FormItem>
                <FormLabel>Embedder Model</FormLabel>
                <FormControl>
                  <Combobox
                    options={(modelSuggestions[provider as IndexEmbedderProvider] || []).map(
                      (suggestion) => ({
                        value: suggestion,
                        label: suggestion,
                      })
                    )}
                    value={field.value}
                    onChange={field.onChange}
                    placeholder="Select or enter model name"
                    searchPlaceholder="Search models..."
                    emptyText="No models found."
                    allowCustomValue={true}
                  />
                </FormControl>
                {provider === "antfly" && inferenceModelsLoading && (
                  <p className="text-xs text-muted-foreground">
                    Loading models from Antfly inference...
                  </p>
                )}
                {provider === "antfly" && !inferenceModelsLoading && (
                  <p className="text-xs text-muted-foreground">
                    {(liveEmbedders.antfly?.length ?? 0) > 0
                      ? "Select a model or enter a custom name for Antfly inference to pull."
                      : "Enter a model name (e.g., sentence-transformers/all-MiniLM-L6-v2) for Antfly inference to pull."}
                  </p>
                )}
                <FormMessage />
              </FormItem>
            )}
          />

          <Accordion type="single" collapsible className="w-full">
            <AccordionItem value="advanced-settings" className="border-b last:border-b-0">
              <AccordionTrigger>Advanced</AccordionTrigger>
              <AccordionContent>
                <div className="flex flex-col gap-3 mt-3">
                  <FormField
                    control={control}
                    name={`${prefix}dimension`}
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>Dimension</FormLabel>
                        <FormControl>
                          <Input type="number" {...field} />
                        </FormControl>
                        <FormMessage />
                      </FormItem>
                    )}
                  />

                  {sourceType !== "artifacts" && (
                    <div className="border-t pt-3 mt-3">
                      <Accordion type="single" collapsible>
                        <AccordionItem value="chunking" className="border-b last:border-b-0">
                          <AccordionTrigger>Document Chunking (Optional)</AccordionTrigger>
                          <AccordionContent>
                            <div className="flex flex-col gap-3 mt-3">
                              <p className="text-sm text-muted-foreground">
                                Configure chunking to split documents into smaller segments before
                                embedding.
                              </p>
                              <ChunkingForm fieldPrefix={`${prefix}chunker`} />
                            </div>
                          </AccordionContent>
                        </AccordionItem>
                      </Accordion>
                    </div>
                  )}

                  {provider === "cloudflare" && (
                    <>
                      <FormField
                        control={control}
                        name={`${prefix}embedder.account_id`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>Cloudflare account ID</FormLabel>
                            <FormControl>
                              <Input {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                      <FormField
                        control={control}
                        name={`${prefix}embedder.gateway_id`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>AI Gateway ID (optional)</FormLabel>
                            <FormControl>
                              <Input
                                {...field}
                                value={field.value ?? ""}
                                onChange={(event) =>
                                  field.onChange(event.target.value || undefined)
                                }
                              />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                      <FormField
                        control={control}
                        name={`${prefix}embedder.api_key`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>API token or secret reference</FormLabel>
                            <FormControl>
                              <Input type="password" {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                    </>
                  )}
                  {provider === "gemini" && (
                    <FormField
                      control={control}
                      name={`${prefix}embedder.api_key`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>API Key</FormLabel>
                          <FormControl>
                            <Input type="password" {...field} />
                          </FormControl>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                  )}
                  {provider === "openai" && (
                    <>
                      <FormField
                        control={control}
                        name={`${prefix}embedder.api_key`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>API Key</FormLabel>
                            <FormControl>
                              <Input type="password" {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                      <FormField
                        control={control}
                        name={`${prefix}embedder.url`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>Base URL</FormLabel>
                            <FormControl>
                              <Input type="text" {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                    </>
                  )}
                  {provider === "bedrock" && (
                    <>
                      <FormField
                        control={control}
                        name={`${prefix}embedder.aws_access_key_id`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>AWS Access Key ID</FormLabel>
                            <FormControl>
                              <Input type="text" {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                      <FormField
                        control={control}
                        name={`${prefix}embedder.aws_secret_access_key`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>AWS Secret Access Key</FormLabel>
                            <FormControl>
                              <Input type="password" {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                      <FormField
                        control={control}
                        name={`${prefix}embedder.region`}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>AWS Region</FormLabel>
                            <FormControl>
                              <Input type="text" {...field} />
                            </FormControl>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                    </>
                  )}
                  {provider === "ollama" && (
                    <FormField
                      control={control}
                      name={`${prefix}embedder.url`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>Base URL</FormLabel>
                          <FormControl>
                            <Input type="text" {...field} />
                          </FormControl>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                  )}
                  {provider === "cohere" && (
                    <FormField
                      control={control}
                      name={`${prefix}embedder.api_key`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>API Key</FormLabel>
                          <FormControl>
                            <Input type="password" {...field} />
                          </FormControl>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                  )}
                  {(provider === "openrouter" || provider === "trustedrouter") && (
                    <FormField
                      control={control}
                      name={`${prefix}embedder.api_key`}
                      render={({ field }) => (
                        <FormItem>
                          <FormLabel>API Key</FormLabel>
                          <FormControl>
                            <Input type="password" {...field} />
                          </FormControl>
                          <FormMessage />
                        </FormItem>
                      )}
                    />
                  )}
                </div>
              </AccordionContent>
            </AccordionItem>
          </Accordion>
        </>
      )}
    </>
  );
};

export default IndexForm;
