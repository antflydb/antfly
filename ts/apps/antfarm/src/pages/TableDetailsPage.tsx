import {
  Accordion,
  AccordionContent,
  AccordionItem,
  AccordionTrigger,
  Alert,
  AlertDescription,
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  Checkbox,
  DashboardPage,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
  DashboardToolbar,
  Field,
  FieldDescription,
  FieldLabel,
  Input,
  MultiSelect,
  MultiSelectContent,
  MultiSelectItem,
  MultiSelectTrigger,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
  Textarea,
} from "@antfly/design-system";
import type { Table as AntflyTable, IndexStatus, QueryResult, TableStatus } from "@antfly/sdk";
import type React from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { type TablePage, tablePagePath } from "@/lib/routes";
import type { TableSchema } from "../api";
import AggregationResults from "../components/AggregationResults";
import AIQueryAssistant from "../components/AIQueryAssistant";
import DocumentBuilder from "../components/DocumentBuilder";
import { GraphIndexExplorer } from "../components/GraphIndexExplorer";
import BulkInsert from "../components/Insert";
import JsonViewer from "../components/JsonViewer";
import FieldSelector from "../components/querybuilder/FieldSelector";
import QueryBuilder from "../components/querybuilder/QueryBuilder";
import { QueryResultsList } from "../components/results";
import SearchBoxBuilder from "../components/SearchBoxBuilder";
import { DocumentArtifactsPanel } from "../components/table/DocumentArtifactsPanel";
import { TablePrivacyPanel } from "../components/table/TablePrivacyPanel";
import { TableReprocessPanel } from "../components/table/TableReprocessPanel";
import { TimeSeriesPanel } from "../components/table/TimeSeriesPanel";
import { useApi } from "../hooks/use-api-config";
import {
  type BasicField,
  generateBasicFields,
  generateSearchableFields,
  type SearchableField,
} from "../utils/fieldUtils";
import {
  builderArtifactRetrievalDefaults,
  buildTableQueryRequest,
  parseTableQueryRequest,
  requestArtifactRetrievalDefaults,
  type TableQueryMetadataState,
  tableQueryBuilderConversionBlocker,
  tableQueryErrorMessage,
  tableQueryInput,
  tableQueryJsonSafetyBlocker,
  tableQueryMetadataBlocker,
  tableRequiresSafeProjection,
} from "./table-query";

/** The model a vector index embeds with, or null for an index without one. */
function embeddingModel(index: IndexStatus): string | null {
  const embedder = (index.config as { embedder?: { model?: string } }).embedder;
  return embedder?.model || null;
}

interface TableDetailsPageProps {
  currentSection?: string;
}

const TableDetailsPage: React.FC<TableDetailsPageProps> = ({ currentSection = "overview" }) => {
  const client = useApi();
  const { tableName } = useParams<{ tableName: string }>();
  const activeTableName = useRef(tableName);
  activeTableName.current = tableName;
  const indexesRequestSequence = useRef(0);
  const tableMetadataRequestSequence = useRef(0);
  const queryAbortController = useRef<AbortController | null>(null);
  const navigate = useNavigate();
  const [indexes, setIndexes] = useState<IndexStatus[]>([]);
  const [indexesMetadataState, setIndexesMetadataState] =
    useState<TableQueryMetadataState>("loading");
  const [tableStatus, setTableStatus] = useState<TableStatus | null>(null);
  const [tableMetadataState, setTableMetadataState] = useState<TableQueryMetadataState>("loading");
  const [tableSchema, setTableSchema] = useState<TableSchema | null>(null);
  const [migration, setMigration] = useState<AntflyTable["migration"]>(undefined);
  const [error, setError] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [queryResult, setQueryResult] = useState<QueryResult | null>(null);
  const [resultSearchText, setResultSearchText] = useState("");
  const [queryIndexes, setQueryIndexes] = useState<string[]>([]);
  const [fullTextIndex, setFullTextIndex] = useState("");
  const [filterQuery, setFilterQuery] = useState(JSON.stringify({}, null, 2));
  const [semanticQuery, setSemanticQuery] = useState(JSON.stringify({}, null, 2));
  const [selectedFields, setSelectedFields] = useState<string[]>([]);
  const [includeProfile, setIncludeProfile] = useState(false);

  // Derive search modes from input content instead of toggles
  const hasSemanticQuery = query.trim().length > 0 && queryIndexes.length > 0;
  const hasFullTextQuery = query.trim().length > 0 && !hasSemanticQuery;
  const hasFilterQuery = useMemo(() => {
    try {
      const parsed = JSON.parse(filterQuery);
      return Object.keys(parsed).length > 0;
    } catch {
      return false;
    }
  }, [filterQuery]);
  const [fieldInput, setFieldInput] = useState("");

  const [queryMode, setQueryMode] = useState<"builder" | "json">("builder");

  const artifactRetrieval = useMemo(
    () =>
      builderArtifactRetrievalDefaults(indexes, query, queryIndexes, tableStatus, fullTextIndex),
    [indexes, query, queryIndexes, tableStatus, fullTextIndex]
  );
  const artifactSelectionError = hasSemanticQuery ? artifactRetrieval?.selectionError : undefined;
  const queryMetadataBlocker = tableQueryMetadataBlocker(indexesMetadataState, tableMetadataState);
  const artifactPayloadProjectionRequired = useMemo(
    () => tableRequiresSafeProjection(indexes, tableStatus),
    [indexes, tableStatus]
  );

  const semanticQueryRequest = useMemo(() => {
    return buildTableQueryRequest({
      query,
      queryIndexes,
      fullTextIndex,
      selectedFields,
      semanticQuery,
      filterQuery,
      includeProfile,
      artifactSearchFields: artifactRetrieval?.searchFields,
      artifactProjectionFields: artifactRetrieval?.projectionFields,
      returnArtifactMatches: artifactRetrieval?.returnMatches,
      requireSafeProjection: artifactPayloadProjectionRequired,
    });
  }, [
    query,
    queryIndexes,
    fullTextIndex,
    filterQuery,
    semanticQuery,
    selectedFields,
    includeProfile,
    artifactRetrieval,
    artifactPayloadProjectionRequired,
  ]);
  const semanticQueryRequestString = useMemo(
    () => JSON.stringify(semanticQueryRequest, null, 2),
    [semanticQueryRequest]
  );

  const [queryJsonString, setQueryJsonString] = useState(semanticQueryRequestString);
  const parsedJsonQuery = useMemo(() => parseTableQueryRequest(queryJsonString), [queryJsonString]);
  const isJsonQueryValid = parsedJsonQuery !== null;
  const jsonArtifactRetrieval = useMemo(
    () => requestArtifactRetrievalDefaults(indexes, parsedJsonQuery, tableStatus),
    [indexes, parsedJsonQuery, tableStatus]
  );
  const jsonQuerySafetyBlocker = tableQueryJsonSafetyBlocker(
    queryMetadataBlocker,
    artifactPayloadProjectionRequired || jsonArtifactRetrieval !== null,
    parsedJsonQuery
  );

  const handleQueryModeChange = (v: string) => {
    const mode = v as "builder" | "json";
    if (mode === "json") {
      setQueryJsonString(semanticQueryRequestString);
    } else if (mode === "builder") {
      const queryRequest = parseTableQueryRequest(queryJsonString);
      if (queryRequest) {
        const nextQueryIndexes = Array.isArray(queryRequest.indexes)
          ? queryRequest.indexes.filter((index): index is string => typeof index === "string")
          : [];
        const nextFullTextIndex =
          typeof queryRequest.full_text_index === "string" ? queryRequest.full_text_index : "";
        const nextSelectedFields = Array.isArray(queryRequest.fields)
          ? queryRequest.fields.filter((field): field is string => typeof field === "string")
          : [];
        const nextArtifactRetrieval = requestArtifactRetrievalDefaults(
          indexes,
          queryRequest,
          tableStatus
        );
        const nextQuery = tableQueryInput(queryRequest, nextArtifactRetrieval?.searchFields);

        const nextFilterQuery = JSON.stringify(queryRequest.filter_query || {}, null, 2);
        const { aggregations, limit, offset } = queryRequest;
        const semanticPart: {
          aggregations?: unknown;
          limit?: unknown;
          offset?: unknown;
        } = {};
        if (aggregations) semanticPart.aggregations = aggregations;
        if (limit !== undefined) semanticPart.limit = limit;
        if (offset !== undefined) semanticPart.offset = offset;
        const nextSemanticQuery = JSON.stringify(semanticPart, null, 2);
        const rebuilt = buildTableQueryRequest({
          query: nextQuery,
          queryIndexes: nextQueryIndexes,
          fullTextIndex: nextFullTextIndex,
          selectedFields: nextSelectedFields,
          semanticQuery: nextSemanticQuery,
          filterQuery: nextFilterQuery,
          includeProfile: queryRequest.profile === true,
          artifactSearchFields: nextArtifactRetrieval?.searchFields,
          artifactProjectionFields: nextArtifactRetrieval?.projectionFields,
          returnArtifactMatches: nextArtifactRetrieval?.returnMatches,
          requireSafeProjection: artifactPayloadProjectionRequired,
        });
        const conversionBlocker = tableQueryBuilderConversionBlocker(queryRequest, rebuilt);
        if (conversionBlocker) {
          setError(conversionBlocker);
          return;
        }

        setQueryIndexes(nextQueryIndexes);
        setFullTextIndex(nextFullTextIndex);
        setSelectedFields(nextSelectedFields);
        setIncludeProfile(queryRequest.profile === true);
        setFieldInput("");
        setQuery(nextQuery);
        setFilterQuery(nextFilterQuery);
        setSemanticQuery(nextSemanticQuery);
        setError(null);
      } else {
        setError("The query editor must contain one JSON object.");
        return;
      }
    }
    setQueryMode(mode);
  };

  const fetchIndexes = useCallback(async () => {
    if (!tableName) return;
    if (activeTableName.current !== tableName) return;
    const requestSequence = ++indexesRequestSequence.current;
    setIndexesMetadataState("loading");
    try {
      const response = await client.indexes.list(tableName);
      if (
        activeTableName.current !== tableName ||
        requestSequence !== indexesRequestSequence.current
      )
        return;
      if (!Array.isArray(response)) throw new Error("Index metadata response was empty.");
      const nextIndexes = response as IndexStatus[];
      const liveVectorIndexes = new Set(
        nextIndexes
          .filter((index) => index.config.type === "embeddings")
          .map((index) => index.config.name)
      );
      const liveFullTextIndexes = new Set(
        nextIndexes
          .filter((index) => index.config.type === "full_text")
          .map((index) => index.config.name)
      );
      setIndexes(nextIndexes);
      setQueryIndexes((current) => current.filter((name) => liveVectorIndexes.has(name)));
      setFullTextIndex((current) => (current && liveFullTextIndexes.has(current) ? current : ""));
      setIndexesMetadataState("ready");
    } catch (e) {
      if (
        activeTableName.current !== tableName ||
        requestSequence !== indexesRequestSequence.current
      )
        return;
      setIndexesMetadataState("error");
      setError(`Failed to fetch indexes for table ${tableName}.`);
      console.error(e);
    }
  }, [client, tableName]);

  const fetchTableSchema = useCallback(async () => {
    if (!tableName) return;
    if (activeTableName.current !== tableName) return;
    const requestSequence = ++tableMetadataRequestSequence.current;
    setTableMetadataState("loading");
    try {
      const response = await client.tables.get(tableName);
      if (
        activeTableName.current !== tableName ||
        requestSequence !== tableMetadataRequestSequence.current
      )
        return;
      if (!response) throw new Error("Table metadata response was empty.");
      setTableStatus(response as TableStatus);
      if (response?.schema && Object.keys(response.schema).length > 0) {
        setTableSchema(response.schema as TableSchema);
      } else {
        setTableSchema(null);
      }
      setMigration(response?.migration);
      setTableMetadataState("ready");
    } catch (e) {
      if (
        activeTableName.current !== tableName ||
        requestSequence !== tableMetadataRequestSequence.current
      )
        return;
      // Keep the last known-good metadata. Clearing it here can silently remove
      // artifact projections and turn a bounded query into a source rollup.
      setTableMetadataState("error");
      setError(tableQueryErrorMessage(e, `Failed to fetch table metadata for ${tableName}.`));
      console.error(e);
    }
  }, [client, tableName]);

  useEffect(() => {
    fetchIndexes();
    fetchTableSchema();
  }, [fetchIndexes, fetchTableSchema]);

  const refreshQueryMetadata = useCallback(async () => {
    setError(null);
    await Promise.all([fetchIndexes(), fetchTableSchema()]);
  }, [fetchIndexes, fetchTableSchema]);

  // Reset table-specific editor state when switching tables.
  useEffect(() => {
    if (!tableName) return;
    queryAbortController.current?.abort();
    queryAbortController.current = null;
    setIndexes([]);
    setIndexesMetadataState("loading");
    setTableStatus(null);
    setTableMetadataState("loading");
    setQuery("");
    setQueryResult(null);
    setQueryIndexes([]);
    setFullTextIndex("");
    setFilterQuery(JSON.stringify({}, null, 2));
    setSemanticQuery(JSON.stringify({}, null, 2));
    setSelectedFields([]);
    setIncludeProfile(false);
    setQueryMode("builder");
    setError(null);
    return () => queryAbortController.current?.abort();
  }, [tableName]);

  const handleQueryChange = (event: React.ChangeEvent<HTMLInputElement>) => {
    setQuery(event.target.value);
  };

  const handleQueryIndexChange = (value: string[]) => {
    setQueryIndexes(value);
  };

  const handleFullTextIndexChange = (value: string) => {
    setFullTextIndex(value === "__active_schema__" ? "" : value);
  };

  const handleRunQuery = useCallback(async () => {
    if (!tableName) return;
    queryAbortController.current?.abort();
    const controller = new AbortController();
    queryAbortController.current = controller;
    setError(null);
    try {
      if (queryMode === "builder" && queryMetadataBlocker) {
        setError(queryMetadataBlocker);
        return;
      }
      if (queryMode === "builder" && artifactSelectionError) {
        setError(artifactSelectionError);
        return;
      }
      if (queryMode === "json" && jsonQuerySafetyBlocker) {
        setError(jsonQuerySafetyBlocker);
        return;
      }
      const queryRequest = queryMode === "json" ? parsedJsonQuery : semanticQueryRequest;
      if (!queryRequest) {
        setError("The query editor must contain one JSON object.");
        return;
      }
      const response = await client.tables.query(tableName, queryRequest, {
        signal: controller.signal,
      });
      if (
        controller.signal.aborted ||
        queryAbortController.current !== controller ||
        activeTableName.current !== tableName
      )
        return;
      setQueryResult(response?.responses?.[0] || null);
      setResultSearchText(queryMode === "builder" ? query : "");
    } catch (e) {
      if (
        controller.signal.aborted ||
        queryAbortController.current !== controller ||
        activeTableName.current !== tableName
      )
        return;
      setError(tableQueryErrorMessage(e, `Failed to run query on table ${tableName}.`));
      console.error(e);
    } finally {
      if (queryAbortController.current === controller) {
        queryAbortController.current = null;
      }
    }
  }, [
    client,
    tableName,
    queryMode,
    query,
    parsedJsonQuery,
    semanticQueryRequest,
    artifactSelectionError,
    jsonQuerySafetyBlocker,
    queryMetadataBlocker,
  ]);

  // Global Ctrl+Enter handler for search section
  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      if (currentSection !== "semantic") return;
      if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
        event.preventDefault();
        handleRunQuery();
      }
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [currentSection, handleRunQuery]);

  const graphIndexCount = indexes.filter((idx) => idx.config.type === "graph").length;
  const hasGraphCapability = graphIndexCount > 0;
  const selectedVectorIndexes = indexes.filter((index) => queryIndexes.includes(index.config.name));
  const tableSectionPath = (page: TablePage) => tablePagePath(tableName || "", page);

  const handleFieldInputChange = (event: React.ChangeEvent<HTMLInputElement>) => {
    setFieldInput(event.target.value);
  };

  const handleFieldInputKeyDown = (event: React.KeyboardEvent<HTMLInputElement>) => {
    if (event.key === "Enter" && fieldInput.trim()) {
      event.preventDefault();
      const newField = fieldInput.trim();
      if (!selectedFields.includes(newField)) {
        setSelectedFields([...selectedFields, newField]);
      }
      setFieldInput("");
    }
  };

  const handleRemoveField = (fieldToRemove: string) => {
    setSelectedFields(selectedFields.filter((field) => field !== fieldToRemove));
  };

  const handleAddAvailableField = (field: string) => {
    if (!selectedFields.includes(field)) {
      setSelectedFields([...selectedFields, field]);
    }
  };

  // Extract available searchable field variations for QueryBuilder
  const availableSearchableFields = useMemo(() => {
    if (!tableSchema?.document_schemas) return [];

    const searchableFields: SearchableField[] = [];
    Object.values(tableSchema.document_schemas).forEach((docSchema) => {
      if (docSchema.schema?.properties) {
        Object.entries(docSchema.schema.properties).forEach(([field, property]) => {
          // Fields are indexed by default unless explicitly disabled or have non-indexed types
          const isExplicitlyNotIndexed = property["x-antfly-index"] === false;
          const types = property["x-antfly-types"] || [];
          const hasNonIndexedTypes = types.some((type) => type === "embedding" || type === "blob");

          if (!isExplicitlyNotIndexed && !hasNonIndexedTypes) {
            const schemaTypes = property.type ? [property.type] : [];
            const fieldVariations = generateSearchableFields(field, schemaTypes, types);
            searchableFields.push(...fieldVariations);
          }
        });
      }
    });

    return searchableFields.sort((a, b) => {
      // Sort by original field name first, then by variation type
      const fieldCompare = a.originalField.localeCompare(b.originalField);
      if (fieldCompare !== 0) return fieldCompare;

      // Define sort order for variations
      const variationOrder = { text: 0, keyword: 1, "2gram": 2 };
      return (
        (variationOrder[a.variation as keyof typeof variationOrder] || 999) -
        (variationOrder[b.variation as keyof typeof variationOrder] || 999)
      );
    });
  }, [tableSchema]);

  // Extract basic fields for simple field selection (no variations)
  const availableBasicFields = useMemo(() => {
    if (!tableSchema?.document_schemas) return [];

    const basicFields: BasicField[] = [];
    const processedFields = new Set<string>();

    Object.values(tableSchema.document_schemas).forEach((docSchema) => {
      if (docSchema.schema?.properties) {
        Object.entries(docSchema.schema.properties).forEach(([field, property]) => {
          // Skip if already processed or explicitly not indexed
          if (processedFields.has(field)) return;
          processedFields.add(field);

          const isExplicitlyNotIndexed = property["x-antfly-index"] === false;
          const antflyTypes = property["x-antfly-types"] || [];
          const hasNonIndexedTypes = antflyTypes.some(
            (type) => type === "embedding" || type === "blob"
          );

          if (!isExplicitlyNotIndexed && !hasNonIndexedTypes) {
            const schemaType = property.type || "unknown";
            const basicField = generateBasicFields(field, schemaType);
            basicFields.push(basicField);
          }
        });
      }
    });

    return basicFields.sort((a, b) => a.fieldName.localeCompare(b.fieldName));
  }, [tableSchema]);

  const sectionLabels: Record<string, string> = {
    semantic: "Search",
    graph: "Graph",
    faceted: "Component Builder",
    "time-series": "Time series",
    bulk: "Upload",
    "document-builder": "Manual Entry",
    artifacts: "Artifacts",
    privacy: "Privacy",
    reprocess: "Reprocess",
  };

  return (
    <DashboardPage>
      <DashboardPageHeader>
        <div>
          <DashboardPageTitle>{tableName}</DashboardPageTitle>
          <DashboardPageDescription>
            {`${sectionLabels[currentSection] ?? currentSection} for this table.`}
          </DashboardPageDescription>
        </div>
      </DashboardPageHeader>

      {migration && (
        <Alert className="af-status-badge-warning">
          <AlertDescription>
            <span className="font-medium">Schema migration in progress</span>: rebuilding full-text
            indexes. Reads are served from schema v{migration.read_schema.version} while v
            {tableSchema?.version ?? "?"} is being built.
          </AlertDescription>
        </Alert>
      )}
      {error && (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}
      <div className="space-y-6">
        {/* Search Section */}
        {currentSection === "semantic" && (
          <div className="flex flex-col gap-6">
            <DashboardToolbar>
              <h2>Query Builder</h2>
            </DashboardToolbar>
            <Tabs value={queryMode} onValueChange={(v) => handleQueryModeChange(v)}>
              <TabsList>
                <TabsTrigger value="builder">Builder</TabsTrigger>
                <TabsTrigger value="json">JSON</TabsTrigger>
              </TabsList>
              <div className="pt-3">
                <TabsContent value="builder" className="space-y-3">
                  <AIQueryAssistant
                    tableName={tableName}
                    schemaFields={availableSearchableFields.map((f) => f.originalField)}
                    currentQuery={(() => {
                      try {
                        return JSON.parse(filterQuery);
                      } catch {
                        return {};
                      }
                    })()}
                    onQueryApplied={(query) => {
                      setFilterQuery(JSON.stringify(query, null, 2));
                    }}
                    onQueryAppliedAndRun={(query) => {
                      setFilterQuery(JSON.stringify(query, null, 2));
                      // Defer run to next tick so state is updated
                      setTimeout(() => handleRunQuery(), 0);
                    }}
                  />

                  <Accordion type="multiple" defaultValue={["semantic"]} className="space-y-2">
                    {/* Field Selection - Collapsible */}
                    <AccordionItem value="fields" className="border rounded-lg bg-card/50 px-3">
                      <AccordionTrigger className="py-2.5 hover:no-underline">
                        <div className="flex items-center gap-2">
                          <span className="font-medium text-sm">Field Selection</span>
                          {selectedFields.length > 0 && (
                            <Badge className="h-5 text-xs">{selectedFields.length}</Badge>
                          )}
                        </div>
                      </AccordionTrigger>
                      <AccordionContent className="pb-3 pt-1 space-y-2.5">
                        {artifactPayloadProjectionRequired && selectedFields.length === 0 && (
                          <p className="text-xs text-muted-foreground">
                            {artifactRetrieval && artifactRetrieval.projectionFields.length > 0
                              ? `Artifact retrieval defaults to the ${artifactRetrieval.projectionFields.join(", ")} ${artifactRetrieval.projectionFields.length === 1 ? "field" : "fields"} so source files and inline URLs are not returned.`
                              : artifactRetrieval
                                ? "Generated asset output fields are not declared, so artifact retrieval defaults to identity-only results."
                                : "Artifact-backed source browsing defaults to identity-only results so large source fields are not returned."}{" "}
                            Select fields here to override that projection.
                          </p>
                        )}
                        <Input
                          id="fields-input"
                          placeholder="Type field name and press Enter"
                          value={fieldInput}
                          onChange={handleFieldInputChange}
                          onKeyDown={handleFieldInputKeyDown}
                        />
                        {selectedFields.length > 0 && (
                          <div className="flex flex-wrap gap-1.5">
                            {selectedFields.map((field) => {
                              const fieldInfo = availableBasicFields.find(
                                (f) => f.fieldName === field
                              );
                              return (
                                <Badge
                                  key={field}
                                  className="cursor-pointer hover:bg-destructive hover:text-destructive-foreground transition-colors h-6 text-xs"
                                  onClick={() => handleRemoveField(field)}
                                >
                                  {fieldInfo?.displayName || field} ×
                                </Badge>
                              );
                            })}
                          </div>
                        )}
                        <FieldSelector
                          availableFields={availableBasicFields.filter(
                            (f) => !selectedFields.includes(f.fieldName)
                          )}
                          onFieldSelect={handleAddAvailableField}
                        />
                      </AccordionContent>
                    </AccordionItem>

                    {/* Search query and optional semantic index */}
                    <AccordionItem value="semantic" className="border rounded-lg bg-card/50 px-3">
                      <AccordionTrigger className="py-2.5 hover:no-underline">
                        <span className="font-medium text-sm">Search Query</span>
                      </AccordionTrigger>
                      <AccordionContent className="pb-3 pt-1">
                        <div className="space-y-2.5">
                          {queryMetadataBlocker && (
                            <Alert
                              variant={
                                indexesMetadataState === "error" || tableMetadataState === "error"
                                  ? "destructive"
                                  : "default"
                              }
                              className="py-2 px-3"
                            >
                              <AlertDescription className="flex items-center justify-between gap-3 text-xs">
                                <span>{queryMetadataBlocker}</span>
                                {(indexesMetadataState === "error" ||
                                  tableMetadataState === "error") && (
                                  <Button
                                    type="button"
                                    variant="outline"
                                    size="sm"
                                    onClick={() => void refreshQueryMetadata()}
                                  >
                                    Retry
                                  </Button>
                                )}
                              </AlertDescription>
                            </Alert>
                          )}
                          <Field className="gap-1">
                            <FieldLabel className="text-xs">Vector Index (optional)</FieldLabel>
                            {indexes.filter((idx) => idx.config.type === "embeddings").length ===
                            0 ? (
                              <p className="text-xs text-muted-foreground">
                                No vector indexes available. Entered text will use full-text search.
                              </p>
                            ) : (
                              <MultiSelect
                                value={queryIndexes}
                                onValueChange={handleQueryIndexChange}
                              >
                                <MultiSelectTrigger placeholder="Select vector index(es)" />
                                <MultiSelectContent searchPlaceholder="Search indexes…">
                                  {indexes
                                    .filter((idx) => idx.config.type === "embeddings")
                                    .map((index) => (
                                      <MultiSelectItem
                                        key={index.config.name}
                                        value={index.config.name}
                                      >
                                        {index.config.name}
                                      </MultiSelectItem>
                                    ))}
                                </MultiSelectContent>
                              </MultiSelect>
                            )}
                            {indexes.some((idx) => idx.config.type === "embeddings") && (
                              <p className="mt-1 text-xs text-muted-foreground">
                                Select a vector index for semantic search, or clear the selection to
                                use full-text search.
                              </p>
                            )}
                          </Field>
                          {indexes.some((idx) => idx.config.type === "full_text") && (
                            <Field className="gap-1">
                              <FieldLabel className="text-xs">Full-text Index</FieldLabel>
                              <Select
                                value={fullTextIndex || "__active_schema__"}
                                onValueChange={handleFullTextIndexChange}
                                disabled={queryIndexes.length > 0}
                              >
                                <SelectTrigger>
                                  <SelectValue placeholder="Use active schema index" />
                                </SelectTrigger>
                                <SelectContent>
                                  <SelectItem value="__active_schema__">
                                    Active schema index (automatic)
                                  </SelectItem>
                                  {indexes
                                    .filter((idx) => idx.config.type === "full_text")
                                    .map((index) => (
                                      <SelectItem key={index.config.name} value={index.config.name}>
                                        {index.config.name}
                                      </SelectItem>
                                    ))}
                                </SelectContent>
                              </Select>
                              <FieldDescription className="text-xs">
                                {queryIndexes.length > 0
                                  ? "Clear vector indexes to run full-text search."
                                  : fullTextIndex
                                    ? "Queries the selected named full-text index."
                                    : "Uses the full-text index for the table's active read schema."}
                              </FieldDescription>
                            </Field>
                          )}
                          {queryIndexes.length > 1 && (
                            <Alert className="py-1.5 px-3">
                              <AlertDescription className="text-xs">
                                RRF search with multiple indexes.{" "}
                                <a
                                  href="https://learn.microsoft.com/en-us/azure/search/hybrid-search-ranking"
                                  target="_blank"
                                  rel="noreferrer"
                                  className="underline"
                                >
                                  Learn more about RRF ranking
                                </a>
                              </AlertDescription>
                            </Alert>
                          )}
                          {artifactSelectionError && (
                            <Alert variant="destructive" className="py-1.5 px-3">
                              <AlertDescription className="text-xs">
                                {artifactSelectionError}
                              </AlertDescription>
                            </Alert>
                          )}
                          <Field className="gap-1">
                            <FieldLabel className="text-xs">Query</FieldLabel>
                            <Input
                              placeholder="Enter search query..."
                              value={query}
                              onChange={handleQueryChange}
                              onKeyDown={(e) => {
                                if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
                                  e.preventDefault();
                                  handleRunQuery();
                                }
                              }}
                            />
                          </Field>
                        </div>
                      </AccordionContent>
                    </AccordionItem>

                    {/* Structured filters */}
                    <AccordionItem value="filter" className="border rounded-lg bg-card/50 px-3">
                      <AccordionTrigger className="py-2.5 hover:no-underline">
                        <span className="font-medium text-sm">Filters</span>
                      </AccordionTrigger>
                      <AccordionContent className="pb-3 pt-1">
                        <QueryBuilder
                          value={filterQuery}
                          onChange={setFilterQuery}
                          showOrderByAndFacets={false}
                          availableFields={availableSearchableFields}
                          availableBasicFields={availableBasicFields}
                        />
                      </AccordionContent>
                    </AccordionItem>
                  </Accordion>

                  <QueryBuilder
                    value={semanticQuery}
                    onChange={setSemanticQuery}
                    showQueryNode={false}
                    showLimitAndOffset={true}
                    disableOffset={hasSemanticQuery}
                    availableFields={availableSearchableFields}
                    availableBasicFields={availableBasicFields}
                  />
                  <Card>
                    <CardHeader>
                      <CardTitle className="text-base">Retrieval Settings & Trace</CardTitle>
                    </CardHeader>
                    <CardContent className="space-y-3 text-sm">
                      <div className="grid gap-3 md:grid-cols-3">
                        <div>
                          <p className="text-xs text-muted-foreground">Embedding</p>
                          <p className="font-medium">
                            {selectedVectorIndexes.length > 0
                              ? selectedVectorIndexes
                                  .map((index) => embeddingModel(index) ?? index.config.name)
                                  .join(", ")
                              : "No vector index selected"}
                          </p>
                        </div>
                        <div>
                          <p className="text-xs text-muted-foreground">Chunking</p>
                          <p className="font-medium">Configured by ingest/index pipeline</p>
                        </div>
                        <div>
                          <p className="text-xs text-muted-foreground">Reranking</p>
                          <p className="font-medium">Not enabled for this query</p>
                        </div>
                      </div>
                      <Field orientation="horizontal" className="gap-2 w-auto">
                        <Checkbox
                          id="include-retrieval-profile"
                          checked={includeProfile}
                          onCheckedChange={(checked) => setIncludeProfile(checked === true)}
                        />
                        <FieldLabel htmlFor="include-retrieval-profile" className="font-normal">
                          Request execution profile and show it as the retrieval trace
                        </FieldLabel>
                      </Field>
                    </CardContent>
                  </Card>
                </TabsContent>
                <TabsContent value="json" className="space-y-2">
                  {!isJsonQueryValid && (
                    <Alert variant="destructive">
                      <AlertDescription>
                        The current query must be one valid JSON object.
                      </AlertDescription>
                    </Alert>
                  )}
                  {jsonQuerySafetyBlocker && (
                    <Alert
                      variant={
                        indexesMetadataState === "error" || tableMetadataState === "error"
                          ? "destructive"
                          : "default"
                      }
                    >
                      <AlertDescription>{jsonQuerySafetyBlocker}</AlertDescription>
                    </Alert>
                  )}
                  <Textarea
                    aria-invalid={!isJsonQueryValid || Boolean(jsonQuerySafetyBlocker)}
                    value={queryJsonString}
                    onChange={(event: React.ChangeEvent<HTMLTextAreaElement>) =>
                      setQueryJsonString(event.target.value)
                    }
                    rows={20}
                    className="font-mono"
                    spellCheck={false}
                  />
                </TabsContent>
              </div>
            </Tabs>

            <DashboardToolbar className="flex-row items-center gap-3 md:items-center">
              <Button
                onClick={handleRunQuery}
                disabled={
                  (queryMode === "json" &&
                    (!isJsonQueryValid || Boolean(jsonQuerySafetyBlocker))) ||
                  (queryMode === "builder" && Boolean(queryMetadataBlocker)) ||
                  (queryMode === "builder" && Boolean(artifactSelectionError))
                }
                size="lg"
              >
                Run Query
              </Button>
              <span className="text-xs text-muted-foreground">
                {hasSemanticQuery && hasFilterQuery
                  ? "Running semantic search with filters"
                  : hasSemanticQuery
                    ? "Running semantic search"
                    : hasFullTextQuery && hasFilterQuery
                      ? "Running full-text search with filters"
                      : hasFullTextQuery
                        ? "Running full-text search"
                        : hasFilterQuery
                          ? "Filtering documents"
                          : "Browsing all documents"}
              </span>
            </DashboardToolbar>

            {queryResult?.aggregations && Object.keys(queryResult.aggregations).length > 0 && (
              <AggregationResults aggregations={queryResult.aggregations} className="mt-6" />
            )}

            {queryResult && (
              <Card>
                <CardHeader>
                  <CardTitle>Query Results</CardTitle>
                </CardHeader>
                <CardContent>
                  <QueryResultsList
                    result={queryResult}
                    searchText={resultSearchText}
                    tableName={tableName}
                  />
                </CardContent>
              </Card>
            )}

            {queryResult?.profile && (
              <Card>
                <CardHeader>
                  <CardTitle>Retrieval Trace</CardTitle>
                </CardHeader>
                <CardContent>
                  <JsonViewer json={queryResult.profile} />
                </CardContent>
              </Card>
            )}
          </div>
        )}

        {currentSection === "time-series" && tableName && (
          <TimeSeriesPanel key={tableName} tableName={tableName} />
        )}

        {/* Graph Explorer Section */}
        {currentSection === "graph" &&
          tableName &&
          (hasGraphCapability ? (
            <GraphIndexExplorer
              tableName={tableName}
              indexes={indexes}
              onRefreshIndexes={fetchIndexes}
            />
          ) : (
            <Card>
              <CardHeader>
                <CardTitle>Graph is not configured</CardTitle>
              </CardHeader>
              <CardContent className="space-y-3 text-sm text-muted-foreground">
                <p>
                  This table does not have a graph index yet. Add graph-capable schema or create a
                  graph index before exploring relationships.
                </p>
                <Button variant="outline" onClick={() => navigate(tableSectionPath("createIndex"))}>
                  Create graph index
                </Button>
              </CardContent>
            </Card>
          ))}

        {/* SearchBox Builder Section */}
        {currentSection === "faceted" && (
          <SearchBoxBuilder
            tableName={tableName || ""}
            tableSchema={tableSchema || undefined}
            indexes={indexes}
          />
        )}

        {/* Upload Section */}
        {currentSection === "bulk" && <BulkInsert tableName={tableName || ""} />}

        {/* Manual Entry Section */}
        {currentSection === "document-builder" && (
          <DocumentBuilder tableName={tableName || ""} schema={tableSchema} />
        )}

        {currentSection === "privacy" && (
          <TablePrivacyPanel key={tableName} tableName={tableName || ""} />
        )}

        {/* Artifacts Section */}
        {currentSection === "artifacts" && (
          <DocumentArtifactsPanel key={tableName} tableName={tableName || ""} />
        )}

        {/* Reprocess Section */}
        {currentSection === "reprocess" && (
          <TableReprocessPanel key={tableName} tableName={tableName || ""} />
        )}

        {/* Schema Section */}
      </div>
    </DashboardPage>
  );
};

export default TableDetailsPage;
