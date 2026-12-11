import { QueryClientProvider, useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useEffect, useRef, useState } from "react";
import { Navigate, Route, Routes, useLocation } from "react-router-dom";
import { ApiConfigProvider } from "@/components/api-config-provider";
import { AuthProvider } from "@/components/auth-provider";
import { ChatGPTProvider } from "@/components/chatgpt-provider";
import { CommandPaletteProvider } from "@/components/command-palette-provider";
import { ErrorBoundary } from "@/components/error-boundary";
import { GeneratorPreferenceProvider } from "@/components/generator-preference-provider";
import { AppShell } from "@/components/layout/app-shell";
import { Console } from "@/components/layout/console";
import { PrivateRoute } from "@/components/private-route";
import { getDefaultRoute, isProductEnabled } from "@/config/products";
import { useApiConfig } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import { ThemeProvider } from "@/hooks/use-theme";
import { setDraftOwner } from "@/lib/drafts";
import { CREATE_GRAPH_PATH } from "@/lib/graphs";
import { createQueryClient } from "@/lib/query-client";
import {
  CLUSTER_NODES_PATH,
  CLUSTER_PATH,
  CLUSTER_RANGES_PATH,
  CONNECTIONS_PATH,
  CREATE_TABLE_PATH,
  GATEWAY_PATH,
  GRAPH_QUERY_PATH,
  GRAPHS_PATH,
  LOGIN_PATH,
  MODELS_PATH,
  movedAddress,
  PREFERENCES_PATH,
  RUNTIME_PROFILE_PATH,
  RUNTIME_PROFILE_SETTINGS_PATH,
  SECRETS_PATH,
  SQL_PATH,
  TABLE_PAGES,
  TABLES_PATH,
  TOOLS,
  USERS_PATH,
} from "@/lib/routes";
import { ADD_SECRET_PATH } from "@/lib/secrets";
import { CREATE_USER_PATH } from "@/lib/users";
import { isExternalAuthMode } from "@/runtime-config";
import { ArtifactPage } from "./pages/artifacts/ArtifactPage";
import { ArtifactsPage } from "./pages/artifacts/ArtifactsPage";
import { ReprocessTablePage } from "./pages/artifacts/ReprocessTablePage";
import { AnswerPipelinePage } from "./pages/ask/AnswerPipelinePage";
import { AskPage } from "./pages/ask/AskPage";
import { ClusterNodesPage } from "./pages/cluster/ClusterNodesPage";
import { ClusterPage } from "./pages/cluster/ClusterPage";
import { ClusterRangesPage } from "./pages/cluster/ClusterRangesPage";
import { ConnectionPage } from "./pages/connections/ConnectionPage";
import { ConnectionsPage } from "./pages/connections/ConnectionsPage";
import { AddDocumentPage } from "./pages/documents/AddDocumentPage";
import { UploadDocumentsPage } from "./pages/documents/UploadDocumentsPage";
import { AddEvalItemPage } from "./pages/evals/AddEvalItemPage";
import { CreateEvalSetPage } from "./pages/evals/CreateEvalSetPage";
import { EvalItemsPage } from "./pages/evals/EvalItemsPage";
import { EvalSetPage } from "./pages/evals/EvalSetPage";
import { EvalSetsPage } from "./pages/evals/EvalSetsPage";
import { EvaluatePage } from "./pages/evals/EvaluatePage";
import { ImportEvalSetPage } from "./pages/evals/ImportEvalSetPage";
import { ChunkingExplorerPage } from "./pages/explorers/ChunkingExplorerPage";
import { EmbeddingExplorerPage } from "./pages/explorers/EmbeddingExplorerPage";
import { RerankingExplorerPage } from "./pages/explorers/RerankingExplorerPage";
import { GraphIndexPage } from "./pages/graph-index/GraphIndexPage";
import { CreateGraphPage } from "./pages/graphs/CreateGraphPage";
import { GraphPage } from "./pages/graphs/GraphPage";
import { GraphQueryPage } from "./pages/graphs/GraphQueryPage";
import { GraphSettingsPage } from "./pages/graphs/GraphSettingsPage";
import { GraphsPage } from "./pages/graphs/GraphsPage";
import { CreateIndexPage } from "./pages/indexes/CreateIndexPage";
import { IndexesPage } from "./pages/indexes/IndexesPage";
import { IndexPage } from "./pages/indexes/IndexPage";
import { ModelPage } from "./pages/models/ModelPage";
import { ModelsPage } from "./pages/models/ModelsPage";
import { PreferencesPage } from "./pages/PreferencesPage";
import { PrivacyFindingsPage } from "./pages/privacy/PrivacyFindingsPage";
import { PrivacyPage } from "./pages/privacy/PrivacyPage";
import { PrivacySettingsPage } from "./pages/privacy/PrivacySettingsPage";
import { RuntimeProfilePage } from "./pages/runtime-profile/RuntimeProfilePage";
import { RuntimeProfileSettingsPage } from "./pages/runtime-profile/RuntimeProfileSettingsPage";
import { SignInPage } from "./pages/SignInPage";
import { SearchComponentPage } from "./pages/search/SearchComponentPage";
import { SearchPage } from "./pages/search/SearchPage";
import { AddSecretPage } from "./pages/secrets/AddSecretPage";
import { SecretPage } from "./pages/secrets/SecretPage";
import { SecretSettingsPage } from "./pages/secrets/SecretSettingsPage";
import { SecretsPage } from "./pages/secrets/SecretsPage";
import { SqlPage } from "./pages/sql/SqlPage";
import { CreateTablePage } from "./pages/tables/CreateTablePage";
import { TablePage } from "./pages/tables/TablePage";
import { TableSettingsPage } from "./pages/tables/TableSettingsPage";
import { TablesPage } from "./pages/tables/TablesPage";
import { TimeSeriesPage } from "./pages/time-series/TimeSeriesPage";
import { ChunkToolPage } from "./pages/tools/ChunkToolPage";
import { EmbedToolPage } from "./pages/tools/EmbedToolPage";
import { ExtractToolPage } from "./pages/tools/ExtractToolPage";
import { GatewayToolPage } from "./pages/tools/GatewayToolPage";
import { KnowledgeGraphToolPage } from "./pages/tools/KnowledgeGraphToolPage";
import { ReadToolPage } from "./pages/tools/ReadToolPage";
import { RerankToolPage } from "./pages/tools/RerankToolPage";
import { TranscribeToolPage } from "./pages/tools/TranscribeToolPage";
import { AddPermissionPage } from "./pages/users/AddPermissionPage";
import { CreateUserPage } from "./pages/users/CreateUserPage";
import { UserPage } from "./pages/users/UserPage";
import { UserPermissionsPage } from "./pages/users/UserPermissionsPage";
import { UserSettingsPage } from "./pages/users/UserSettingsPage";
import { UsersPage } from "./pages/users/UsersPage";

/** An address that is not a page: an old one goes where it moved to, and any other to the first page. */
function UnknownRoute() {
  const location = useLocation();
  return (
    <Navigate to={movedAddress(location.pathname, location.search) ?? getDefaultRoute()} replace />
  );
}

/** Sends an old address on before the page under it is drawn. */
function Moved({ children }: { children: ReactNode }) {
  const location = useLocation();
  const moved = movedAddress(location.pathname, location.search);
  return moved ? <Navigate to={moved} replace /> : children;
}

/**
 * What one account loaded is never shown to the next: signing in or out
 * empties the query cache, and the drafts of a person who signed out or was
 * replaced by another account are removed.
 */
function QueriesOfOneAccount({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient();
  const username = useAuth().user?.username ?? null;
  const { apiUrl } = useApiConfig();
  // Before the pages under it read a draft.
  setDraftOwner(apiUrl, username);
  const loadedFor = useRef(username);
  useEffect(() => {
    if (loadedFor.current === username) return;
    loadedFor.current = username;
    queryClient.clear();
  }, [username, queryClient]);
  return children;
}

function AppContent() {
  const showLocalAdminRoutes = !isExternalAuthMode();

  return (
    <Routes>
      <Route
        path={LOGIN_PATH}
        element={
          <Console>
            <SignInPage />
          </Console>
        }
      />
      <Route
        path="/*"
        element={
          <PrivateRoute>
            <Console>
              <AppShell>
                <Routes>
                  {isProductEnabled("antfly") && (
                    <>
                      <Route path={TABLES_PATH} element={<TablesPage />} />
                      <Route path={CREATE_TABLE_PATH} element={<CreateTablePage />} />
                      <Route
                        path="/tables/:tableName"
                        element={
                          <Moved>
                            <TablePage />
                          </Moved>
                        }
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.settings}`}
                        element={<TableSettingsPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.indexes}`}
                        element={<IndexesPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.createIndex}`}
                        element={<CreateIndexPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.indexes}/:indexName`}
                        element={<IndexPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.uploadDocuments}`}
                        element={<UploadDocumentsPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.addDocument}`}
                        element={<AddDocumentPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.artifacts}`}
                        element={<ArtifactsPage />}
                      />
                      <Route
                        path="/tables/:tableName/documents/:documentKey/artifacts/:artifactName"
                        element={<ArtifactPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.reprocess}`}
                        element={<ReprocessTablePage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.privacy}`}
                        element={<PrivacyPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.privacyFindings}`}
                        element={<PrivacyFindingsPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.privacySettings}`}
                        element={<PrivacySettingsPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.search}`}
                        element={<SearchPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.searchComponent}`}
                        element={<SearchComponentPage />}
                      />
                      <Route path={`/tables/:tableName/${TABLE_PAGES.ask}`} element={<AskPage />} />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.answerPipeline}`}
                        element={<AnswerPipelinePage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.timeSeries}`}
                        element={<TimeSeriesPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.graphIndex}`}
                        element={<GraphIndexPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.exploreEmbeddings}`}
                        element={<EmbeddingExplorerPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.exploreReranking}`}
                        element={<RerankingExplorerPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.exploreChunking}`}
                        element={<ChunkingExplorerPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}`}
                        element={<EvalSetsPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}/new`}
                        element={<CreateEvalSetPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}/import`}
                        element={<ImportEvalSetPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}/:setName`}
                        element={<EvalSetPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}/:setName/items`}
                        element={<EvalItemsPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}/:setName/items/new`}
                        element={<AddEvalItemPage />}
                      />
                      <Route
                        path={`/tables/:tableName/${TABLE_PAGES.evals}/:setName/run`}
                        element={<EvaluatePage />}
                      />
                      <Route path={SQL_PATH} element={<SqlPage />} />
                      <Route path={GRAPHS_PATH} element={<GraphsPage />} />
                      <Route path={CREATE_GRAPH_PATH} element={<CreateGraphPage />} />
                      <Route path={`${GRAPHS_PATH}/:graphName`} element={<GraphPage />} />
                      <Route
                        path={`${GRAPHS_PATH}/:graphName/settings`}
                        element={<GraphSettingsPage />}
                      />
                      <Route path={GRAPH_QUERY_PATH} element={<GraphQueryPage />} />
                      <Route path={CONNECTIONS_PATH} element={<ConnectionsPage />} />
                      <Route
                        path={`${CONNECTIONS_PATH}/:connectionId`}
                        element={<ConnectionPage />}
                      />
                      <Route path={CLUSTER_PATH} element={<ClusterPage />} />
                      <Route path={CLUSTER_NODES_PATH} element={<ClusterNodesPage />} />
                      <Route path={CLUSTER_RANGES_PATH} element={<ClusterRangesPage />} />
                      {showLocalAdminRoutes && (
                        <>
                          <Route path={USERS_PATH} element={<UsersPage />} />
                          <Route path={CREATE_USER_PATH} element={<CreateUserPage />} />
                          <Route path={`${USERS_PATH}/:username`} element={<UserPage />} />
                          <Route
                            path={`${USERS_PATH}/:username/permissions`}
                            element={<UserPermissionsPage />}
                          />
                          <Route
                            path={`${USERS_PATH}/:username/permissions/new`}
                            element={<AddPermissionPage />}
                          />
                          <Route
                            path={`${USERS_PATH}/:username/settings`}
                            element={<UserSettingsPage />}
                          />
                        </>
                      )}
                      {showLocalAdminRoutes && (
                        <>
                          <Route path={SECRETS_PATH} element={<SecretsPage />} />
                          <Route path={ADD_SECRET_PATH} element={<AddSecretPage />} />
                          <Route path={`${SECRETS_PATH}/:secretKey`} element={<SecretPage />} />
                          <Route
                            path={`${SECRETS_PATH}/:secretKey/settings`}
                            element={<SecretSettingsPage />}
                          />
                        </>
                      )}
                    </>
                  )}

                  {isProductEnabled("inference") && (
                    <>
                      <Route path={MODELS_PATH} element={<ModelsPage />} />
                      <Route path={`${MODELS_PATH}/:modelId`} element={<ModelPage />} />
                      <Route path={RUNTIME_PROFILE_PATH} element={<RuntimeProfilePage />} />
                      <Route
                        path={RUNTIME_PROFILE_SETTINGS_PATH}
                        element={<RuntimeProfileSettingsPage />}
                      />
                      <Route path={GATEWAY_PATH} element={<GatewayToolPage />} />
                      <Route path={TOOLS.chunk} element={<ChunkToolPage />} />
                      <Route path={TOOLS.extract} element={<ExtractToolPage />} />
                      <Route path={TOOLS.rerank} element={<RerankToolPage />} />
                      <Route path={TOOLS.knowledgeGraph} element={<KnowledgeGraphToolPage />} />
                      <Route path={TOOLS.embed} element={<EmbedToolPage />} />
                      <Route path={TOOLS.read} element={<ReadToolPage />} />
                      <Route path={TOOLS.transcribe} element={<TranscribeToolPage />} />
                    </>
                  )}

                  <Route path={PREFERENCES_PATH} element={<PreferencesPage />} />
                  <Route path="*" element={<UnknownRoute />} />
                </Routes>
              </AppShell>
            </Console>
          </PrivateRoute>
        }
      />
    </Routes>
  );
}

function App() {
  const [queryClient] = useState(createQueryClient);
  return (
    <ThemeProvider>
      <ErrorBoundary>
        <QueryClientProvider client={queryClient}>
          <ApiConfigProvider>
            <AuthProvider>
              <QueriesOfOneAccount>
                <ChatGPTProvider>
                  <GeneratorPreferenceProvider>
                    <CommandPaletteProvider>
                      <AppContent />
                    </CommandPaletteProvider>
                  </GeneratorPreferenceProvider>
                </ChatGPTProvider>
              </QueriesOfOneAccount>
            </AuthProvider>
          </ApiConfigProvider>
        </QueryClientProvider>
      </ErrorBoundary>
    </ThemeProvider>
  );
}

export default App;
