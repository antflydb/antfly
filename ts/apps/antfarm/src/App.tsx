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
import { type DraftIdentity, setDraftOwner } from "@/lib/drafts";
import { createQueryClient } from "@/lib/query-client";
import {
  ADD_SECRET_PATH,
  CLUSTER_NODES_PATH,
  CLUSTER_PATH,
  CLUSTER_RANGES_PATH,
  CONNECTIONS_PATH,
  CREATE_GRAPH_PATH,
  CREATE_TABLE_PATH,
  CREATE_USER_PATH,
  GATEWAY_PATH,
  GRAPH_QUERY_PATH,
  GRAPHS_PATH,
  LOGIN_PATH,
  MODELS_PATH,
  movedAddress,
  PLAYGROUND,
  PREFERENCES_PATH,
  ROUTES,
  RUNTIME_PROFILE_PATH,
  RUNTIME_PROFILE_SETTINGS_PATH,
  SECRETS_PATH,
  SQL_PATH,
  TABLES_PATH,
  tablePageRoute,
  USERS_PATH,
} from "@/lib/routes";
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
import { GatewayPage } from "./pages/gateway/GatewayPage";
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
import { ChunkPlaygroundPage } from "./pages/playground/ChunkPlaygroundPage";
import { EmbedPlaygroundPage } from "./pages/playground/EmbedPlaygroundPage";
import { ExtractPlaygroundPage } from "./pages/playground/ExtractPlaygroundPage";
import { KnowledgeGraphPlaygroundPage } from "./pages/playground/KnowledgeGraphPlaygroundPage";
import { ReadPlaygroundPage } from "./pages/playground/ReadPlaygroundPage";
import { RerankPlaygroundPage } from "./pages/playground/RerankPlaygroundPage";
import { TranscribePlaygroundPage } from "./pages/playground/TranscribePlaygroundPage";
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
 * Who the drafts belong to: the person signed in, the one person of a server
 * that asks nobody to sign in, or nobody known, when the page that loads the
 * console signs people in or nobody has signed in yet.
 */
function draftIdentity(username: string | null, authEnabled: boolean | null): DraftIdentity {
  if (isExternalAuthMode()) return "unknown";
  if (username !== null) return { username };
  return authEnabled === false ? "nobody" : "none";
}

/**
 * What one account loaded is never shown to the next: signing in or out
 * empties the query cache, and the drafts of a person who signed out or was
 * replaced by another account are removed.
 */
function QueriesOfOneAccount({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient();
  const auth = useAuth();
  const username = auth.user?.username ?? null;
  const { apiUrl } = useApiConfig();
  // Before the pages under it read a draft.
  setDraftOwner(apiUrl, draftIdentity(username, auth.authEnabled));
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
                        path={tablePageRoute("overview")}
                        element={
                          <Moved>
                            <TablePage />
                          </Moved>
                        }
                      />
                      <Route path={tablePageRoute("settings")} element={<TableSettingsPage />} />
                      <Route path={tablePageRoute("indexes")} element={<IndexesPage />} />
                      <Route path={tablePageRoute("createIndex")} element={<CreateIndexPage />} />
                      <Route path={ROUTES.index} element={<IndexPage />} />
                      <Route
                        path={tablePageRoute("uploadDocuments")}
                        element={<UploadDocumentsPage />}
                      />
                      <Route path={tablePageRoute("addDocument")} element={<AddDocumentPage />} />
                      <Route path={tablePageRoute("artifacts")} element={<ArtifactsPage />} />
                      <Route path={ROUTES.artifact} element={<ArtifactPage />} />
                      <Route path={tablePageRoute("reprocess")} element={<ReprocessTablePage />} />
                      <Route path={tablePageRoute("privacy")} element={<PrivacyPage />} />
                      <Route
                        path={tablePageRoute("privacyFindings")}
                        element={<PrivacyFindingsPage />}
                      />
                      <Route
                        path={tablePageRoute("privacySettings")}
                        element={<PrivacySettingsPage />}
                      />
                      <Route path={tablePageRoute("search")} element={<SearchPage />} />
                      <Route
                        path={tablePageRoute("searchComponent")}
                        element={<SearchComponentPage />}
                      />
                      <Route path={tablePageRoute("ask")} element={<AskPage />} />
                      <Route
                        path={tablePageRoute("answerPipeline")}
                        element={<AnswerPipelinePage />}
                      />
                      <Route path={tablePageRoute("timeSeries")} element={<TimeSeriesPage />} />
                      <Route path={tablePageRoute("graphIndex")} element={<GraphIndexPage />} />
                      <Route
                        path={tablePageRoute("exploreEmbeddings")}
                        element={<EmbeddingExplorerPage />}
                      />
                      <Route
                        path={tablePageRoute("exploreReranking")}
                        element={<RerankingExplorerPage />}
                      />
                      <Route
                        path={tablePageRoute("exploreChunking")}
                        element={<ChunkingExplorerPage />}
                      />
                      <Route path={tablePageRoute("evals")} element={<EvalSetsPage />} />
                      <Route path={ROUTES.createEvalSet} element={<CreateEvalSetPage />} />
                      <Route path={ROUTES.importEvalSet} element={<ImportEvalSetPage />} />
                      <Route path={ROUTES.evalSet} element={<EvalSetPage />} />
                      <Route path={ROUTES.evalItems} element={<EvalItemsPage />} />
                      <Route path={ROUTES.addEvalItem} element={<AddEvalItemPage />} />
                      <Route path={ROUTES.evaluate} element={<EvaluatePage />} />
                      <Route path={SQL_PATH} element={<SqlPage />} />
                      <Route path={GRAPHS_PATH} element={<GraphsPage />} />
                      <Route path={CREATE_GRAPH_PATH} element={<CreateGraphPage />} />
                      <Route path={ROUTES.graph} element={<GraphPage />} />
                      <Route path={ROUTES.graphSettings} element={<GraphSettingsPage />} />
                      <Route path={GRAPH_QUERY_PATH} element={<GraphQueryPage />} />
                      <Route path={CONNECTIONS_PATH} element={<ConnectionsPage />} />
                      <Route path={ROUTES.connection} element={<ConnectionPage />} />
                      <Route path={CLUSTER_PATH} element={<ClusterPage />} />
                      <Route path={CLUSTER_NODES_PATH} element={<ClusterNodesPage />} />
                      <Route path={CLUSTER_RANGES_PATH} element={<ClusterRangesPage />} />
                      {showLocalAdminRoutes && (
                        <>
                          <Route path={USERS_PATH} element={<UsersPage />} />
                          <Route path={CREATE_USER_PATH} element={<CreateUserPage />} />
                          <Route path={ROUTES.user} element={<UserPage />} />
                          <Route path={ROUTES.userPermissions} element={<UserPermissionsPage />} />
                          <Route path={ROUTES.addPermission} element={<AddPermissionPage />} />
                          <Route path={ROUTES.userSettings} element={<UserSettingsPage />} />
                        </>
                      )}
                      {showLocalAdminRoutes && (
                        <>
                          <Route path={SECRETS_PATH} element={<SecretsPage />} />
                          <Route path={ADD_SECRET_PATH} element={<AddSecretPage />} />
                          <Route path={ROUTES.secret} element={<SecretPage />} />
                          <Route path={ROUTES.secretSettings} element={<SecretSettingsPage />} />
                        </>
                      )}
                    </>
                  )}

                  {isProductEnabled("inference") && (
                    <>
                      <Route path={MODELS_PATH} element={<ModelsPage />} />
                      <Route path={ROUTES.model} element={<ModelPage />} />
                      <Route path={RUNTIME_PROFILE_PATH} element={<RuntimeProfilePage />} />
                      <Route
                        path={RUNTIME_PROFILE_SETTINGS_PATH}
                        element={<RuntimeProfileSettingsPage />}
                      />
                      <Route path={GATEWAY_PATH} element={<GatewayPage />} />
                      <Route path={PLAYGROUND.chunk} element={<ChunkPlaygroundPage />} />
                      <Route path={PLAYGROUND.extract} element={<ExtractPlaygroundPage />} />
                      <Route path={PLAYGROUND.rerank} element={<RerankPlaygroundPage />} />
                      <Route
                        path={PLAYGROUND.knowledgeGraph}
                        element={<KnowledgeGraphPlaygroundPage />}
                      />
                      <Route path={PLAYGROUND.embed} element={<EmbedPlaygroundPage />} />
                      <Route path={PLAYGROUND.read} element={<ReadPlaygroundPage />} />
                      <Route path={PLAYGROUND.transcribe} element={<TranscribePlaygroundPage />} />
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
