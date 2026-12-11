import type { TableStatus } from "@antfly/sdk";
import type { ReactNode } from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { isProductEnabled } from "@/config/products";
import { TableContext } from "@/contexts/table-context";
import { useApi } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import { switchTablePath } from "@/lib/navigation";
import { parseTableRoute, TABLES_PATH } from "@/lib/routes";
import { normalizeTablesResponse } from "@/lib/table-utils";

export function TableProvider({ children }: { children: ReactNode }) {
  const apiClient = useApi();
  // Nothing is asked of the server before the person is known to it: a server
  // with sign-in on refuses, and the browser answers a refusal with a prompt of its own.
  const { isAuthenticated, isLoading: isCheckingSignIn } = useAuth();
  const signedIn = isAuthenticated && !isCheckingSignIn;
  const location = useLocation();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();

  const searchParamsRef = useRef(searchParams);
  searchParamsRef.current = searchParams;
  const setSearchParamsRef = useRef(setSearchParams);
  setSearchParamsRef.current = setSearchParams;

  const [tables, setTables] = useState<TableStatus[]>([]);
  const [isLoadingTables, setIsLoadingTables] = useState(() => isProductEnabled("antfly"));
  const [embeddingIndexes, setEmbeddingIndexes] = useState<string[]>([]);
  const [graphIndexes, setGraphIndexes] = useState<string[]>([]);
  const [chatIndexes, setChatIndexes] = useState<string[]>([]);
  const [isLoadingIndexes, setIsLoadingIndexes] = useState(() => isProductEnabled("antfly"));
  const [selectedIndex, setSelectedIndexState] = useState(() => searchParams.get("index") || "");
  const selectedIndexRef = useRef(selectedIndex);
  selectedIndexRef.current = selectedIndex;
  const setSelectedIndex = useCallback((name: string) => {
    setSelectedIndexState(name);
    if ((searchParamsRef.current.get("index") || "") === name) return;
    setSearchParamsRef.current(
      (prev) => {
        const next = new URLSearchParams(prev);
        if (name) next.set("index", name);
        else next.delete("index");
        return next;
      },
      { replace: true }
    );
  }, []);
  useEffect(() => {
    setSelectedIndexState(searchParams.get("index") || "");
  }, [searchParams]);

  // The table is the one the address is under. Outside a table there is none.
  const selectedTable = parseTableRoute(location.pathname)?.table ?? "";

  // Choosing a table opens the same page under it.
  const pathnameRef = useRef(location.pathname);
  pathnameRef.current = location.pathname;
  const setSelectedTable = useCallback(
    (name: string) => {
      navigate(name ? switchTablePath(pathnameRef.current, name) : TABLES_PATH);
    },
    [navigate]
  );

  const tableRequestId = useRef(0);

  // Fetch tables on mount
  const refreshTables = useCallback(async () => {
    if (!isProductEnabled("antfly") || !signedIn) return;
    const requestId = ++tableRequestId.current;
    setIsLoadingTables(true);
    try {
      const response = await apiClient.tables.list();
      if (requestId === tableRequestId.current) setTables(normalizeTablesResponse(response));
    } catch {
      if (requestId === tableRequestId.current) setTables([]);
    } finally {
      if (requestId === tableRequestId.current) setIsLoadingTables(false);
    }
  }, [apiClient, signedIn]);

  useEffect(() => {
    void refreshTables();
    return () => {
      tableRequestId.current++;
    };
  }, [refreshTables]);

  // An address under a table that is gone, after a deletion or a change of
  // endpoint, moves to a table that exists, or to Tables when there is none.
  useEffect(() => {
    if (!selectedTable || isLoadingTables) return;
    if (tables.some((table) => table.name === selectedTable)) return;
    setSelectedTable(tables[0]?.name ?? "");
  }, [isLoadingTables, tables, selectedTable, setSelectedTable]);

  // Discard responses from the previous table or API endpoint.
  useEffect(() => {
    let active = true;
    const fetchIndexes = async () => {
      if (!isProductEnabled("antfly") || !selectedTable) {
        setIsLoadingIndexes(false);
        setEmbeddingIndexes([]);
        setGraphIndexes([]);
        setChatIndexes([]);
        setSelectedIndex("");
        return;
      }
      setEmbeddingIndexes([]);
      setChatIndexes([]);
      setGraphIndexes([]);
      setIsLoadingIndexes(true);
      try {
        const response = await apiClient.indexes.list(selectedTable);
        if (!active) return;
        const indexes = response || [];
        const embeddingIdxs = indexes
          .filter(
            (idx: { config?: { type?: string } }) =>
              idx.config?.type?.includes("aknn") || idx.config?.type?.includes("embedding")
          )
          .map((idx: { config?: { name?: string } }) => idx.config?.name || "")
          .filter(Boolean);
        // Chat indexes include both embedding and full-text indexes
        const chatIdxs = indexes
          .filter(
            (idx: { config?: { type?: string } }) =>
              idx.config?.type?.includes("aknn") ||
              idx.config?.type?.includes("embedding") ||
              idx.config?.type?.includes("full_text")
          )
          .map((idx: { config?: { name?: string } }) => idx.config?.name || "")
          .filter(Boolean);
        const graphIdxs = indexes
          .filter((idx: { config?: { type?: string } }) => idx.config?.type === "graph")
          .map((idx: { config?: { name?: string } }) => idx.config?.name || "")
          .filter(Boolean);
        setEmbeddingIndexes(embeddingIdxs);
        setGraphIndexes(graphIdxs);
        setChatIndexes(chatIdxs);
        const available = [...embeddingIdxs, ...chatIdxs];
        const requested = selectedIndexRef.current;
        if (!available.includes(requested)) setSelectedIndex(embeddingIdxs[0] ?? chatIdxs[0] ?? "");
      } catch {
        if (!active) return;
        setEmbeddingIndexes([]);
        setGraphIndexes([]);
        setChatIndexes([]);
        setSelectedIndex("");
      } finally {
        if (active) setIsLoadingIndexes(false);
      }
    };
    void fetchIndexes();
    return () => {
      active = false;
    };
  }, [selectedTable, apiClient, setSelectedIndex]);

  return (
    <TableContext.Provider
      value={{
        tables,
        isLoadingTables,
        selectedTable,
        setSelectedTable,
        embeddingIndexes,
        graphIndexes,
        chatIndexes,
        isLoadingIndexes,
        selectedIndex,
        setSelectedIndex,
        refreshTables,
      }}
    >
      {children}
    </TableContext.Provider>
  );
}
