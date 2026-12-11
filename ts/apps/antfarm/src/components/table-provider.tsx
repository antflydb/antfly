import type { ReactNode } from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { isProductEnabled } from "@/config/products";
import { TableContext } from "@/contexts/table-context";
import { useApi } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import { useTables } from "@/hooks/use-tables";
import { switchTablePath, tablePageNamesItself } from "@/lib/navigation";
import { parseTableRoute, TABLES_PATH } from "@/lib/routes";

/**
 * What the screens that have not been rebuilt on the page templates share:
 * the table the address is under, the tables to switch to, and the index
 * chosen for a request. Tables come from the same query the Tables page
 * reads, so a table that is created or dropped is known here at once.
 */
export function TableProvider({ children }: { children: ReactNode }) {
  const apiClient = useApi();
  // Nothing is asked of the server before the person is known to it: a server
  // with sign-in on refuses, and the browser answers a refusal with a prompt of its own.
  const { isAuthenticated, isLoading: isCheckingSignIn } = useAuth();
  const signedIn = isAuthenticated && !isCheckingSignIn;
  const { tables, isLoading: isLoadingTables } = useTables({
    enabled: signedIn && isProductEnabled("antfly"),
  });
  const location = useLocation();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();

  const searchParamsRef = useRef(searchParams);
  searchParamsRef.current = searchParams;
  const setSearchParamsRef = useRef(setSearchParams);
  setSearchParamsRef.current = setSearchParams;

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

  // The index is chosen for the screens that read it from here. A page built
  // from a template reads what it needs itself, and its address is left alone.
  const readsIndex = selectedTable !== "" && !tablePageNamesItself(location.pathname);

  // Discard responses from the previous table or API endpoint.
  useEffect(() => {
    let active = true;
    const fetchIndexes = async () => {
      if (!isProductEnabled("antfly") || !readsIndex) {
        setIsLoadingIndexes(false);
        setEmbeddingIndexes([]);
        setGraphIndexes([]);
        setChatIndexes([]);
        // The address belongs to the page: an `index` it holds is the page's own.
        setSelectedIndexState("");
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
  }, [selectedTable, readsIndex, apiClient, setSelectedIndex]);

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
      }}
    >
      {children}
    </TableContext.Provider>
  );
}
