import {
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import {
  type Dispatch,
  type ReactNode,
  type SetStateAction,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { chatGPTErrorMessage, useChatGPT } from "@/components/chatgpt-provider";
import { getChatRequestGenerator } from "@/components/playground/chat-generator";
import {
  formatGeneratorSummary,
  GENERATOR_DEFAULT_CONFIG,
} from "@/components/playground/GeneratorSelector";
import { useGeneratorPreference } from "@/hooks/use-generator-preference";
import { useIndexes } from "@/hooks/use-indexes";
import {
  type AskOptions,
  askAddressParams,
  askErrorMessage,
  askIndexes,
  CHOOSE_GENERATOR,
  defaultAskOptions,
  readAskGenerator,
  readAskIndex,
} from "@/lib/ask";
import type { SearchIndex } from "@/lib/search";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

/** The index and the generator an address names, as one string. */
function addressKey(params: URLSearchParams): string {
  return ["index", "retrieval", "provider", "model"]
    .map((name) => params.get(name) ?? "")
    .join("|");
}

export interface AskRequest {
  question: string;
  setQuestion: Dispatch<SetStateAction<string>>;
  options: AskOptions;
  setOptions: (options: AskOptions) => void;
  /** The table's vector indexes. */
  indexes: SearchIndex[];
  /** The generator a request is sent with, or null when none is chosen. */
  generator: GeneratorConfig | null;
  /** How the choice of the generator in Preferences reads in the options. */
  defaultGenerator: { label: string; description: string };
  /** What is still needed before the question can be asked, or null. */
  needs: string | null;
  /** True when no generator is chosen on the page and none is set in Preferences. */
  noGenerator: boolean;
  /** Why the chosen generator cannot be used right now, or undefined. */
  unavailableReason: string | undefined;
  /** Empties the question and puts every option back as it began. */
  reset: () => void;
  /** The sentence for a failed question. */
  errorMessage: (error: unknown) => string;
}

/**
 * The request Ask and Answer pipeline fill in: the question and its options.
 * The index and a generator chosen on the page are kept in the address.
 */
export function useAskRequest(indexes: SearchIndex[]): AskRequest {
  const [params] = useSearchParams();
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const [question, setQuestion] = useState("");
  const [options, setOptionsState] = useState<AskOptions>(() =>
    defaultAskOptions(
      readAskIndex(params, indexes),
      readAskGenerator(params, GENERATOR_DEFAULT_CONFIG)
    )
  );

  // Arriving at another address, by a link or the back button, shows what it
  // names. The address this page wrote itself holds what is already shown.
  const key = addressKey(params);
  const written = useRef(key);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the options follow the address, and nothing else
  useEffect(() => {
    if (written.current === key) return;
    written.current = key;
    setOptionsState((current) => ({
      ...current,
      index: readAskIndex(params, indexes),
      generator: readAskGenerator(params, current.generator ?? GENERATOR_DEFAULT_CONFIG),
    }));
  }, [key]);

  const setOptions = (next: AskOptions) => {
    setOptionsState(next);
    const address = askAddressParams(params, next, indexes);
    const nextKey = addressKey(address);
    if (nextKey === key) return;
    written.current = nextKey;
    const query = address.toString();
    navigate(query ? `${pathname}?${query}` : pathname, {
      replace: true,
      preventScrollReset: true,
    });
  };

  const { dashboardGenerator: preferred } = useGeneratorPreference();
  const chatgpt = useChatGPT();
  const generator = getChatRequestGenerator(options.generator ?? preferred ?? null);
  const unavailableReason =
    generator?.provider === "chatgpt" && !chatgpt.supported
      ? (chatgpt.unavailableMessage ?? "ChatGPT plans cannot be used on this server.")
      : undefined;
  const needs = !generator ? CHOOSE_GENERATOR : !question.trim() ? "Enter a question." : null;
  const defaultGenerator = preferred
    ? {
        label: "The default generator",
        description: `Use the generator set in Preferences (${formatGeneratorSummary(preferred)}).`,
      }
    : {
        label: "The default generator",
        description: "Preferences holds no default generator. Choose one here, or set it there.",
      };

  const reset = () => {
    setQuestion("");
    setOptions(defaultAskOptions(indexes[0]?.name ?? "", null));
  };

  return {
    question,
    setQuestion,
    options,
    setOptions,
    indexes,
    generator,
    defaultGenerator,
    needs,
    noGenerator: !generator,
    unavailableReason,
    reset,
    errorMessage: (error) => askErrorMessage("ask", error, chatGPTErrorMessage),
  };
}

/**
 * What both pages share around their request: the table the address names,
 * its indexes, and what stands in while they load or when they cannot be read.
 */
export function AskFrame({
  title,
  description,
  run,
  children,
}: {
  title: string;
  description: string;
  /** The words of the run button. */
  run: string;
  children: (context: { table: Table; indexes: SearchIndex[] }) => ReactNode;
}) {
  const page = useTablePage("workbench");
  const name = page.state === "ready" ? page.table.name : "";
  const loaded = useIndexes(name, { enabled: page.state === "ready" });
  const indexes = useMemo(() => askIndexes(loaded.indexes), [loaded.indexes]);

  const stand = (props: {
    notice?: string;
    loadError?: { title: string; message: string; onRetry: () => void; retrying: boolean };
    table: string;
  }) => (
    <WorkbenchPage
      title={title}
      description={description}
      parents={[tableCrumb(props.table)]}
      notice={props.notice}
      loadError={props.loadError}
      run={{ label: run }}
      onRun={() => {}}
      onCancel={() => {}}
    >
      <WorkbenchRequest>{null}</WorkbenchRequest>
      <WorkbenchResult before="" />
    </WorkbenchPage>
  );

  if (page.state === "notice") return stand({ notice: page.notice, table: page.name });
  if (page.state === "standing") return page.stand;
  if (loaded.isLoading) return <WorkbenchPageSkeleton />;
  if (loaded.isError || loaded.denied) {
    return stand({
      table: name,
      loadError: {
        title: "Unable to load this table's indexes",
        message: askErrorMessage("load", loaded.error),
        onRetry: loaded.refetch,
        retrying: loaded.isFetching,
      },
    });
  }
  return children({ table: page.table, indexes });
}
