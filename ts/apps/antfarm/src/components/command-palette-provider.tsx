import {
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
  Spinner,
} from "@antfly/design-system";
import {
  Bot,
  FileInput,
  HelpCircle,
  type LucideIcon,
  Plus,
  RefreshCw,
  Search,
  SunMoon,
  Table as TableIcon,
  Upload,
} from "lucide-react";
import * as React from "react";
import { useLocation, useNavigate } from "react-router-dom";
import { isProductEnabled } from "@/config/products";
import { useApiConfig } from "@/hooks/use-api-config";
import { useTheme } from "@/hooks/use-theme";
import { instanceNav, type NavGroup, tableNav } from "@/lib/navigation";
import { entryContainsText, paletteScore, rankEntries } from "@/lib/palette-match";
import { CREATE_TABLE_PATH, parseTableRoute, tablePagePath, tablePath } from "@/lib/routes";
import { type SemanticResult, semanticSearch } from "@/lib/semantic-search";

interface CommandPaletteContextType {
  isOpen: boolean;
  setIsOpen: (open: boolean) => void;
  toggle: () => void;
}

const CommandPaletteContext = React.createContext<CommandPaletteContextType | undefined>(undefined);

/** One entry of the palette. It opens a page's own route. */
interface PaletteEntry {
  id: string;
  icon: LucideIcon;
  label: string;
  href: string;
  /** The name of the sidebar group the page is in, which the typed text also matches. */
  group?: string;
}

const TOGGLE_THEME = "Toggle theme";

/** The sidebar's items, each with the name of its group. */
function groupEntries(groups: NavGroup[]): PaletteEntry[] {
  return groups.flatMap((group) => group.items.map((item) => ({ ...item, group: group.label })));
}

/** The instance's entries: its sidebar items, and "Create table". */
function instanceEntries(): PaletteEntry[] {
  const entries: PaletteEntry[] = groupEntries(instanceNav());
  if (isProductEnabled("antfly")) {
    entries.push({
      id: "create-table",
      icon: Plus,
      label: "Create table",
      href: CREATE_TABLE_PATH,
    });
  }
  return entries;
}

/** A table's entries: its sidebar items, and what is done to a table from its Overview. */
function tableEntries(table: string): PaletteEntry[] {
  return [
    ...groupEntries(tableNav(table)),
    {
      id: "upload-documents",
      icon: Upload,
      label: "Upload documents",
      href: tablePagePath(table, "uploadDocuments"),
    },
    {
      id: "add-document",
      icon: FileInput,
      label: "Add document",
      href: tablePagePath(table, "addDocument"),
    },
    {
      id: "create-index",
      icon: Plus,
      label: "Create index",
      href: tablePagePath(table, "createIndex"),
    },
    {
      id: "reprocess-table",
      icon: RefreshCw,
      label: "Reprocess table",
      href: tablePagePath(table, "reprocess"),
    },
  ];
}

/**
 * Outside any table, the entries for the table last opened, each named with
 * the table, so the palette reaches it from any page.
 */
function lastTableEntries(table: string): PaletteEntry[] {
  return [
    { id: "last-table-overview", icon: TableIcon, label: `Open ${table}`, href: tablePath(table) },
    {
      id: "last-table-search",
      icon: Search,
      label: `Search ${table}`,
      href: tablePagePath(table, "search"),
    },
    {
      id: "last-table-ask",
      icon: Bot,
      label: `Ask ${table}`,
      href: tablePagePath(table, "ask"),
    },
    {
      id: "last-table-upload",
      icon: Upload,
      label: `Upload documents to ${table}`,
      href: tablePagePath(table, "uploadDocuments"),
    },
    {
      id: "last-table-create-index",
      icon: Plus,
      label: `Create index for ${table}`,
      href: tablePagePath(table, "createIndex"),
    },
  ];
}

export function CommandPaletteProvider({ children }: { children: React.ReactNode }) {
  const [isOpen, setIsOpen] = React.useState(false);
  const [searchValue, setSearchValue] = React.useState("");
  const [semanticResults, setSemanticResults] = React.useState<SemanticResult[]>([]);
  const [isSearching, setIsSearching] = React.useState(false);
  const navigate = useNavigate();
  const { pathname } = useLocation();

  const { theme, setTheme } = useTheme();
  const { inferenceUrl } = useApiConfig();

  const table = isProductEnabled("antfly") ? (parseTableRoute(pathname)?.table ?? null) : null;
  const instance = React.useMemo(instanceEntries, []);
  // The table last opened in this tab, kept in memory only.
  const [lastTable, setLastTable] = React.useState<string | null>(null);
  React.useEffect(() => {
    if (table !== null) setLastTable(table);
  }, [table]);
  const inTable = React.useMemo(
    () =>
      table !== null ? tableEntries(table) : lastTable !== null ? lastTableEntries(lastTable) : [],
    [table, lastTable]
  );

  const toggle = React.useCallback(() => {
    setIsOpen((prev) => !prev);
  }, []);

  // ⌘K, or Ctrl+K, opens and closes the palette from anywhere.
  React.useEffect(() => {
    const down = (e: KeyboardEvent) => {
      if (e.key === "k" && (e.metaKey || e.ctrlKey)) {
        e.preventDefault();
        toggle();
      }
    };

    document.addEventListener("keydown", down);
    return () => document.removeEventListener("keydown", down);
  }, [toggle]);

  // Whether any entry, by its name or its sidebar group's, contains what was
  // typed. When none does, the phrase is matched to the closest pages by meaning.
  const hasStringMatches = React.useMemo(
    () =>
      [{ label: TOGGLE_THEME }, ...instance, ...inTable].some((entry) =>
        entryContainsText(entry, searchValue)
      ),
    [searchValue, instance, inTable]
  );

  React.useEffect(() => {
    if (hasStringMatches || searchValue.length < 2) {
      setSemanticResults((current) => (current.length > 0 ? [] : current));
      return;
    }

    setIsSearching(true);
    const timer = setTimeout(async () => {
      try {
        const results = await semanticSearch(searchValue, inferenceUrl("embed"));
        // A match is shown only when its page exists in this build.
        setSemanticResults(
          results.filter(
            (result) =>
              result.item.action === "toggle-theme" ||
              instance.some((entry) => entry.href === result.item.href)
          )
        );
      } catch (e) {
        console.error("Semantic search failed:", e);
        setSemanticResults([]);
      }
      setIsSearching(false);
    }, 300);

    return () => clearTimeout(timer);
  }, [searchValue, hasStringMatches, inferenceUrl, instance]);

  React.useEffect(() => {
    if (!isOpen) {
      setSearchValue("");
      setSemanticResults([]);
      setIsSearching(false);
    }
  }, [isOpen]);

  const open = React.useCallback(
    (href: string) => {
      setIsOpen(false);
      navigate(href);
    },
    [navigate]
  );

  const toggleTheme = React.useCallback(() => {
    setIsOpen(false);
    setTheme(theme === "system" ? "light" : theme === "light" ? "dark" : "system");
  }, [theme, setTheme]);

  const entryItem = (entry: PaletteEntry) => (
    <CommandItem
      key={entry.id}
      value={entry.label}
      keywords={entry.group ? [entry.group] : undefined}
      onSelect={() => open(entry.href)}
      className="flex cursor-pointer items-center gap-2"
    >
      <entry.icon className="h-4 w-4" />
      <span>{entry.label}</span>
    </CommandItem>
  );

  return (
    <CommandPaletteContext.Provider
      value={{
        isOpen,
        setIsOpen,
        toggle,
      }}
    >
      {children}

      <CommandDialog open={isOpen} onOpenChange={setIsOpen} filter={paletteScore}>
        <CommandInput
          placeholder="Type a command or search..."
          value={searchValue}
          onValueChange={setSearchValue}
        />
        <CommandList>
          <CommandEmpty>
            {isSearching ? (
              <div className="flex items-center justify-center gap-2 py-6">
                <Spinner className="h-4 w-4" />
                <span>Searching...</span>
              </div>
            ) : (
              "No results found."
            )}
          </CommandEmpty>

          {!hasStringMatches && semanticResults.length > 0 && (
            <CommandGroup heading="Closest matches">
              {semanticResults.map((result) => {
                const entry = instance.find((candidate) => candidate.href === result.item.href);
                const Icon = entry?.icon ?? (result.item.action ? SunMoon : HelpCircle);
                return (
                  <CommandItem
                    key={result.item.id}
                    // The typed phrase is in the value, so the palette's own filter keeps the match.
                    value={`${searchValue} ${result.item.id}`}
                    onSelect={() => (entry ? open(entry.href) : toggleTheme())}
                    className="flex cursor-pointer items-center gap-2"
                  >
                    <Icon className="h-4 w-4" />
                    <span>{entry?.label ?? TOGGLE_THEME}</span>
                  </CommandItem>
                );
              })}
            </CommandGroup>
          )}

          {inTable.length > 0 && (
            <>
              <CommandGroup heading={`Current table: ${table ?? lastTable}`}>
                {rankEntries(inTable, searchValue).map(entryItem)}
              </CommandGroup>
              <CommandSeparator />
            </>
          )}

          <CommandGroup heading="Instance">
            {rankEntries(instance, searchValue).map(entryItem)}
          </CommandGroup>

          <CommandSeparator />

          <CommandGroup heading="Appearance">
            <CommandItem
              value={TOGGLE_THEME}
              onSelect={toggleTheme}
              className="flex cursor-pointer items-center gap-2"
            >
              <SunMoon className="h-4 w-4" />
              <span>{TOGGLE_THEME}</span>
            </CommandItem>
          </CommandGroup>
        </CommandList>
      </CommandDialog>
    </CommandPaletteContext.Provider>
  );
}

// eslint-disable-next-line react-refresh/only-export-components
export function useCommandPalette() {
  const context = React.useContext(CommandPaletteContext);
  if (context === undefined) {
    throw new Error("useCommandPalette must be used within a CommandPaletteProvider");
  }
  return context;
}
