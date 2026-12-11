import {
  Alert,
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  type ColumnDef,
  DashboardPage,
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
  DataTable,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
  Field,
  FieldLabel,
  Input,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import { AlertTriangle, Eye, EyeOff, KeyRound, Plus, Trash2 } from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";
import { NoSecretsState } from "@/components/branded-empty-state";
import { useApiConfig } from "../hooks/use-api-config";
import { useAuth } from "../hooks/use-auth";

interface SecretEntry {
  key: string;
  status: "configured_file" | "configured_env" | "configured_both";
  source?: string;
  managed?: boolean;
  env_var?: string;
  created_at?: string;
  updated_at?: string;
}

interface SecretList {
  writable?: boolean;
  secrets: SecretEntry[];
}

const COMMON_SECRETS = [
  { key: "openai.api_key", label: "OpenAI" },
  { key: "anthropic.api_key", label: "Anthropic" },
  { key: "gemini.api_key", label: "Gemini" },
  { key: "cohere.api_key", label: "Cohere" },
  { key: "openrouter.api_key", label: "OpenRouter" },
];

function statusBadge(status: SecretEntry["status"]) {
  switch (status) {
    case "configured_file":
      return <Badge className="af-status-badge-success">File</Badge>;
    case "configured_env":
      return <Badge className="af-status-badge-info">Env Var</Badge>;
    case "configured_both":
      return <Badge className="af-status-badge-success">Both</Badge>;
  }
}

export function SecretsPage() {
  const { credentials } = useAuth();
  const { apiUrl } = useApiConfig();
  const [secrets, setSecrets] = useState<SecretEntry[]>([]);
  const [isLoading, setIsLoading] = useState(false);
  const [error, setError] = useState("");
  const [writable, setWritable] = useState(false);

  // Add secret dialog state
  const [addDialogOpen, setAddDialogOpen] = useState(false);
  const [newKey, setNewKey] = useState("");
  const [newValue, setNewValue] = useState("");
  const [showValue, setShowValue] = useState(false);
  const [addError, setAddError] = useState("");
  const [selectedPreset, setSelectedPreset] = useState("");
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [secretToDelete, setSecretToDelete] = useState<string | null>(null);

  // Use the active endpoint session for secret management.
  const authHeaders = useMemo(() => {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
    };
    if (credentials) {
      headers.Authorization = `Basic ${btoa(`${credentials.username}:${credentials.password}`)}`;
    }
    return headers;
  }, [credentials]);

  // Fetch secrets list
  const fetchSecrets = useCallback(async () => {
    try {
      setIsLoading(true);
      setError("");
      const response = await fetch(`${apiUrl}/secrets`, { headers: authHeaders });
      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }
      const data = (await response.json()) as SecretList;
      setSecrets(data.secrets || []);
      setWritable(data.writable === true);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load secrets");
    } finally {
      setIsLoading(false);
    }
  }, [apiUrl, authHeaders]);

  // Add secret
  const handleAddSecret = async () => {
    setAddError("");
    const key = newKey.trim();
    if (!key || !newValue) {
      setAddError("Key and value are required");
      return;
    }

    if (!/^[a-zA-Z0-9._-]+$/.test(key)) {
      setAddError("Invalid key format. Use letters, numbers, dots, dashes, or underscores.");
      return;
    }

    try {
      const response = await fetch(`${apiUrl}/secrets/${encodeURIComponent(key)}`, {
        method: "PUT",
        headers: authHeaders,
        body: JSON.stringify({ value: newValue }),
      });
      if (!response.ok) {
        const data = await response.json();
        throw new Error(data.error || "Failed to store secret");
      }
      setAddDialogOpen(false);
      setNewKey("");
      setNewValue("");
      setShowValue(false);
      setSelectedPreset("");
      fetchSecrets();
    } catch (err) {
      setAddError(err instanceof Error ? err.message : "Failed to store secret");
    }
  };

  // Delete secret
  const handleDeleteSecret = useCallback((key: string) => {
    setSecretToDelete(key);
    setDeleteDialogOpen(true);
  }, []);

  const confirmDeleteSecret = async () => {
    if (!secretToDelete) return;
    try {
      const response = await fetch(`${apiUrl}/secrets/${encodeURIComponent(secretToDelete)}`, {
        method: "DELETE",
        headers: authHeaders,
      });
      if (!response.ok && response.status !== 204) {
        const data = await response.json();
        throw new Error(data.error || "Failed to delete secret");
      }
      fetchSecrets();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to delete secret");
    } finally {
      setDeleteDialogOpen(false);
      setSecretToDelete(null);
    }
  };

  // Handle preset selection
  const handlePresetChange = (value: string) => {
    setSelectedPreset(value);
    if (value && value !== "custom") {
      setNewKey(value);
    } else {
      setNewKey("");
    }
  };

  // Load secrets on mount
  useEffect(() => {
    fetchSecrets();
  }, [fetchSecrets]);

  const secretColumns = useMemo<ColumnDef<SecretEntry>[]>(() => {
    const cols: ColumnDef<SecretEntry>[] = [
      {
        accessorKey: "key",
        header: "Key",
        cell: ({ row }) => <span className="font-mono text-sm">{row.original.key}</span>,
      },
      {
        id: "status",
        header: "Status",
        cell: ({ row }) => statusBadge(row.original.status),
      },
      {
        accessorKey: "env_var",
        header: "Env Var",
        cell: ({ row }) => (
          <span className="font-mono text-sm text-muted-foreground">
            {row.original.env_var || "-"}
          </span>
        ),
      },
      {
        id: "source",
        header: "Source",
        cell: ({ row }) => row.original.source || "—",
      },
      {
        id: "updated",
        header: "Updated",
        cell: ({ row }) => (
          <span className="text-sm text-muted-foreground">
            {row.original.updated_at ? new Date(row.original.updated_at).toLocaleDateString() : "-"}
          </span>
        ),
      },
    ];
    if (writable) {
      cols.push({
        id: "actions",
        header: "",
        cell: ({ row }) =>
          row.original.managed ? (
            <div className="text-right">
              <Button
                variant="ghost"
                size="sm"
                aria-label={`Delete native override for ${row.original.key}`}
                onClick={() => handleDeleteSecret(row.original.key)}
                className="text-muted-foreground hover:text-destructive"
              >
                <Trash2 className="size-4" />
              </Button>
            </div>
          ) : null,
      });
    }
    return cols;
  }, [writable, handleDeleteSecret]);

  const isHttpNonLocal =
    typeof window !== "undefined" &&
    window.location.protocol === "http:" &&
    !["localhost", "127.0.0.1", "[::1]"].includes(window.location.hostname);

  return (
    <DashboardPage>
      <DashboardPageHeader>
        <div>
          <DashboardPageTitle>Secrets</DashboardPageTitle>
          <DashboardPageDescription>
            Manage API keys and credentials for AI providers.
          </DashboardPageDescription>
        </div>
        <DashboardPageActions>
          {writable && (
            <Dialog open={addDialogOpen} onOpenChange={setAddDialogOpen}>
              <DialogTrigger asChild>
                <Button>
                  <Plus className="mr-2 size-4" />
                  Add Secret
                </Button>
              </DialogTrigger>
              <DialogContent>
                <DialogHeader>
                  <DialogTitle>Add Secret</DialogTitle>
                  <DialogDescription>
                    Store an API key or credential in the native store. This overrides external
                    sources for the same key. Values are never returned by the API.
                  </DialogDescription>
                </DialogHeader>
                <div className="space-y-4">
                  {addError && (
                    <Alert variant="destructive">
                      <p className="text-sm">{addError}</p>
                    </Alert>
                  )}
                  {isHttpNonLocal && (
                    <Alert>
                      <AlertTriangle className="size-4" />
                      <p className="text-sm">
                        You are connected over HTTP (unencrypted). Secrets will be transmitted in
                        plaintext. Use HTTPS for production deployments.
                      </p>
                    </Alert>
                  )}
                  <Field className="gap-2">
                    <FieldLabel>Provider</FieldLabel>
                    <Select value={selectedPreset} onValueChange={handlePresetChange}>
                      <SelectTrigger>
                        <SelectValue placeholder="Select a provider or enter custom..." />
                      </SelectTrigger>
                      <SelectContent>
                        {COMMON_SECRETS.map((s) => (
                          <SelectItem key={s.key} value={s.key}>
                            {s.label}
                          </SelectItem>
                        ))}
                        <SelectItem value="custom">Custom...</SelectItem>
                      </SelectContent>
                    </Select>
                  </Field>
                  {(selectedPreset === "custom" || !selectedPreset) && (
                    <Field className="gap-2">
                      <FieldLabel htmlFor="secret-key">Key</FieldLabel>
                      <Input
                        id="secret-key"
                        value={newKey}
                        onChange={(e) => setNewKey(e.target.value)}
                        placeholder="e.g., openai.api_key"
                      />
                    </Field>
                  )}
                  <Field className="gap-2">
                    <FieldLabel htmlFor="secret-value">Value</FieldLabel>
                    <div className="relative">
                      <Input
                        id="secret-value"
                        type={showValue ? "text" : "password"}
                        value={newValue}
                        onChange={(e) => setNewValue(e.target.value)}
                        placeholder="Enter API key or secret"
                        className="pr-10"
                      />
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="absolute right-0 top-0 h-full px-3 hover:bg-transparent"
                        onClick={() => setShowValue(!showValue)}
                      >
                        {showValue ? (
                          <EyeOff className="size-4 text-muted-foreground" />
                        ) : (
                          <Eye className="size-4 text-muted-foreground" />
                        )}
                      </Button>
                    </div>
                  </Field>
                </div>
                <DialogFooter>
                  <Button variant="outline" onClick={() => setAddDialogOpen(false)}>
                    Cancel
                  </Button>
                  <Button onClick={handleAddSecret}>Store Secret</Button>
                </DialogFooter>
              </DialogContent>
            </Dialog>
          )}
        </DashboardPageActions>
      </DashboardPageHeader>

      {!writable && (
        <Alert>
          <AlertTriangle className="size-4" />
          <p className="text-sm">
            This server has no writable native secret store. Configure secrets in the external
            sources, or enable a native store to create overrides.
          </p>
        </Alert>
      )}

      {error && (
        <Alert variant="destructive">
          <p className="text-sm">{error}</p>
        </Alert>
      )}

      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            <KeyRound className="size-5" />
            Configured Secrets
          </CardTitle>
          <CardDescription>
            API keys and credentials available to the server. Values are never exposed.
          </CardDescription>
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <p className="text-muted-foreground">Loading secrets...</p>
          ) : secrets.length === 0 ? (
            <NoSecretsState />
          ) : (
            <DataTable
              label="Secrets"
              bordered
              columns={secretColumns}
              data={secrets}
              filterColumn="key"
              filterPlaceholder="Filter secrets by key…"
              emptyMessage="No secrets found."
            />
          )}
        </CardContent>
      </Card>

      {writable && (
        <Card>
          <CardHeader>
            <CardTitle className="text-sm font-medium">Quick Add</CardTitle>
            <CardDescription>Common AI provider API keys</CardDescription>
          </CardHeader>
          <CardContent>
            <div className="flex flex-wrap gap-2">
              {COMMON_SECRETS.filter(
                (s) => !secrets.some((existing) => existing.key === s.key)
              ).map((s) => (
                <Button
                  key={s.key}
                  variant="outline"
                  size="sm"
                  onClick={() => {
                    setSelectedPreset(s.key);
                    setNewKey(s.key);
                    setNewValue("");
                    setAddDialogOpen(true);
                  }}
                >
                  <Plus className="mr-1 size-3" />
                  {s.label}
                </Button>
              ))}
              {COMMON_SECRETS.every((s) => secrets.some((existing) => existing.key === s.key)) && (
                <p className="text-sm text-muted-foreground">
                  All common provider keys are configured.
                </p>
              )}
            </div>
          </CardContent>
        </Card>
      )}

      <AlertDialog open={deleteDialogOpen} onOpenChange={setDeleteDialogOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete Secret</AlertDialogTitle>
            <AlertDialogDescription>
              Delete the native override for "{secretToDelete}"? A value from an external source or
              the environment may become active again.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction onClick={confirmDeleteSecret}>Delete</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </DashboardPage>
  );
}
