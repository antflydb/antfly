import {
  Alert,
  AlertDescription,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  DashboardPage,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@antfly/design-system";
import type { IndexStatus } from "@antfly/sdk";
import type React from "react";
import { useCallback, useEffect, useRef, useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { tablePagePath } from "@/lib/routes";
import { GraphIndexExplorer } from "../components/GraphIndexExplorer";
import { TimeSeriesPanel } from "../components/table/TimeSeriesPanel";
import { useApi } from "../hooks/use-api-config";

interface TableDetailsPageProps {
  currentSection: "graph" | "time-series";
}

const SECTION_LABELS: Record<TableDetailsPageProps["currentSection"], string> = {
  graph: "Graph",
  "time-series": "Time series",
};

/** The screens of a table that are not rebuilt on the page templates: Time series and Graph index. */
const TableDetailsPage: React.FC<TableDetailsPageProps> = ({ currentSection }) => {
  const client = useApi();
  const { tableName } = useParams<{ tableName: string }>();
  const activeTableName = useRef(tableName);
  activeTableName.current = tableName;
  const indexesRequestSequence = useRef(0);
  const navigate = useNavigate();
  const [indexes, setIndexes] = useState<IndexStatus[]>([]);
  const [error, setError] = useState<string | null>(null);

  const fetchIndexes = useCallback(async () => {
    if (!tableName) return;
    if (activeTableName.current !== tableName) return;
    const requestSequence = ++indexesRequestSequence.current;
    try {
      const response = await client.indexes.list(tableName);
      if (
        activeTableName.current !== tableName ||
        requestSequence !== indexesRequestSequence.current
      )
        return;
      setIndexes(response as IndexStatus[]);
      setError(null);
    } catch (e) {
      if (
        activeTableName.current !== tableName ||
        requestSequence !== indexesRequestSequence.current
      )
        return;
      setError(`Failed to fetch indexes for table ${tableName}.`);
      console.error(e);
    }
  }, [client, tableName]);

  useEffect(() => {
    setIndexes([]);
    fetchIndexes();
  }, [fetchIndexes]);

  const hasGraphIndex = indexes.some((index) => index.config.type === "graph");

  return (
    <DashboardPage>
      <DashboardPageHeader>
        <div>
          <DashboardPageTitle>{tableName}</DashboardPageTitle>
          <DashboardPageDescription>
            {`${SECTION_LABELS[currentSection]} for this table.`}
          </DashboardPageDescription>
        </div>
      </DashboardPageHeader>

      {error && (
        <Alert variant="destructive">
          <AlertDescription>{error}</AlertDescription>
        </Alert>
      )}
      <div className="space-y-6">
        {currentSection === "time-series" && tableName && (
          <TimeSeriesPanel key={tableName} tableName={tableName} />
        )}

        {currentSection === "graph" &&
          tableName &&
          (hasGraphIndex ? (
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
                <Button
                  variant="outline"
                  onClick={() => navigate(tablePagePath(tableName, "createIndex"))}
                >
                  Create graph index
                </Button>
              </CardContent>
            </Card>
          ))}
      </div>
    </DashboardPage>
  );
};

export default TableDetailsPage;
