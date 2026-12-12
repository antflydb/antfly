import {
  Chart,
  Charts,
  type Column,
  DetailAlert,
  DetailPage,
  DetailPageError,
  DetailPageSkeleton,
  Fact,
  Facts,
  formatCount,
  LinkTable,
  RecordsTable,
  Related,
} from "@antfly/design-system/console";
import { modelErrorMessage } from "@/lib/models";
import {
  deviceIsEmpty,
  type ModelProfile,
  PROFILE_SCALES,
  profileChart,
  RUNTIME_PROFILE_DESCRIPTION,
  runtimeProfilePath,
} from "@/lib/runtime-profile";
import { type ProfileConnection, useRuntimeProfilePage } from "./use-runtime-profile-page";

const NOT_RECORDED = "Not recorded";

type Measured = { key: string; name: string } & ModelProfile;

const amount = (value: number | undefined, unit: string) =>
  value === undefined ? NOT_RECORDED : `${formatCount(value)} ${unit}`;

const measurementColumns: Column<Measured>[] = [
  { header: "Model", cell: (row) => row.name },
  { header: "Quantization", cell: (row) => row.quantization || NOT_RECORDED },
  {
    header: "Evaluation score",
    align: "end",
    cell: (row) => (row.qualityPercent === undefined ? NOT_RECORDED : `${row.qualityPercent}%`),
  },
  {
    header: "Decode",
    align: "end",
    cell: (row) => amount(row.decodeTokensPerSecond, "tokens per second"),
  },
  {
    header: "Prefill",
    align: "end",
    cell: (row) => amount(row.prefillTokensPerSecond, "tokens per second"),
  },
  { header: "Peak memory", align: "end", cell: (row) => amount(row.peakMemoryGB, "GB") },
  { header: "Tested context", align: "end", cell: (row) => amount(row.contextTokens, "tokens") },
  { header: "Source", cell: (row) => row.notes },
];

/** Runtime profile: the device one connection runs on and what was measured of its models there. */
export function RuntimeProfilePage() {
  const page = useRuntimeProfilePage();
  if (page.isLoading) return <DetailPageSkeleton />;
  if (page.isError) {
    return (
      <DetailPageError
        title="Unable to load the runtime profile"
        message={modelErrorMessage("load", null)}
        onRetry={page.refetch}
      />
    );
  }
  const { connection, profile } = page;
  const device = profile.device;
  const measured: Measured[] = Object.entries(profile.models).map(([key, model]) => ({
    key,
    name: page.nameOf(key),
    ...model,
  }));
  const chart = profileChart(profile, page.nameOf);
  const others = page.connections.filter((candidate) => candidate.id !== connection?.id);

  return (
    <DetailPage
      title="Runtime profile"
      actions={
        connection
          ? [{ label: "Settings", href: runtimeProfilePath(connection.id, "settings") }]
          : undefined
      }
    >
      {connection ? null : (
        <DetailAlert kind="info" title="No connection lists models">
          A runtime profile is kept for a connection that lists models. This instance has none yet.
        </DetailAlert>
      )}
      {connection && deviceIsEmpty(device) && measured.length === 0 ? (
        <DetailAlert kind="info" title="Nothing recorded yet">
          {`${RUNTIME_PROFILE_DESCRIPTION} Enter the device and your measurements in Settings.`}
        </DetailAlert>
      ) : null}
      <Facts description={RUNTIME_PROFILE_DESCRIPTION}>
        <Fact label="Connection" value={connection?.name ?? "None"} />
        <Fact label="Device" value={device.name || NOT_RECORDED} />
        <Fact label="Chip" value={device.chip || NOT_RECORDED} />
        <Fact
          label="Cores"
          value={device.cpuCores === undefined ? NOT_RECORDED : formatCount(device.cpuCores)}
        />
        <Fact label="Memory" value={amount(device.memoryGB, "GB")} />
        <Fact label="Memory bandwidth" value={amount(device.bandwidthGBs, "GB per second")} />
      </Facts>
      {measured.length > 0 ? (
        <Charts
          title="Measured models"
          description={`Each measurement as a share of its scale: ${PROFILE_SCALES.map((scale) => `${scale.name.toLowerCase()} against ${scale.scale}`).join(", ")}. A value above its scale is drawn as 100%.`}
        >
          <Chart
            title="Models compared"
            unit="Percent of each scale"
            kind="bar"
            labels={chart.labels}
            labelHeader="Model"
            series={chart.series}
            formatValue={(value) => `${value}%`}
            summary={`${formatCount(measured.length)} measured ${measured.length === 1 ? "model" : "models"}, compared by quality, decode speed, context, memory headroom and prefill speed.`}
          />
        </Charts>
      ) : null}
      <Related title="Measurements" description="The values as they were entered.">
        <RecordsTable
          label="Measurements"
          rows={measured}
          rowKey={(row) => row.key}
          columns={measurementColumns}
        />
      </Related>
      <Related
        title="Other connections"
        description="Each connection that lists models has a profile of its own."
      >
        <LinkTable<ProfileConnection>
          label="Other connections"
          nameHeader="Connection"
          rows={others}
          rowKey={(row) => row.id}
          href={(row) => runtimeProfilePath(row.id)}
          name={(row) => row.name}
        />
      </Related>
    </DetailPage>
  );
}
