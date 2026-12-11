/**
 * The workbench frame, shown once for each layout with data made up in the
 * browser. Nothing in these examples asks a server anything: a run is a timer.
 */
export const WORKBENCH_DEMOS = [
  { layout: "beside", name: "Workbench, beside" },
  { layout: "stacked", name: "Workbench, stacked" },
  { layout: "conversation", name: "Workbench, conversation" },
] as const;
