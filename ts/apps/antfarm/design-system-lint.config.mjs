// The paths the design-system check reads in Antfarm. See
// packages/design-system/PRIMITIVES.md for the rules and what to use instead.
export default {
  include: ["src"],
  // Model tool pages that are rebuilt on the page templates one at a time. A
  // page leaves this list when it is rebuilt, with the components only it uses,
  // and the list ends empty. The check prints it on every run.
  legacy: [
    "src/pages/ChunkingPlaygroundPage.tsx",
    "src/pages/EmbeddingPlaygroundPage.tsx",
    "src/pages/ExtractionPlaygroundPage.tsx",
    "src/pages/InferenceGatewayPage.tsx",
    "src/pages/KnowledgeGraphPlaygroundPage.tsx",
    "src/pages/ReaderPlaygroundPage.tsx",
    "src/pages/RerankingPlaygroundPage.tsx",
    "src/pages/TranscribePlaygroundPage.tsx",
    "src/components/playground/BackendInfoBar.tsx",
    "src/components/playground/NoModelsGuide.tsx",
    "src/components/playground/SamplePresets.tsx",
  ],
};
