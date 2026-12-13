import { type Column, formatBytes, formatCount } from "@antfly/design-system/console";
import {
  type Index,
  indexedCount,
  indexModel,
  indexProvider,
  indexSize,
  indexType,
} from "@/lib/indexes";

/** How many documents an index holds, as a cell. */
function indexedCell(index: Index) {
  const count = indexedCount(index);
  return count === null ? null : formatCount(count);
}

/** The columns an index has wherever indexes are listed, after its name and status. */
export const INDEX_COLUMNS = {
  type: { header: "Type", sortKey: "type", cell: indexType },
  provider: {
    header: "Provider",
    sortKey: "provider",
    cell: (index: Index) => indexProvider(index),
  },
  model: { header: "Model", cell: (index: Index) => indexModel(index) },
  indexed: { header: "Indexed", sortKey: "indexed", align: "end", cell: indexedCell },
  size: {
    header: "Size",
    sortKey: "size",
    align: "end",
    cell: (index: Index) => {
      const size = indexSize(index);
      return size === null ? null : formatBytes(size);
    },
  },
} satisfies Record<string, Column<Index>>;
