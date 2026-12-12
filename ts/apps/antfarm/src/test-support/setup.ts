import { beforeEach } from "vitest";
import { resetDraftsForTest, setDraftOwner } from "@/lib/drafts";

// Each test starts as a page loaded again, for the one person of a server
// that asks nobody to sign in, whose drafts the browser's storage keeps.
beforeEach(() => {
  resetDraftsForTest();
  setDraftOwner("/db/v1", "nobody");
});
