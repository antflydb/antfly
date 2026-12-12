/**
 * Where this browser keeps what belongs to one person: the drafts of the
 * workbenches (what a person typed and did not send), and what a person keeps
 * in this browser, such as eval sets and the record of a graph write.
 *
 * It is kept in the browser's storage only when Antfarm knows whose it is: a
 * person who signed in, or a server that asks nobody to sign in. When who is
 * signed in is not known, as with sign-in handled by the page that loads the
 * console, it is kept in memory for this page alone, and the browser's storage
 * is neither read nor written. Drafts are kept for one server and one person,
 * and when that person signs out, or another account takes their place, their
 * drafts are removed, as the query cache is emptied.
 *
 * A draft whose field can hold a credential, such as the gateway's request
 * body, is kept in memory for this page alone, whoever the owner is.
 */

/** Who the drafts belong to. */
export type DraftIdentity =
  /** A person signed in to the server. */
  | { username: string }
  /** The server asks nobody to sign in, so there is one person. */
  | "nobody"
  /** Antfarm signs people in and nobody has signed in yet. */
  | "none"
  /** The page that loads the console signs people in, and does not say who. */
  | "unknown";

const PREFIX = "antfarm.drafts";
const KEPT_PREFIX = "antfarm.kept";

/** Where eval sets were kept before they were kept for one person. */
const SHARED_EVAL_SETS = "antfarm-eval-sets";

/**
 * Keys no page reads: drafts kept for no one in particular, an owner's drafts
 * kept under `tools.`, a name no page uses, texts kept for an address that
 * held only their start, and the gateway's request body, which can hold a
 * credential and is never read from the browser's storage.
 */
const UNOWNED = [
  /^antfarm\.tools\./,
  /^antfarm\.chunking\.text$/,
  /^antfarm\.drafts:.*:tools\./,
  /^antfarm\.drafts:.*:playground\.[^.]+\.address-/,
  /^antfarm\.drafts:.*:chunking\.text$/,
  /^antfarm\.drafts:.*:playground\.gateway\./,
];

/**
 * Keys written for every account of a console whose sign-in is handled by the
 * page that loads it: they are removed when that console starts.
 */
const SHARED = [
  /^antfarm\.drafts:\[.*,null\]:/,
  /^antfarm\.kept:\[.*,null\]:/,
  /^antfly:graph-write:(?!.*:principal:)/,
  new RegExp(`^${SHARED_EVAL_SETS}$`),
];

interface DraftStore {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

/** What is kept for this page alone when the browser's storage may not be used. */
const memory = new Map<string, string>();
const memoryStore: DraftStore = {
  getItem: (key) => memory.get(key) ?? null,
  setItem: (key, value) => {
    memory.set(key, value);
  },
  removeItem: (key) => {
    memory.delete(key);
  },
};

function ownerName(apiUrl: string, identity: DraftIdentity): string {
  return JSON.stringify([apiUrl, typeof identity === "object" ? identity.username : null]);
}

function sameIdentity(a: DraftIdentity, b: DraftIdentity): boolean {
  return typeof a === "object" && typeof b === "object" ? a.username === b.username : a === b;
}

let ownerApiUrl = "";
let ownerIdentity: DraftIdentity = "none";
let unownedCleared = false;
let sharedCleared = false;

/** True when the drafts of the current owner may be kept in the browser's storage. */
export function draftsPersist(): boolean {
  return typeof ownerIdentity === "object" || ownerIdentity === "nobody";
}

/**
 * The server and the person whose drafts are read and written from now on.
 * The drafts of a signed-in person who is no longer the owner are removed,
 * and so is what this page kept in memory for the owner before.
 */
export function setDraftOwner(apiUrl: string, identity: DraftIdentity): void {
  if (!unownedCleared) {
    unownedCleared = true;
    clearUnownedDrafts();
  }
  if (identity === "unknown" && !sharedCleared) {
    sharedCleared = true;
    removeKeys((key) => SHARED.some((pattern) => pattern.test(key)));
  }
  if (apiUrl === ownerApiUrl && sameIdentity(identity, ownerIdentity)) return;
  if (typeof ownerIdentity === "object") {
    const prefix = `${PREFIX}:${ownerName(ownerApiUrl, ownerIdentity)}:`;
    removeKeys((key) => key.startsWith(prefix));
  }
  memory.clear();
  if (identity === "nobody") adoptSharedEvalSets(apiUrl);
  ownerApiUrl = apiUrl;
  ownerIdentity = identity;
}

/** The key a draft is kept under for the current owner. */
export function draftKey(part: string): string {
  return `${PREFIX}:${ownerName(ownerApiUrl, ownerIdentity)}:${part}`;
}

/**
 * The key something a person keeps in this browser is kept under for the
 * current owner. Unlike a draft, it stays when the person signs out.
 */
export function keptKey(part: string): string {
  return `${KEPT_PREFIX}:${ownerName(ownerApiUrl, ownerIdentity)}:${part}`;
}

/**
 * Where the current owner's drafts and kept things are read and written: the
 * browser's storage for a known owner, and this page's memory otherwise. A
 * browser whose storage cannot be reached keeps nothing.
 */
export function draftStore(): DraftStore {
  if (!draftsPersist()) return memoryStore;
  try {
    return window.localStorage;
  } catch {
    return memoryStore;
  }
}

/**
 * Where the current owner's drafts that can hold a credential are read and
 * written: this page's memory, whoever the owner is. They stay while the page
 * is open and are gone when it is loaded again, and the browser's storage is
 * neither read nor written.
 */
export function memoryDraftStore(): DraftStore {
  return memoryStore;
}

/**
 * The eval sets this browser kept for everyone before they were kept for one
 * person become those of the one person of a server that asks nobody to sign in.
 */
function adoptSharedEvalSets(apiUrl: string): void {
  try {
    const shared = localStorage.getItem(SHARED_EVAL_SETS);
    if (shared === null) return;
    const key = `${KEPT_PREFIX}:${ownerName(apiUrl, "nobody")}:eval-sets`;
    if (localStorage.getItem(key) === null) localStorage.setItem(key, shared);
    localStorage.removeItem(SHARED_EVAL_SETS);
  } catch {
    // A browser that keeps nothing has nothing to adopt.
  }
}

function removeKeys(matches: (key: string) => boolean): void {
  try {
    const keys: string[] = [];
    for (let at = 0; at < localStorage.length; at++) {
      const key = localStorage.key(at);
      if (key !== null && matches(key)) keys.push(key);
    }
    for (const key of keys) localStorage.removeItem(key);
  } catch {
    // A browser that keeps nothing has no drafts to remove.
  }
}

/** Removes every draft one person kept for one server. */
export function clearDraftsOf(apiUrl: string, username: string | null): void {
  const prefix = `${PREFIX}:${JSON.stringify([apiUrl, username])}:`;
  removeKeys((key) => key.startsWith(prefix));
}

/** Removes the drafts kept under keys no page reads. */
export function clearUnownedDrafts(): void {
  removeKeys((key) => UNOWNED.some((pattern) => pattern.test(key)));
}

/** Forgets the owner and what was cleared, as a page loaded again does. For tests. */
export function resetDraftsForTest(): void {
  ownerApiUrl = "";
  ownerIdentity = "none";
  unownedCleared = false;
  sharedCleared = false;
  memory.clear();
}
