/**
 * Where this browser keeps what a person typed and did not send: the drafts
 * of the model playground and the long texts an address holds only the start of.
 * Drafts are kept for one server and one signed-in person. When that person
 * signs out, or another account takes their place, their drafts are removed,
 * as the query cache is emptied.
 */

const PREFIX = "antfarm.drafts";

/**
 * Keys no page reads: drafts kept for no one in particular, and an owner's
 * drafts kept under `tools.`, a name no page uses.
 */
const UNOWNED = [/^antfarm\.tools\./, /^antfarm\.chunking\.text$/, /^antfarm\.drafts:.*:tools\./];

function ownerKey(apiUrl: string, username: string | null): string {
  return `${PREFIX}:${JSON.stringify([apiUrl, username])}:`;
}

let owner = ownerKey("", null);
let signedIn = false;
let unownedCleared = false;

/**
 * The server and the person whose drafts are read and written from now on.
 * The drafts of a signed-in person who is no longer the owner are removed.
 */
export function setDraftOwner(apiUrl: string, username: string | null): void {
  if (!unownedCleared) {
    unownedCleared = true;
    clearUnownedDrafts();
  }
  const next = ownerKey(apiUrl, username);
  if (next === owner) return;
  if (signedIn) removeKeys((key) => key.startsWith(owner));
  owner = next;
  signedIn = username !== null;
}

/** The key a draft is kept under for the current owner. */
export function draftKey(part: string): string {
  return `${owner}${part}`;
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
  const prefix = ownerKey(apiUrl, username);
  removeKeys((key) => key.startsWith(prefix));
}

/** Removes the drafts kept under keys no page reads. */
export function clearUnownedDrafts(): void {
  removeKeys((key) => UNOWNED.some((pattern) => pattern.test(key)));
}
