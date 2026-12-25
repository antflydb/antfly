-- Apply after the Better Auth session migration on PostgreSQL or SQLite.
-- Physical deletes seek by ID, including expired rows.
CREATE INDEX IF NOT EXISTS antfly_session_owner_page
    ON "session" ("userId", "id");
-- Preserved sessions seek directly into the live range. The final key
-- orders sessions with identical expiry times without a temporary sort.
CREATE INDEX IF NOT EXISTS antfly_session_live_page
    ON "session" ("userId", "expiresAt", "id");
