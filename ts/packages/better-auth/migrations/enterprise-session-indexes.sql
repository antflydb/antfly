-- Apply after the Better Auth session migration on PostgreSQL or SQLite.
-- Physical deletes seek by ID, including expired rows.
CREATE INDEX IF NOT EXISTS antfly_session_owner_page
    ON "session" ("userId", "id");
-- Preserved sessions seek directly into the live range. The final key
-- orders sessions with identical expiry times without a temporary sort.
CREATE INDEX IF NOT EXISTS antfly_session_live_page
    ON "session" ("userId", "expiresAt", "id");
-- Bulk writes find their changed keys by the version assigned in that
-- statement. Skip existing rows that have never needed a publication.
CREATE INDEX IF NOT EXISTS antfly_session_publication
    ON "session" ("antflySessionVersion", "id") WHERE "antflySessionVersion" IS NOT NULL;
CREATE INDEX IF NOT EXISTS antfly_profile_publication
    ON "user" ("antflyProfileVersion", "id") WHERE "antflyProfileVersion" IS NOT NULL;
