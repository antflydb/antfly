-- Apply after the Better Auth session migration on PostgreSQL or SQLite.
-- Account-wide logout and deprovisioning seek the next page in ID order.
CREATE INDEX IF NOT EXISTS antfly_session_owner_page
    ON "session" ("userId", "id");
