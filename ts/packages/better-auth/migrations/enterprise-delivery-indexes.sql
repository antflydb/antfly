-- Apply after the Better Auth plugin migration on PostgreSQL or SQLite.
CREATE INDEX IF NOT EXISTS antfly_projection_due
    ON "antflyIdentityProjection" ("directory", "pending", "nextAttempt");
CREATE INDEX IF NOT EXISTS antfly_projection_urgent
    ON "antflyIdentityProjection" ("directory", "pending", "mustDisable", "nextAttempt");
CREATE INDEX IF NOT EXISTS antfly_session_cleanup_due
    ON "antflySessionCleanup" ("directory", "nextAttempt");
