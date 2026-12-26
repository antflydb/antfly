-- Only for deployments using the Better Auth OAuth provider. Apply after
-- its schema migration, using the configured model and field names.
CREATE INDEX IF NOT EXISTS antfly_access_session_page
    ON "oauthAccessToken" ("sessionId", "id");
CREATE INDEX IF NOT EXISTS antfly_refresh_session_page
    ON "oauthRefreshToken" ("sessionId", "id");
