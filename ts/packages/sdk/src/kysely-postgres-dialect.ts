// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

import {
  type DatabaseIntrospector,
  type Kysely,
  type MigrationLockOptions,
  PostgresAdapter,
  type PostgresCursor,
  PostgresDialect,
  type PostgresDialectConfig,
  PostgresDriver,
  type PostgresPool,
  type PostgresPoolClient,
  type PostgresQueryResult,
  sql,
  type TableMetadata,
} from "kysely";

import { DEFAULT_MIGRATION_LOCK_TABLE, DEFAULT_MIGRATION_TABLE } from "kysely/migration";
import { MIGRATION_CLAIMS_TABLE } from "./kysely-internals.js";
import type { AntflyColumnMetadata } from "./kysely-schema.js";

/** Read generated-column and array metadata in a single pgwire catalog query. */
export function postgresIntrospector(db: Kysely<unknown>): DatabaseIntrospector {
  return {
    async getSchemas() {
      return (
        await sql<{ name: string }>`SELECT nspname AS name FROM pg_catalog.pg_namespace`.execute(db)
      ).rows;
    },
    async getTables(options) {
      const result = await sql<{
        namespace: string;
        relation: string;
        kind: string;
        attribute: string;
        typename: string;
        type_schema: string | null;
        is_array: boolean | null;
        required: boolean;
        defaulted: boolean;
        generated: string;
        identity: string;
        comment: string | null;
        auto_incrementing: boolean;
      }>`
        SELECT n.nspname AS namespace, c.relname AS relation, c.relkind AS kind,
               a.attname AS attribute, COALESCE(t.typname, 'unknown') AS typename, t.typelem <> 0 AS is_array,
               a.attnotnull AS required, a.atthasdef AS defaulted, a.attgenerated AS generated,
               a.attidentity AS identity, col_description(a.attrelid, a.attnum) AS comment,
               dtns.nspname AS type_schema,
               pg_get_serial_sequence(quote_ident(n.nspname) || '.' || quote_ident(c.relname), a.attname) IS NOT NULL AS auto_incrementing
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
        LEFT JOIN pg_catalog.pg_namespace dtns ON dtns.oid = t.typnamespace
        WHERE c.relkind IN ('r', 'p', 'v', 'f') AND n.nspname !~ '^pg_'
          AND n.nspname <> 'information_schema' AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY n.nspname, c.relname, a.attnum
      `.execute(db);
      const tables: TableMetadata[] = [];
      let table: (TableMetadata & { columns: AntflyColumnMetadata[] }) | undefined;
      for (const row of result.rows) {
        if (
          !options?.withInternalKyselyTables &&
          [DEFAULT_MIGRATION_TABLE, DEFAULT_MIGRATION_LOCK_TABLE, MIGRATION_CLAIMS_TABLE].includes(
            row.relation
          )
        )
          continue;
        if (!table || table.name !== row.relation || table.schema !== row.namespace) {
          table = {
            name: row.relation,
            schema: row.namespace,
            isView: row.kind === "v",
            isForeign: row.kind === "f",
            columns: [],
          };
          tables.push(table);
        }
        table.columns.push({
          name: row.attribute,
          dataType:
            row.is_array && row.typename.startsWith("_")
              ? `${row.typename.slice(1)}[]`
              : row.typename,
          dataTypeSchema: row.type_schema ?? undefined,
          isNullable: !row.required,
          hasDefaultValue: row.defaulted,
          comment: row.comment ?? undefined,
          isGeneratedAlways: !!row.generated || row.identity === "a",
          isAutoIncrementing: row.auto_incrementing,
        });
      }
      return tables;
    },
  };
}

/** Must exclude every migration runner for the same database, including other processes. */
export interface AntflyMigrationLock {
  acquire(db: Kysely<unknown>, options: MigrationLockOptions): Promise<void>;
  release(db: Kysely<unknown>, options: MigrationLockOptions): Promise<void>;
}

export interface AntflyPostgresDialectConfig extends PostgresDialectConfig {
  /** Override pgwire catalog introspection. */
  introspector?: DatabaseIntrospector | ((db: Kysely<unknown>) => DatabaseIntrospector);
  /** Required for Migrator; no implicit PostgreSQL advisory locks or process-local substitute. */
  migrationLock?: AntflyMigrationLock;
}

class AntflyPostgresAdapter extends PostgresAdapter {
  constructor(private readonly lock?: AntflyMigrationLock) {
    super();
  }

  override get supportsTransactionalDdl(): boolean {
    return false;
  }

  override async acquireMigrationLock(db: Kysely<unknown>, options: MigrationLockOptions) {
    if (!this.lock) {
      throw new Error(
        "Antfly migrations require a migrationLock that excludes all migration runners"
      );
    }
    await this.lock.acquire(db, options);
  }

  override async releaseMigrationLock(db: Kysely<unknown>, options: MigrationLockOptions) {
    if (!this.lock) throw new Error("Antfly migrationLock is not configured");
    await this.lock.release(db, options);
  }
}

// node-postgres removes a client when release receives true. Kysely's
// PostgresPoolClient declaration only exposes the no-argument overload.
export function discardPostgresClient(client: PostgresPoolClient): void {
  (client as { release(destroy: boolean): void }).release(true);
}

class RollbackAwareClient implements PostgresPoolClient {
  private rollbackPending = false;
  private discarded = false;

  constructor(private readonly client: PostgresPoolClient) {}

  get processID() {
    return this.client.processID;
  }

  query<R>(sql: string, parameters: readonly unknown[]): Promise<PostgresQueryResult<R>>;
  query<R>(cursor: PostgresCursor<R>): PostgresCursor<R>;
  query<R>(sql: string | PostgresCursor<R>, parameters: readonly unknown[] = []) {
    if (this.discarded) throw new Error("PostgreSQL connection was discarded after rollback");
    if (typeof sql !== "string") return this.client.query(sql);
    if (sql !== "rollback") return this.client.query<R>(sql, parameters);
    return this.rollback<R>(sql, parameters);
  }

  private async rollback<R>(sql: string, parameters: readonly unknown[]) {
    this.rollbackPending = true;
    let lastFailure: unknown;
    let expired = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        expired = true;
        reject(lastFailure ?? new Error("Timed out waiting for PostgreSQL rollback"));
      }, 5_000);
    });
    try {
      for (;;) {
        try {
          return await Promise.race([this.client.query<R>(sql, parameters), timeout]);
        } catch (error) {
          if (
            expired ||
            !(
              typeof error === "object" &&
              error !== null &&
              "code" in error &&
              error.code === "53300"
            )
          )
            throw error;
          lastFailure = error;
        }
        await Promise.race([new Promise((resolve) => setTimeout(resolve, 50)), timeout]);
      }
    } catch (error) {
      // ControlledTransaction only releases on success. Evict here so callers
      // queued on a size-one pool can progress even if rollback never replies.
      this.discard();
      throw error;
    } finally {
      clearTimeout(timer);
      this.rollbackPending = false;
    }
  }

  private discard() {
    if (this.discarded) return;
    this.discarded = true;
    discardPostgresClient(this.client);
  }

  release() {
    if (this.rollbackPending) this.discard();
    else if (!this.discarded) this.client.release();
  }
}

function rollbackAwarePool(pool: PostgresPool): PostgresPool {
  // Kysely keys its connection initialization hook by client identity.
  const clients = new WeakMap<PostgresPoolClient, RollbackAwareClient>();
  return {
    Client: pool.Client,
    options: pool.options,
    end: () => pool.end(),
    async connect() {
      const client = await pool.connect();
      let wrapper = clients.get(client);
      if (!wrapper) {
        wrapper = new RollbackAwareClient(client);
        clients.set(client, wrapper);
      }
      return wrapper;
    },
  };
}

/**
 * Reuses Kysely's pg driver/compiler, adapting DDL and migration capabilities.
 * Pool ownership follows
 * PostgresDialect: db.destroy() ends the supplied pool.
 */
export class AntflyPostgresDialect extends PostgresDialect {
  constructor(private readonly antflyConfig: AntflyPostgresDialectConfig) {
    super(antflyConfig);
  }

  override createDriver(): PostgresDriver {
    const { pool } = this.antflyConfig;
    return new PostgresDriver({
      ...this.antflyConfig,
      pool: async (options) =>
        rollbackAwarePool(typeof pool === "function" ? await pool(options) : pool),
    });
  }

  override createAdapter(): PostgresAdapter {
    return new AntflyPostgresAdapter(this.antflyConfig.migrationLock);
  }

  override createIntrospector(db: Kysely<unknown>): DatabaseIntrospector {
    const introspector = this.antflyConfig.introspector;
    return typeof introspector === "function"
      ? introspector(db)
      : (introspector ?? postgresIntrospector(db));
  }
}
