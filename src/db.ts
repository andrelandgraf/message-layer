import { PGlite } from "@electric-sql/pglite";
import { Pool } from "pg";
import { CORE_SCHEMA_SQL } from "./db-schema.js";

export type SqlValue = string | number | null;

export type SqlAdapter = "pglite" | "postgres";

export type QueryResultRow = Record<string, SqlValue | boolean | undefined>;

export type DbClient = {
  readonly query: <T extends Record<string, unknown> = QueryResultRow>(
    sql: string,
    params?: readonly SqlValue[],
  ) => Promise<{ rows: T[] }>;
};

export type AcquiredTxClient = {
  readonly client: DbClient;
  readonly release: () => Promise<void>;
};

export type SqlDatabase = DbClient & {
  readonly adapter: SqlAdapter;
  readonly tx: <T>(fn: (tx: DbClient) => Promise<T>) => Promise<T>;
  readonly acquireTxClient?: () => Promise<AcquiredTxClient>;
  readonly close?: () => Promise<void> | void;
};

const rewritePositionalParams = (sql: string): string => {
  let i = 0;

  return sql.replaceAll("?", () => {
    i += 1;

    return `$${i}`;
  });
};

class PgliteClient implements SqlDatabase {
  public readonly adapter: SqlAdapter = "pglite";

  private lockChain: Promise<undefined> = Promise.resolve(undefined);

  private readonly db: PGlite;

  constructor(db: PGlite) {
    this.db = db;
  }

  public async query<T extends Record<string, unknown> = QueryResultRow>(
    sql: string,
    params: readonly SqlValue[] = [],
  ): Promise<{ rows: T[] }> {
    const acquired = await this.acquireTxClient();

    try {
      return await acquired.client.query<T>(sql, params);
    } finally {
      await acquired.release();
    }
  }

  public async acquireTxClient(): Promise<AcquiredTxClient> {
    const prev = this.lockChain;
    const { promise, resolve } = Promise.withResolvers<undefined>();
    this.lockChain = promise;
    await prev;

    const rawClient: DbClient = {
      query: async <T extends Record<string, unknown> = QueryResultRow>(
        sql: string,
        params: readonly SqlValue[] = [],
      ) => {
        const result = await this.db.query<T>(
          rewritePositionalParams(sql),
          [...params],
        );

        return { rows: result.rows };
      },
    };

    return {
      client: rawClient,
      release: async () => {
        resolve(undefined);
      },
    };
  }

  public async tx<T>(fn: (tx: DbClient) => Promise<T>): Promise<T> {
    const acquired = await this.acquireTxClient();

    try {
      await acquired.client.query("BEGIN");
      const output = await fn(acquired.client);
      await acquired.client.query("COMMIT");

      return output;
    } catch (error) {
      await acquired.client.query("ROLLBACK").catch(() => undefined);
      throw error;
    } finally {
      await acquired.release();
    }
  }

  public async close(): Promise<void> {
    await this.db.close();
  }
}

class PostgresClient implements SqlDatabase {
  public readonly adapter: SqlAdapter = "postgres";

  private readonly pool: Pool;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  public async query<T extends Record<string, unknown> = QueryResultRow>(
    sql: string,
    params: readonly SqlValue[] = [],
  ): Promise<{ rows: T[] }> {
    const result = await this.pool.query<T>(
      rewritePositionalParams(sql),
      [...params],
    );

    return { rows: result.rows };
  }

  public async acquireTxClient(): Promise<AcquiredTxClient> {
    const client = await this.pool.connect();

    const txClient: DbClient = {
      query: async <T extends Record<string, unknown> = QueryResultRow>(
        sql: string,
        params: readonly SqlValue[] = [],
      ) => {
        const result = await client.query<T>(
          rewritePositionalParams(sql),
          [...params],
        );

        return { rows: result.rows };
      },
    };

    return {
      client: txClient,
      release: async () => {
        client.release();
      },
    };
  }

  public async tx<T>(fn: (tx: DbClient) => Promise<T>): Promise<T> {
    const acquired = await this.acquireTxClient();

    try {
      await acquired.client.query("BEGIN");
      const output = await fn(acquired.client);
      await acquired.client.query("COMMIT");

      return output;
    } catch (error) {
      await acquired.client.query("ROLLBACK").catch(() => undefined);
      throw error;
    } finally {
      await acquired.release();
    }
  }

  public async close(): Promise<void> {
    await this.pool.end();
  }
}

export const createPgliteDatabase = async (path = "memory://"): Promise<SqlDatabase> => {
  const db = new PGlite(path);
  await db.exec(CORE_SCHEMA_SQL);

  return new PgliteClient(db);
};

export const createPostgresDatabase = async (connectionString: string): Promise<SqlDatabase> => {
  if (connectionString.trim().length === 0) {
    throw new Error("postgres adapter requires a non-empty connection string");
  }

  const pool = new Pool({
    connectionString,
    // Neon pooler requires TLS. `pg` accepts this shape in Node and ignores it
    // for local plain-text Postgres URLs.
    ssl: { rejectUnauthorized: false },
  });

  await pool.query(CORE_SCHEMA_SQL);

  return new PostgresClient(pool);
};

export const connect = async (
  path = "memory://",
  adapter: SqlAdapter = "pglite",
): Promise<SqlDatabase> => {
  if (adapter === "pglite") {
    return createPgliteDatabase(path);
  }

  return createPostgresDatabase(path);
};
