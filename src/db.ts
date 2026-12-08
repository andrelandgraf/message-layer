import { PGlite } from "@electric-sql/pglite";
import { Result, Schema } from "effect";
import { Pool } from "pg";
import { formatSchemaError } from "./core/schemas.js";
import { CORE_SCHEMA_SQL } from "./db-schema.js";

export type SqlValue = string | number | null;

export type SqlAdapter = "pglite" | "postgres";

export type QueryResultRow = Record<string, SqlValue | boolean | undefined>;

export class SqlDecodeError extends Error {
  public readonly code = "SQL_DECODE";

  public readonly label: string;

  constructor(label: string, message: string) {
    super(`invalid SQL row for ${label}: ${message}`);
    this.name = "SqlDecodeError";
    this.label = label;
  }
}

export const decodeSqlRow = <A, I>(
  schema: Schema.Codec<A, I>,
  row: QueryResultRow,
  label: string,
): A => {
  const decoded = Schema.decodeUnknownResult(schema)(row);

  if (Result.isFailure(decoded)) {
    throw new SqlDecodeError(label, formatSchemaError(decoded.failure));
  }

  return decoded.success;
};

export const decodeSqlRows = <A, I>(
  schema: Schema.Codec<A, I>,
  rows: readonly QueryResultRow[],
  label: string,
): A[] => rows.map((row) => decodeSqlRow(schema, row, label));

export const decodeFirstSqlRow = <A, I>(
  schema: Schema.Codec<A, I>,
  rows: readonly QueryResultRow[],
  label: string,
): A | null => {
  const first = rows.at(0);

  return first === undefined ? null : decodeSqlRow(schema, first, label);
};

export type DbClient = {
  readonly query: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Promise<{ rows: QueryResultRow[] }>;
};

export type AcquiredTxClient = {
  readonly client: DbClient;
  readonly release: () => Promise<void>;
};

export type SqlDatabase = DbClient & {
  readonly adapter: SqlAdapter;
  readonly tx: <T>(fn: (tx: DbClient) => Promise<T>) => Promise<T>;
  readonly acquireTxClient: () => Promise<AcquiredTxClient>;
  readonly close?: () => Promise<void> | void;
};

const rewritePositionalParams = (sql: string): string => {
  let i = 0;

  return sql.replaceAll("?", () => {
    i += 1;

    return `$${i}`;
  });
};

const runInTx = async <T>(
  acquireTxClient: () => Promise<AcquiredTxClient>,
  fn: (tx: DbClient) => Promise<T>,
): Promise<T> => {
  const acquired = await acquireTxClient();

  try {
    await acquired.client.query("BEGIN");
    const output = await fn(acquired.client);

    await acquired.client.query("COMMIT");

    return output;
  } catch (error) {
    try {
      await acquired.client.query("ROLLBACK");
    } catch {
      // Preserve the original failure when ROLLBACK also fails on a broken connection.
    }

    throw error;
  } finally {
    await acquired.release();
  }
};

class PgliteClient implements SqlDatabase {
  public readonly adapter: SqlAdapter = "pglite";

  private lockChain: Promise<undefined> = Promise.resolve(undefined);

  private readonly db: PGlite;

  constructor(db: PGlite) {
    this.db = db;
  }

  public async query(
    sql: string,
    params: readonly SqlValue[] = [],
  ): Promise<{ rows: QueryResultRow[] }> {
    const acquired = await this.acquireTxClient();

    try {
      return await acquired.client.query(sql, params);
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
      query: async (sql: string, params: readonly SqlValue[] = []) => {
        const result = await this.db.query<QueryResultRow>(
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
    return runInTx(async () => this.acquireTxClient(), fn);
  }

  public async close(): Promise<void> {
    await this.db.close();
  }
}

class PostgresClient implements SqlDatabase {
  public readonly adapter: SqlAdapter = "postgres";

  private readonly pool: Pool;

  private readonly ownsPool: boolean;

  constructor(pool: Pool, ownsPool: boolean) {
    this.pool = pool;
    this.ownsPool = ownsPool;
  }

  public async query(
    sql: string,
    params: readonly SqlValue[] = [],
  ): Promise<{ rows: QueryResultRow[] }> {
    const result = await this.pool.query<QueryResultRow>(
      rewritePositionalParams(sql),
      [...params],
    );

    return { rows: result.rows };
  }

  public async acquireTxClient(): Promise<AcquiredTxClient> {
    const client = await this.pool.connect();

    const txClient: DbClient = {
      query: async (sql: string, params: readonly SqlValue[] = []) => {
        const result = await client.query<QueryResultRow>(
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
    return runInTx(async () => this.acquireTxClient(), fn);
  }

  public async close(): Promise<void> {
    if (this.ownsPool) {
      await this.pool.end();
    }
  }
}

export type PostgresPoolDatabaseOptions = {
  readonly closePool?: boolean;
  readonly initializeSchema?: boolean;
};

export const createPostgresDatabaseFromPool = async (
  pool: Pool,
  options?: PostgresPoolDatabaseOptions,
): Promise<SqlDatabase> => {
  if (options?.initializeSchema ?? true) {
    await pool.query(CORE_SCHEMA_SQL);
  }

  return new PostgresClient(pool, options?.closePool ?? false);
};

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
    // Neon pooler requires TLS; connection strings with `?sslmode=disable` override this in pg.
    ssl: { rejectUnauthorized: false },
  });

  return createPostgresDatabaseFromPool(pool, { closePool: true, initializeSchema: true });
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
