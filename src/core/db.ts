import { Context, Effect, Layer, Predicate, Schema } from "effect";
import type { AcquiredTxClient, DbClient, QueryResultRow, SqlDatabase, SqlValue } from "../db.js";
import { DatabaseError } from "./errors.js";

const toSanitizedDbCause = (cause: unknown): { readonly code?: string; readonly message: string } => {
  const message = cause instanceof Error ? cause.message : String(cause);

  const code =
    Predicate.isObject(cause) && "code" in cause && Predicate.isString(cause.code)
      ? cause.code
      : undefined;

  return code === undefined ? { message } : { code, message };
};

export type SqlTransaction = {
  readonly query: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<readonly QueryResultRow[], DatabaseError>;
  readonly queryOne: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<QueryResultRow | null, DatabaseError>;
  readonly queryRows: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<readonly A[], DatabaseError>;
  readonly queryRowOne: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<A | null, DatabaseError>;
  readonly rawClient: DbClient;
};

const decodeRow = <A, I>(
  row: QueryResultRow,
  schema: Schema.Codec<A, I>,
  operation: string,
): Effect.Effect<A, DatabaseError> =>
  Schema.decodeUnknownEffect(schema)(row).pipe(
    Effect.mapError((cause) =>
      DatabaseError.make({
        operation,
        message: `database row decode failed: ${String(cause)}`,
        cause,
      }),
    ),
  );

const makeQuery =
  (client: DbClient) =>
  (
    sql: string,
    params: readonly SqlValue[] = [],
  ): Effect.Effect<readonly QueryResultRow[], DatabaseError> =>
    Effect.tryPromise({
      try: async () => {
        const res = await client.query(sql, [...params]);

        return res.rows;
      },
      catch: (cause) => {
        const sanitized = toSanitizedDbCause(cause);

        return DatabaseError.make({
          operation: "db.query",
          message: sanitized.message,
          cause: sanitized,
        });
      },
    }).pipe(Effect.withSpan("db.query"));

const wrapDbClient = (client: DbClient): SqlTransaction => {
  const query = makeQuery(client);

  const queryOne = (
    sql: string,
    params: readonly SqlValue[] = [],
  ): Effect.Effect<QueryResultRow | null, DatabaseError> =>
    query(sql, params).pipe(
      Effect.map((rows) => rows.at(0) ?? null),
      Effect.withSpan("db.query_one"),
    );

  return {
    rawClient: client,
    query,
    queryOne,
    queryRows: <A, I>(
      sql: string,
      params: readonly SqlValue[],
      schema: Schema.Codec<A, I>,
    ) =>
      query(sql, params).pipe(
        Effect.flatMap((rows) =>
          Effect.forEach(rows, (row) => decodeRow(row, schema, "db.queryRows"), { concurrency: 1 }),
        ),
        Effect.withSpan("db.query_rows"),
      ),
    queryRowOne: <A, I>(
      sql: string,
      params: readonly SqlValue[],
      schema: Schema.Codec<A, I>,
    ) =>
      queryOne(sql, params).pipe(
        Effect.flatMap((row) =>
          row === null
            ? Effect.succeed<A | null>(null)
            : decodeRow(row, schema, "db.queryRowOne"),
        ),
        Effect.withSpan("db.query_row_one"),
      ),
  };
};

const acquireConnection = (db: SqlDatabase): Effect.Effect<AcquiredTxClient, DatabaseError> =>
  Effect.tryPromise({
    try: async () => db.acquireTxClient(),
    catch: (cause) => {
      const sanitized = toSanitizedDbCause(cause);

      return DatabaseError.make({
        operation: "db.tx.acquire",
        message: sanitized.message,
        cause: sanitized,
      });
    },
  });

const releaseConnection = (acquired: AcquiredTxClient): Effect.Effect<void> =>
  Effect.promise(async () => acquired.release());

const runTransaction = <A, E>(
  db: SqlDatabase,
  fn: (tx: SqlTransaction) => Effect.Effect<A, E>,
): Effect.Effect<A, E | DatabaseError> =>
  Effect.acquireUseRelease(
    acquireConnection(db),
    (acquired) => {
      const tx = wrapDbClient(acquired.client);

      return tx.query("BEGIN").pipe(
        Effect.andThen(fn(tx)),
        Effect.tap(() => tx.query("COMMIT")),
        Effect.onError(() =>
          tx
            .query("ROLLBACK")
            .pipe(Effect.catch((error) => Effect.logWarning("db.tx rollback failed", error.message))),
        ),
      );
    },
    releaseConnection,
  ).pipe(Effect.withSpan("db.tx"));

export type DatabaseApi = {
  readonly raw: SqlDatabase;
  readonly query: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<readonly QueryResultRow[], DatabaseError>;
  readonly queryOne: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<QueryResultRow | null, DatabaseError>;
  readonly queryRows: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<readonly A[], DatabaseError>;
  readonly queryRowOne: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<A | null, DatabaseError>;
  readonly tx: <A, E>(
    fn: (tx: SqlTransaction) => Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | DatabaseError>;
};

export class DatabaseService extends Context.Service<DatabaseService, DatabaseApi>()(
  "message-layer/core/db/DatabaseService",
) {
  static readonly make = (db: SqlDatabase) =>
    Effect.sync(() => {
      const base = wrapDbClient(db);

      return {
        raw: db,
        query: base.query,
        queryOne: base.queryOne,
        queryRows: base.queryRows,
        queryRowOne: base.queryRowOne,
        tx: <A, E>(fn: (tx: SqlTransaction) => Effect.Effect<A, E>) => runTransaction(db, fn),
      };
    });

  static readonly layer = (db: SqlDatabase): Layer.Layer<DatabaseService> =>
    Layer.effect(this, this.make(db));
}
