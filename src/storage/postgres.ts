export {
  createPostgresDatabase,
  createPostgresDatabaseFromPool,
  type PostgresPoolDatabaseOptions,
} from "../db.js";

export type PostgresStorageDescriptor = {
  readonly adapter: "postgres";
  readonly path: string;
};

export const postgres = (connectionString: string): PostgresStorageDescriptor => {
  if (connectionString.trim().length === 0) {
    throw new Error("postgres: connectionString must be non-empty");
  }

  return { adapter: "postgres", path: connectionString };
};
