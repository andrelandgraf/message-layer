import { Result, Schema } from "effect";
import { formatSchemaError } from "../core/schemas.js";
import type { QueryResultRow } from "../db.js";

export const decodeSqlRow = <A, I>(
  schema: Schema.Codec<A, I>,
  row: QueryResultRow,
  context: string,
): A => {
  const decoded = Schema.decodeUnknownResult(schema)(row);

  if (Result.isFailure(decoded)) {
    throw new Error(`invalid SQL row for ${context}: ${formatSchemaError(decoded.failure)}`);
  }

  return decoded.success;
};

export const decodeSqlRows = <A, I>(
  schema: Schema.Codec<A, I>,
  rows: readonly QueryResultRow[],
  context: string,
): A[] => rows.map((row, index) => decodeSqlRow(schema, row, `${context}[${index}]`));

export const decodeFirstSqlRow = <A, I>(
  schema: Schema.Codec<A, I>,
  rows: readonly QueryResultRow[],
  context: string,
): A | null => {
  const [first] = rows;

  if (first === undefined) {
    return null;
  }

  return decodeSqlRow(schema, first, context);
};
