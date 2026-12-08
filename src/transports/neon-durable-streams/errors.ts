import { Schema } from "effect";

export class DurableStreamTransportError extends Schema.TaggedError<
  DurableStreamTransportError,
  { readonly brand: unique symbol }
>()("DurableStreamTransportError", {
  operation: Schema.String,
  message: Schema.String,
  status: Schema.optional(Schema.Finite),
  cause: Schema.optional(Schema.Unknown),
}) {}

export class DurableStreamNotFoundError extends Schema.TaggedError<
  DurableStreamNotFoundError,
  { readonly brand: unique symbol }
>()("DurableStreamNotFoundError", {
  streamId: Schema.String,
  message: Schema.String,
}) {}

export const toTransportErrorMessage = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);
