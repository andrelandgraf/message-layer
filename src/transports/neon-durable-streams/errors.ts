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

export class DurableStreamAccessDeniedError extends Schema.TaggedError<
  DurableStreamAccessDeniedError,
  { readonly brand: unique symbol }
>()("DurableStreamAccessDeniedError", {
  operation: Schema.String,
  streamId: Schema.String,
  status: Schema.Finite,
  message: Schema.String,
}) {}

export class InvalidDurableStreamIdError extends Schema.TaggedError<
  InvalidDurableStreamIdError,
  { readonly brand: unique symbol }
>()("InvalidDurableStreamIdError", {
  operation: Schema.String,
  streamId: Schema.String,
  message: Schema.String,
}) {}

export const toTransportErrorMessage = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);
