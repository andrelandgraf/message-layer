import { Predicate, Schema } from "effect";

const MAX_ERROR_BODY_LENGTH = 256;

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

export class InvalidDurableStreamOffsetError extends Schema.TaggedError<
  InvalidDurableStreamOffsetError,
  { readonly brand: unique symbol }
>()("InvalidDurableStreamOffsetError", {
  streamId: Schema.String,
  offset: Schema.String,
  message: Schema.String,
}) {}

export const toTransportErrorMessage = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

export const truncateErrorBody = (rawBody: string): string => {
  const trimmed = rawBody.trim();

  return trimmed.length <= MAX_ERROR_BODY_LENGTH
    ? trimmed
    : `${trimmed.slice(0, MAX_ERROR_BODY_LENGTH)}...`;
};

const readErrorCode = (error: Error): string | undefined =>
  "code" in error && Predicate.isString(error.code) ? error.code : undefined;

export const formatErrorDetail = (cause: unknown): string => {
  if (!(cause instanceof Error)) {
    return String(cause);
  }

  const code = readErrorCode(cause);
  const header = code === undefined ? cause.message : `${cause.message} (code=${code})`;
  const primary = cause.stack ?? header;

  if (cause.cause === undefined) {
    return code === undefined ? primary : `${primary} [code=${code}]`;
  }

  return `${primary}\nCaused by: ${formatErrorDetail(cause.cause)}`;
};
