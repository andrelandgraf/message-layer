import { Match, Schema } from "effect";

const OptionalNullableString = Schema.String.pipe(Schema.NullOr, Schema.optional);

export class PermissionDeniedError extends Schema.TaggedError<
  PermissionDeniedError,
  { readonly brand: unique symbol }
>()("PermissionDeniedError", {
  message: Schema.String,
  capability: OptionalNullableString,
  resourceType: OptionalNullableString,
  resourceId: OptionalNullableString,
}) {}

export class ValidationFailedError extends Schema.TaggedError<
  ValidationFailedError,
  { readonly brand: unique symbol }
>()("ValidationFailedError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

export class ResourceNotFoundError extends Schema.TaggedError<
  ResourceNotFoundError,
  { readonly brand: unique symbol }
>()("ResourceNotFoundError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

export class DatabaseError extends Schema.TaggedError<
  DatabaseError,
  { readonly brand: unique symbol }
>()("DatabaseError", {
  operation: Schema.String,
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

export class StorageError extends Schema.TaggedError<
  StorageError,
  { readonly brand: unique symbol }
>()("StorageError", {
  operation: Schema.String,
  key: Schema.String,
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

export class TransportError extends Schema.TaggedError<
  TransportError,
  { readonly brand: unique symbol }
>()("TransportError", {
  operation: Schema.String,
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

export type MessageLayerDomainError =
  | PermissionDeniedError
  | ValidationFailedError
  | ResourceNotFoundError
  | DatabaseError
  | StorageError
  | TransportError;

export class PermissionError extends Error {
  public readonly code = "PERMISSION_DENIED";

  public readonly capability: string | null;

  public readonly resourceType: string | null;

  public readonly resourceId: string | null;

  constructor(
    message: string,
    info: {
      readonly capability?: string | null;
      readonly resourceType?: string | null;
      readonly resourceId?: string | null;
    } = {},
  ) {
    super(message);
    this.name = "PermissionError";
    this.capability = info.capability ?? null;
    this.resourceType = info.resourceType ?? null;
    this.resourceId = info.resourceId ?? null;
  }
}

export class ValidationError extends Error {
  public readonly code = "VALIDATION";

  constructor(message: string) {
    super(message);
    this.name = "ValidationError";
  }
}

export class NotFoundError extends Error {
  public readonly code = "NOT_FOUND";

  constructor(message: string) {
    super(message);
    this.name = "NotFoundError";
  }
}

export const toBoundaryError = (error: MessageLayerDomainError): Error =>
  Match.value(error).pipe(
    Match.tag("PermissionDeniedError", (err) =>
      new PermissionError(err.message, {
        capability: err.capability ?? null,
        resourceType: err.resourceType ?? null,
        resourceId: err.resourceId ?? null,
      }),
    ),
    Match.tag("ValidationFailedError", (err) => new ValidationError(err.message)),
    Match.tag("ResourceNotFoundError", (err) => new NotFoundError(err.message)),
    Match.tag("DatabaseError", (err) => new Error(err.message, { cause: err.cause })),
    Match.tag("StorageError", (err) => new Error(err.message, { cause: err.cause })),
    Match.tag("TransportError", (err) => new Error(err.message, { cause: err.cause })),
    Match.exhaustive,
  );

export type HttpErrorPayload = {
  readonly status: number;
  readonly body: {
    readonly error: string;
    readonly code: string;
    readonly capability?: string | null;
    readonly resourceType?: string | null;
    readonly resourceId?: string | null;
  };
};

export const toHttpErrorPayload = (error: MessageLayerDomainError): HttpErrorPayload =>
  Match.value(error).pipe(
    Match.tag("PermissionDeniedError", (err) => ({
      status: 403,
      body: {
        error: err.message,
        code: "PERMISSION_DENIED",
        capability: err.capability ?? null,
        resourceType: err.resourceType ?? null,
        resourceId: err.resourceId ?? null,
      },
    })),
    Match.tag("ResourceNotFoundError", (err) => ({
      status: 404,
      body: {
        error: err.message,
        code: "NOT_FOUND",
      },
    })),
    Match.tag("ValidationFailedError", (err) => ({
      status: 400,
      body: {
        error: err.message,
        code: "VALIDATION",
      },
    })),
    Match.tag("DatabaseError", () => ({
      status: 500,
      body: {
        error: "unexpected error",
        code: "ERROR",
      },
    })),
    Match.tag("StorageError", () => ({
      status: 500,
      body: {
        error: "unexpected error",
        code: "ERROR",
      },
    })),
    Match.tag("TransportError", (err) => ({
      status: 502,
      body: {
        error: err.message,
        code: "ERROR",
      },
    })),
    Match.exhaustive,
  );
