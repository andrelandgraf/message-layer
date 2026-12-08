import { Effect, Match, Result, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { ValidationFailedError, toHttpErrorPayload } from "../core/errors.js";
import type { MessageLayerDomainError } from "../core/errors.js";
import { formatSchemaError, PrincipalSchema } from "../core/schemas.js";
import type { JsonValue, Principal } from "../core/schemas.js";

export type JsonResponseBody =
  | JsonValue
  | undefined
  | readonly JsonResponseBody[]
  | { readonly [key: string]: JsonResponseBody };

export class UnauthorizedHttpError extends Schema.TaggedError<
  UnauthorizedHttpError,
  { readonly brand: unique symbol }
>()("UnauthorizedHttpError", {
  message: Schema.String,
}) {}

export type HttpRouteError = MessageLayerDomainError | UnauthorizedHttpError;

export const parsePrincipalHeader = (headerValue: string | undefined): Principal | null => {
  if (headerValue === undefined || headerValue.length === 0) {
    return null;
  }

  const decoded = Schema.decodeResult(Schema.fromJsonString(PrincipalSchema))(headerValue);

  if (Result.isFailure(decoded)) {
    return null;
  }

  return {
    actorId: decoded.success.actorId,
    orgId: decoded.success.orgId,
    scopes: [...decoded.success.scopes],
    provider: decoded.success.provider,
  };
};

export const jsonResponse = (
  body: JsonResponseBody,
  status = 200,
): HttpServerResponse.HttpServerResponse =>
  HttpServerResponse.jsonUnsafe(body, { status });

export const requirePrincipalEffect = Effect.gen(function* () {
  const req = yield* HttpServerRequest.HttpServerRequest;
  const principal = parsePrincipalHeader(req.headers["x-principal"]);

  if (principal === null) {
    return yield* UnauthorizedHttpError.make({ message: "missing or invalid principal" });
  }

  return principal;
});

export const decodeJsonBody = <A, I>(
  schema: Schema.Codec<A, I>,
): Effect.Effect<A, ValidationFailedError, HttpServerRequest.HttpServerRequest> =>
  Effect.gen(function* () {
    const req = yield* HttpServerRequest.HttpServerRequest;

    const raw = yield* req.json.pipe(
      Effect.mapError((cause) => ValidationFailedError.make({ message: "invalid json body", cause })),
    );

    return yield* Schema.decodeUnknownEffect(schema)(raw).pipe(
      Effect.mapError((cause) =>
        ValidationFailedError.make({ message: formatSchemaError(cause), cause }),
      ),
    );
  });

export const decodeOptionalJsonBody = <A, I>(
  schema: Schema.Codec<A, I>,
): Effect.Effect<A | null, ValidationFailedError, HttpServerRequest.HttpServerRequest> =>
  Effect.gen(function* () {
    const req = yield* HttpServerRequest.HttpServerRequest;

    const text = yield* req.text.pipe(
      Effect.mapError((cause) => ValidationFailedError.make({ message: "invalid body", cause })),
    );

    if (text.trim().length === 0) {
      return null;
    }

    return yield* Schema.decodeEffect(Schema.fromJsonString(schema))(text).pipe(
      Effect.mapError((cause) =>
        ValidationFailedError.make({ message: formatSchemaError(cause), cause }),
      ),
    );
  });

const NonNegativeIntFromStringSchema = Schema.FiniteFromString.pipe(
  Schema.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0)),
);

export const decodeOptionalIntQueryParam = (
  query: URLSearchParams,
  name: string,
): Effect.Effect<number | undefined, ValidationFailedError> => {
  const raw = query.get(name);

  if (raw === null) {
    return Effect.undefined;
  }

  return Schema.decodeEffect(NonNegativeIntFromStringSchema)(raw).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({
        message: `${name}: ${formatSchemaError(cause)}`,
        cause,
      }),
    ),
  );
};

export const readPathParam = (
  name: string,
): Effect.Effect<string, ValidationFailedError, HttpRouter.RouteContext> =>
  Effect.gen(function* () {
    const params = yield* HttpRouter.params;
    const value = params[name];

    if (value === undefined || value.length === 0) {
      return yield* ValidationFailedError.make({ message: `missing path param: ${name}` });
    }

    return value;
  });

export const getSearchParams = (req: HttpServerRequest.HttpServerRequest): URLSearchParams => {
  const parsed = new URL(req.url, "http://localhost");

  return parsed.searchParams;
};

export const mapHttpRouteError = (
  error: HttpRouteError,
): HttpServerResponse.HttpServerResponse =>
  Match.value(error).pipe(
    Match.tag("UnauthorizedHttpError", (err) => jsonResponse({ error: err.message }, 401)),
    Match.orElse((domainError) => {
      const payload = toHttpErrorPayload(domainError);

      return jsonResponse(payload.body, payload.status);
    }),
  );
