import { Effect, Predicate, Result, Schema, SchemaIssue } from "effect";
import { ValidationFailedError } from "./errors.js";

export type JsonValue = Schema.Json;

export type JsonObject = Readonly<Record<string, JsonValue>>;

export const ActorTypeSchema = Schema.Literals(["human", "agent", "app"]);

export type ActorType = typeof ActorTypeSchema.Type;

export const VisibilitySchema = Schema.Literals(["private", "public"]);

export type Visibility = typeof VisibilitySchema.Type;

export const messagePartTypes = [
  "text",
  "mention",
  "command",
  "tool_call",
  "tool_result",
  "artifact",
  "approval_request",
  "approval_response",
  "ui",
] as const;

export const MessagePartTypeSchema = Schema.Literals(messagePartTypes);

export type MessagePartType = typeof MessagePartTypeSchema.Type;

export const StreamTypeSchema = Schema.Literals(["channel", "thread"]);

export type StreamType = typeof StreamTypeSchema.Type;

export const UnreadWatermarkSchema = Schema.Literals(["seen", "ack"]);

export type UnreadWatermark = typeof UnreadWatermarkSchema.Type;

export const MessageQueryScopeSchema = Schema.Literals(["readable", "member"]);

export type MessageQueryScope = typeof MessageQueryScopeSchema.Type;

export const QueryMessagesOrderSchema = Schema.Literals(["asc", "desc"]);

export type QueryMessagesOrder = typeof QueryMessagesOrderSchema.Type;

export const PrincipalSchema = Schema.Struct({
  actorId: Schema.NonEmptyString,
  orgId: Schema.NonEmptyString,
  scopes: Schema.Array(Schema.String),
  provider: Schema.NonEmptyString,
});

export type Principal = {
  actorId: string;
  orgId: string;
  scopes: string[];
  provider: string;
};

export const JsonRecordSchema = Schema.Record(Schema.String, Schema.Json);

export const MessagePartSchema = Schema.Struct({
  type: MessagePartTypeSchema,
  payload: JsonRecordSchema,
});

export type MessagePart = {
  type: MessagePartType;
  payload: JsonObject;
};

export const PermissionRequestStatusSchema = Schema.Literals(["open", "approved", "denied"]);

export type PermissionRequestStatus = typeof PermissionRequestStatusSchema.Type;

export const RegisteredCommandStatusSchema = Schema.Literals(["pending", "active", "disabled"]);

export type RegisteredCommandStatus = typeof RegisteredCommandStatusSchema.Type;

export const eventTypes = [
  "channel.created",
  "thread.created",
  "message.appended",
  "mention.recorded",
  "command.invoked",
  "command.registration_requested",
  "command.registered",
  "command.deleted",
  "message.redacted",
  "membership.updated",
  "cursor.updated",
  "grant.created",
  "grant.revoked",
  "permission_request.created",
  "permission_request.resolved",
  "privacy_policy.updated",
  "artifact.registered",
  "artifact.deleted",
  "memory.promoted",
  "audit.logged",
  "org.created",
  "client.registered",
] as const;

export const EventTypeSchema = Schema.Literals(eventTypes);

export type EventType = typeof EventTypeSchema.Type;

export const PositiveIntSchema = Schema.Int.check(Schema.isGreaterThan(0));

export const NonNegativeIntSchema = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));

export const decodeJsonString = <A, I>(
  schema: Schema.Codec<A, I>,
  rawJson: string,
  label: string,
): Effect.Effect<A, ValidationFailedError> =>
  Schema.decodeEffect(Schema.fromJsonString(schema))(rawJson).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({
        message: `invalid ${label}: ${formatSchemaError(cause)}`,
        cause,
      }),
    ),
  );

export const decodeJsonValue = <A, I>(
  schema: Schema.Codec<A, I>,
  value: JsonValue,
  label: string,
): Effect.Effect<A, ValidationFailedError> =>
  Schema.decodeUnknownEffect(schema)(value).pipe(
    Effect.mapError((cause) =>
      ValidationFailedError.make({
        message: `invalid ${label}: ${formatSchemaError(cause)}`,
        cause,
      }),
    ),
  );

export const parseJsonValueResult = <A, I>(
  schema: Schema.Codec<A, I>,
  value: JsonValue,
): { readonly ok: true; readonly data: A } | { readonly ok: false; readonly message: string } => {
  const result = Schema.decodeUnknownResult(schema)(value);

  if (Result.isSuccess(result)) {
    return { ok: true, data: result.success };
  }

  return { ok: false, message: formatSchemaError(result.failure) };
};

export const formatIssuePathSegment = (
  segment: PropertyKey | { readonly key: PropertyKey },
): string => (Predicate.isObject(segment) ? String(segment.key) : String(segment));

export const formatSchemaError = (error: Schema.SchemaError): string => {
  const formatted = SchemaIssue.makeFormatterStandardSchemaV1()(error.issue);

  return formatted.issues
    .map((issue) => {
      const path =
        issue.path === undefined || issue.path.length === 0
          ? ""
          : issue.path.map(formatIssuePathSegment).join(".");

      return path.length > 0 ? `${path}: ${issue.message}` : issue.message;
    })
    .join("; ");
};
