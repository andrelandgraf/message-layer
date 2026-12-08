import type { DomainEvent, EventType } from "./types.js";

export const webhookEventSupport = {
  "channel.created": true,
  "thread.created": true,
  "message.appended": true,
  "mention.recorded": true,
  "command.invoked": true,
  "command.registration_requested": true,
  "command.registered": true,
  "command.deleted": true,
  "message.redacted": true,
  "membership.updated": true,
  "cursor.updated": true,
  "grant.created": true,
  "grant.revoked": true,
  "permission_request.created": true,
  "permission_request.resolved": true,
  "privacy_policy.updated": true,
  "artifact.registered": true,
  "artifact.deleted": true,
  "memory.promoted": true,
  "audit.logged": true,
  "org.created": true,
  "client.registered": true,
} as const satisfies Record<EventType, boolean>;

export type WebSocketEventDeliveryMode = "stream-scoped" | "not-delivered";

export const webSocketEventSupport = {
  "channel.created": "stream-scoped",
  "thread.created": "stream-scoped",
  "message.appended": "stream-scoped",
  "mention.recorded": "stream-scoped",
  "command.invoked": "stream-scoped",
  "command.registration_requested": "not-delivered",
  "command.registered": "not-delivered",
  "command.deleted": "not-delivered",
  "message.redacted": "stream-scoped",
  "membership.updated": "stream-scoped",
  "cursor.updated": "stream-scoped",
  "grant.created": "not-delivered",
  "grant.revoked": "not-delivered",
  "permission_request.created": "not-delivered",
  "permission_request.resolved": "not-delivered",
  "privacy_policy.updated": "not-delivered",
  "artifact.registered": "stream-scoped",
  "artifact.deleted": "stream-scoped",
  "memory.promoted": "stream-scoped",
  "audit.logged": "not-delivered",
  "org.created": "not-delivered",
  "client.registered": "not-delivered",
} as const satisfies Record<EventType, WebSocketEventDeliveryMode>;

export const isWebhookSupportedEventType = (eventType: EventType): boolean =>
  webhookEventSupport[eventType];

export const getWebSocketEventDeliveryMode = (
  eventType: EventType,
): WebSocketEventDeliveryMode => webSocketEventSupport[eventType];

export const isWebSocketEventDeliverable = (event: DomainEvent): boolean =>
  getWebSocketEventDeliveryMode(event.type) === "stream-scoped" && event.streamId !== null;
