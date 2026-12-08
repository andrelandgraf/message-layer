import { createHmac, timingSafeEqual } from "node:crypto";
import { Result, Schema } from "effect";
import { WebhookDeliveryEnvelopeSchema } from "./schemas.js";
import type { WebhookDeliveryEnvelope } from "./types.js";

/**
 * Verify `x-message-layer-signature` (hex SHA-256 HMAC over the raw body).
 * Returns false on malformed input; never throws.
 */
export const verifyWebhookSignature = (input: {
  readonly rawBody: string;
  readonly signature: string | null | undefined;
  readonly secret: string;
}): boolean => {
  if (input.signature === null || input.signature === undefined || input.signature.length === 0) {
    return false;
  }

  if (input.secret.length === 0) {
    return false;
  }

  const expected = createHmac("sha256", input.secret).update(input.rawBody).digest("hex");
  const lhs = Buffer.from(input.signature, "hex");
  const rhs = Buffer.from(expected, "hex");

  if (lhs.length !== rhs.length) {
    return false;
  }

  return timingSafeEqual(lhs, rhs);
};

/** Parse a webhook delivery body into a typed envelope, or `null` if invalid. */
export const parseWebhookDeliveryEnvelope = (rawBody: string): WebhookDeliveryEnvelope | null => {
  const decoded = Schema.decodeResult(Schema.fromJsonString(WebhookDeliveryEnvelopeSchema))(
    rawBody,
  );

  if (Result.isFailure(decoded)) {
    return null;
  }

  const envelope = decoded.success;

  return {
    deliveryId: envelope.deliveryId,
    subscriptionId: envelope.subscriptionId,
    event: {
      ...envelope.event,
      createdAt: envelope.event.createdAt ?? "",
    },
  };
};
