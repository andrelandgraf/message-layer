import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createHmac,
  randomBytes,
  timingSafeEqual,
} from "node:crypto";
import { Predicate, Result, Schema } from "effect";
import type { JsonObject } from "../../core/schemas.js";
import { JsonRecordSchema } from "../../core/schemas.js";
import { ValidationError } from "../../types.js";

export type TelegramCallOptions = {
  readonly apiBaseUrl: string;
  readonly token: string;
  readonly method: string;
  readonly payload: JsonObject;
  readonly timeoutMs: number;
};

export const deriveEncryptionKey = (secret: string): Buffer =>
  createHash("sha256").update(secret, "utf8").digest();

export const encryptToken = (token: string, key: Buffer): string => {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const encrypted = Buffer.concat([cipher.update(token, "utf8"), cipher.final()]);
  const tag = cipher.getAuthTag();

  return `v1:${iv.toString("base64url")}:${tag.toString("base64url")}:${encrypted.toString("base64url")}`;
};

export const decryptToken = (encoded: string, key: Buffer): string => {
  const [version, ivRaw, tagRaw, payloadRaw] = encoded.split(":");

  if (
    version !== "v1" ||
    ivRaw === undefined ||
    ivRaw.length === 0 ||
    tagRaw === undefined ||
    tagRaw.length === 0 ||
    payloadRaw === undefined ||
    payloadRaw.length === 0
  ) {
    throw new ValidationError("invalid encrypted bot token format");
  }

  const iv = Buffer.from(ivRaw, "base64url");
  const tag = Buffer.from(tagRaw, "base64url");
  const encrypted = Buffer.from(payloadRaw, "base64url");
  const decipher = createDecipheriv("aes-256-gcm", key, iv);

  decipher.setAuthTag(tag);

  return Buffer.concat([decipher.update(encrypted), decipher.final()]).toString("utf8");
};

export const computeWebhookSecret = (
  signingKey: string,
  setupId: string,
  secretSalt: string,
): string =>
  createHmac("sha256", signingKey).update(`telegram:${setupId}:${secretSalt}`).digest("hex");

export const secureEquals = (left: string, right: string): boolean => {
  const leftBytes = Buffer.from(left, "utf8");
  const rightBytes = Buffer.from(right, "utf8");

  if (leftBytes.length !== rightBytes.length) {
    timingSafeEqual(leftBytes, Buffer.alloc(leftBytes.length));

    return false;
  }

  return timingSafeEqual(leftBytes, rightBytes);
};

export const telegramCall = async (options: TelegramCallOptions): Promise<JsonObject> => {
  const endpoint = `${options.apiBaseUrl.replace(/\/+$/u, "")}/bot${options.token}/${options.method}`;

  const response = await fetch(endpoint, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(options.payload),
    signal: AbortSignal.timeout(options.timeoutMs),
  });

  const text = await response.text();
  const raw = text.length === 0 ? "{}" : text;
  const decoded = Schema.decodeResult(Schema.fromJsonString(JsonRecordSchema))(raw);

  if (Result.isFailure(decoded)) {
    throw new ValidationError(`telegram ${options.method} returned non-json response`);
  }

  if (!response.ok) {
    throw new ValidationError(`telegram ${options.method} failed with status ${response.status}`);
  }

  const json = decoded.success;

  if (json.ok !== true) {
    const description = Predicate.isString(json.description) ? `: ${json.description}` : "";

    throw new ValidationError(`telegram ${options.method} returned ok=false${description}`);
  }

  return json;
};

export const extractTelegramResult = <A, I>(
  payload: JsonObject,
  schema: Schema.Codec<A, I>,
  method: string,
): A => {
  const parsed = Schema.decodeUnknownResult(schema)(payload.result);

  if (Result.isFailure(parsed)) {
    throw new ValidationError(`telegram ${method} result payload invalid`);
  }

  return parsed.success;
};

export const runTelegramStep = async <T>(
  fn: () => Promise<T>,
): Promise<Result.Result<T, Error>> => {
  try {
    return Result.succeed(await fn());
  } catch (error) {
    return Result.fail(error instanceof Error ? error : new Error(String(error)));
  }
};
