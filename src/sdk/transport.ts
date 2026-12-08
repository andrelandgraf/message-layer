import { Result, Schema } from "effect";
import { formatSchemaError } from "../core/schemas.js";
import type { Principal } from "../types.js";
import { WebSocketFrameSchema } from "./schemas.js";
import type { MessageLayerClientOptions, WebSocketEvent, WebSocketHandle } from "./types.js";

export class MessageLayerHttpError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(status: number, bodyText: string) {
    super(`message-layer ${status}: ${bodyText}`);
    this.name = "MessageLayerHttpError";
    this.status = status;
    this.body = bodyText;
  }
}

export type RequestOptions = {
  readonly method?: string;
  readonly body?: object;
  readonly noAuth?: boolean;
};

export type SubscribeOptions = {
  readonly streamType?: "channel" | "thread";
  readonly fromSeq?: number;
  readonly onEvent: (event: WebSocketEvent) => void;
  readonly onError?: (error: Error) => void;
  readonly onClose?: () => void;
  readonly WebSocket?: typeof globalThis.WebSocket;
};

const toWebSocketBaseUrl = (baseUrl: string): string => {
  if (baseUrl.startsWith("https://")) {
    return `wss://${baseUrl.slice("https://".length)}`;
  }

  if (baseUrl.startsWith("http://")) {
    return `ws://${baseUrl.slice("http://".length)}`;
  }

  return baseUrl;
};

const parseRawResponse = (
  text: string,
): { readonly ok: true; readonly value: unknown } | { readonly ok: false } => {
  if (text.length === 0) {
    return { ok: true, value: {} };
  }

  try {
    return { ok: true, value: JSON.parse(text) };
  } catch {
    return { ok: false };
  }
};

export class SdkTransport {
  readonly baseUrl: string;
  readonly principal: Principal | undefined;
  readonly apiKey: string | undefined;
  readonly apiKeyHeader: string;
  private readonly fetchImpl: typeof globalThis.fetch;

  constructor(options: MessageLayerClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/$/u, "");
    this.principal = options.principal;
    this.apiKey = options.apiKey;
    this.apiKeyHeader = options.apiKeyHeader ?? "x-api-key";
    this.fetchImpl = options.fetch ?? globalThis.fetch;
  }

  private buildHeaders(noAuth: boolean): Headers {
    const headers = new Headers({ "content-type": "application/json" });

    if (!noAuth && this.principal !== undefined) {
      headers.set("x-principal", JSON.stringify(this.principal));
    }

    if (this.apiKey !== undefined && this.apiKey.length > 0) {
      headers.set(this.apiKeyHeader, this.apiKey);
    }

    return headers;
  }

  async requestRaw(path: string, options: RequestOptions = {}): Promise<string> {
    const response = await this.fetchImpl(`${this.baseUrl}${path}`, {
      method: options.method ?? "GET",
      headers: this.buildHeaders(options.noAuth === true),
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    });

    const text = await response.text();

    if (response.ok) {
      return text;
    }

    const parsed = parseRawResponse(text);
    const formatted = parsed.ok ? JSON.stringify(parsed.value) : JSON.stringify({ raw: text });

    throw new MessageLayerHttpError(response.status, formatted);
  }

  async requestJson<A, I>(
    path: string,
    schema: Schema.Codec<A, I>,
    options: RequestOptions = {},
  ): Promise<A> {
    const text = await this.requestRaw(path, options);
    const parsed = parseRawResponse(text);

    if (!parsed.ok) {
      throw new Error(`message-layer invalid JSON response from ${path}`);
    }

    const decoded = Schema.decodeUnknownResult(schema)(parsed.value);

    if (Result.isFailure(decoded)) {
      throw new Error(
        `message-layer unexpected response shape from ${path}: ${formatSchemaError(decoded.failure)}`,
      );
    }

    return decoded.success;
  }

  async requestVoid(path: string, options: RequestOptions = {}): Promise<void> {
    await this.requestRaw(path, options);
  }

  subscribe(streamId: string, options: SubscribeOptions): WebSocketHandle {
    const wsBase = toWebSocketBaseUrl(this.baseUrl);
    const params = new URLSearchParams();

    if (this.principal !== undefined) {
      params.set("principal", JSON.stringify(this.principal));
    }

    if (this.apiKey !== undefined && this.apiKey.length > 0) {
      params.set(this.apiKeyHeader, this.apiKey);
    }

    const qs = params.toString();
    const WsCtor = options.WebSocket ?? globalThis.WebSocket;
    const ws = new WsCtor(`${wsBase}/v1/ws${qs.length > 0 ? `?${qs}` : ""}`);

    ws.addEventListener("open", () => {
      ws.send(
        JSON.stringify({
          type: "subscribe",
          streamId,
          streamType: options.streamType ?? "channel",
          fromSeq: options.fromSeq ?? 0,
        }),
      );
    });

    ws.addEventListener("message", (msg: MessageEvent) => {
      const parsed = parseRawResponse(String(msg.data));

      if (!parsed.ok) {
        options.onError?.(new Error("WebSocket received invalid JSON frame"));

        return;
      }

      const decoded = Schema.decodeUnknownResult(WebSocketFrameSchema)(parsed.value);

      if (Result.isFailure(decoded)) {
        options.onError?.(
          new Error(`WebSocket received unexpected frame: ${formatSchemaError(decoded.failure)}`),
        );

        return;
      }

      const frame = decoded.success;

      if (frame.type === "event" && frame.event !== undefined) {
        options.onEvent(frame.event);
      } else if (frame.type === "error" && options.onError !== undefined) {
        options.onError(new Error(frame.error ?? "WebSocket error"));
      }
    });

    ws.addEventListener("error", () => {
      options.onError?.(new Error("WebSocket connection error"));
    });

    ws.addEventListener("close", () => {
      options.onClose?.();
    });

    return {
      close: () => {
        ws.close();
      },
    };
  }
}
