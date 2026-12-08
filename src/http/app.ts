import type { IncomingMessage } from "node:http";
import { Effect, Layer, Match, Predicate, Result, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { TransportError } from "../core/errors.js";
import type { MessageLayer } from "../core/facade.js";
import type { MessageLayerServices } from "../core/layer.js";
import type { JsonValue } from "../core/schemas.js";
import { mapHttpRouteError } from "./helpers.js";
import type { HttpRouteError, JsonResponseBody } from "./helpers.js";

export type HttpMethod = "GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS";

export type HttpRouteRequest = {
  readonly header: (name: string) => string | undefined;
  readonly param: {
    (): Readonly<Record<string, string>>;
    (name: string): string;
  };
  readonly query: (name: string) => string | undefined;
  readonly json: () => Promise<JsonValue>;
  readonly text: () => Promise<string>;
  readonly raw: Request;
};

export type HttpRouteContext = {
  readonly req: HttpRouteRequest;
  readonly json: (body: JsonResponseBody, status?: number) => Response;
  readonly text: (body: string, status?: number) => Response;
};

export type WebRouteHandler = (c: HttpRouteContext) => Response | Promise<Response>;

export type EffectRouteHandler = Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  HttpRouteError,
  MessageLayerServices | HttpServerRequest.HttpServerRequest | HttpRouter.RouteContext
>;

type RegisteredRoute = {
  readonly method: HttpMethod;
  readonly path: `/${string}`;
  readonly handler: EffectRouteHandler;
};

const isPathInput = (value: string): value is `/${string}` => value.startsWith("/");

const toPathInput = (path: string): `/${string}` => (isPathInput(path) ? path : `/${path}`);

const buildRouteContext = (
  req: HttpServerRequest.HttpServerRequest,
  webRequest: Request,
  rawParams: Readonly<Record<string, string | undefined>>,
): HttpRouteContext => {
  const url = new URL(req.url, "http://localhost");

  const paramsRecord: Record<string, string> = Object.fromEntries(
    Object.entries(rawParams).filter(
      (entry): entry is [string, string] => entry[1] !== undefined,
    ),
  );

  function param(): Readonly<Record<string, string>>;
  function param(name: string): string;
  function param(name?: string): Readonly<Record<string, string>> | string {
    if (name === undefined) {
      return paramsRecord;
    }

    return paramsRecord[name] ?? "";
  }

  return {
    req: {
      header: (name: string) => req.headers[name.toLowerCase()],
      param,
      query: (name: string) => url.searchParams.get(name) ?? undefined,
      json: async (): Promise<JsonValue> => {
        const text = await webRequest.text();

        return Schema.decodePromise(Schema.fromJsonString(Schema.Json))(text);
      },
      text: async () => webRequest.text(),
      raw: webRequest,
    },
    json: (body: JsonResponseBody, status = 200) => Response.json(body, { status }),
    text: (body: string, status = 200) => new Response(body, { status }),
  };
};

const wrapWebHandler = (handler: WebRouteHandler): EffectRouteHandler =>
  Effect.gen(function* () {
    const req = yield* HttpServerRequest.HttpServerRequest;
    const rawParams = yield* HttpRouter.params;
    const webRequest = yield* HttpServerRequest.toWeb(req).pipe(Effect.orDie);
    const ctx = buildRouteContext(req, webRequest, rawParams);

    const response = yield* Effect.promise(async () => handler(ctx));

    return HttpServerResponse.fromWeb(response);
  });

export class MessageLayerHttpApp {
  private readonly service: MessageLayer;

  private readonly routes: RegisteredRoute[] = [];

  private compiledHandler: ((request: Request) => Promise<Response>) | null = null;

  private compiledDispose: (() => Promise<void>) | null = null;

  public fetch: (request: Request, ...args: unknown[]) => Promise<Response> | Response;

  constructor(service: MessageLayer) {
    this.service = service;
    this.fetch = async (request: Request) => this.handleFetch(request);
  }

  public addEffectRoute(method: HttpMethod, path: string, handler: EffectRouteHandler): this {
    this.routes.push({ method, path: toPathInput(path), handler });
    this.invalidateCompiled();

    return this;
  }

  public get(path: string, handler: WebRouteHandler): this {
    return this.addEffectRoute("GET", path, wrapWebHandler(handler));
  }

  public post(path: string, handler: WebRouteHandler): this {
    return this.addEffectRoute("POST", path, wrapWebHandler(handler));
  }

  public put(path: string, handler: WebRouteHandler): this {
    return this.addEffectRoute("PUT", path, wrapWebHandler(handler));
  }

  public patch(path: string, handler: WebRouteHandler): this {
    return this.addEffectRoute("PATCH", path, wrapWebHandler(handler));
  }

  public delete(path: string, handler: WebRouteHandler): this {
    return this.addEffectRoute("DELETE", path, wrapWebHandler(handler));
  }

  public async request(input: string | URL | Request, init?: RequestInit): Promise<Response> {
    const req =
      input instanceof Request
        ? input
        : new Request(
            Predicate.isString(input) && input.startsWith("/")
              ? `http://localhost${input}`
              : input,
            init,
          );

    return this.fetch(req);
  }

  public toRouterLayer() {
    const entries = [...this.routes];

    return HttpRouter.use((router) =>
      Effect.forEach(
        entries,
        (entry) =>
          router.add(
            entry.method,
            entry.path,
            entry.handler.pipe(
              Effect.tapError((error) =>
                Match.value(error).pipe(
                  Match.tag("DatabaseError", (err) =>
                    Effect.logError("HTTP route failed", {
                      operation: err.operation,
                      message: err.message,
                    }),
                  ),
                  Match.tag("StorageError", (err) =>
                    Effect.logError("HTTP route failed", {
                      operation: err.operation,
                      message: err.message,
                    }),
                  ),
                  Match.tag("TransportError", (err) =>
                    Effect.logError("HTTP route failed", {
                      operation: err.operation,
                      message: err.message,
                    }),
                  ),
                  Match.orElse(() => Effect.void),
                ),
              ),
              Effect.catch((error) => mapHttpRouteError(error).pipe(Effect.succeed)),
              Effect.tapDefect((defect) => Effect.logError("Unhandled HTTP route defect", defect)),
            ),
            { uninterruptible: true },
          ),
        { concurrency: 1 },
      ),
    );
  }

  public async dispose(): Promise<void> {
    if (this.compiledDispose !== null) {
      const disposeFn = this.compiledDispose;
      this.compiledDispose = null;
      this.compiledHandler = null;
      await disposeFn();
    }
  }

  private invalidateCompiled(): void {
    if (this.compiledDispose !== null) {
      const disposeFn = this.compiledDispose;
      this.compiledDispose = null;
      this.compiledHandler = null;
      void disposeFn().catch(console.error);
    }
  }

  private ensureCompiled(): (request: Request) => Promise<Response> {
    if (this.compiledHandler !== null) {
      return this.compiledHandler;
    }

    const serviceContextLayer = Layer.effectContext(this.service.runtime.contextEffect);
    const appLayer = Layer.merge(this.toRouterLayer(), serviceContextLayer);

    const { handler, dispose } = HttpRouter.toWebHandler(appLayer, {
      disableLogger: true,
      routerConfig: {
        caseSensitive: true,
        ignoreTrailingSlash: false,
        ignoreDuplicateSlashes: false,
        useSemicolonDelimiter: false,
        decodeStaticPath: false,
      },
    });

    this.compiledHandler = handler;
    this.compiledDispose = dispose;

    return handler;
  }

  private async handleFetch(request: Request): Promise<Response> {
    const handler = this.ensureCompiled();

    return handler(request);
  }
}

const nodeRequestAbortSignals = new WeakMap<object, AbortSignal>();

export const registerNodeRequestAbortSignal = (
  source: IncomingMessage,
  signal: AbortSignal,
): void => {
  nodeRequestAbortSignals.set(source, signal);
};

export const toEffectWebHandler = (
  app: MessageLayerHttpApp,
): Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest.HttpServerRequest> =>
  Effect.interruptible(
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const context = yield* Effect.context<HttpServerRequest.HttpServerRequest>();

      const response = yield* Effect.tryPromise({
        try: async (fiberSignal) => {
          const nodeSignal = Predicate.isObject(request.source)
            ? nodeRequestAbortSignals.get(request.source)
            : undefined;

          const signal =
            nodeSignal === undefined ? fiberSignal : AbortSignal.any([fiberSignal, nodeSignal]);

          const webReqResult = HttpServerRequest.toWebResult(request, {
            signal,
            context,
          });

          if (Result.isFailure(webReqResult)) {
            throw webReqResult.failure;
          }

          return app.fetch(webReqResult.success);
        },
        catch: (cause) =>
          TransportError.make({
            operation: "http.to_effect_web_handler",
            message: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });

      return HttpServerResponse.fromWeb(response);
    }),
  ).pipe(Effect.orDie);
