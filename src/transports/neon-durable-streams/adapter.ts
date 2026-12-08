import { createDurableStreams } from "@neon/durable-streams";
import type {
  AuthorizationContext,
  DurableStreamsServer,
  LiveOptions,
  MaintenanceOptions,
  MaintenanceResult,
  Principal as DurableStreamPrincipal,
  ServerEvent,
  ServerOptions,
  StorageOptions,
  SubscriptionOptions,
} from "@neon/durable-streams";
import { migrate } from "@neon/durable-streams/migrations";
import { Context, Effect, Layer } from "effect";
import type { Pool } from "pg";
import type { MessageLayer } from "../../core/facade.js";
import type { Principal } from "../../core/schemas.js";
import type { DomainEvent } from "../../core/types.js";
import type { EventBus } from "../../event-bus.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import { DurableStreamTransportError, toTransportErrorMessage } from "./errors.js";
import { INTERNAL_MIRROR_SUBJECT, createStreamMirrorer } from "./mirror.js";
import { normalizeBasePath, parseDurableStreamPath } from "./protocol.js";

export type NeonDurableStreamsMigrationOptions = {
  readonly schema?: string;
  readonly storageIdentity?: string;
  readonly environmentId?: string;
  readonly maxLiveReaders?: number;
};

export type NeonDurableStreamsTransportOptions = {
  readonly pool: Pool;
  readonly service: MessageLayer;
  readonly bus?: EventBus;
  readonly schema?: string;
  readonly environmentId?: string;
  readonly basePath?: string;
  readonly publicBaseUrl?: string;
  readonly allowedOrigins?: readonly string[];
  readonly storage?: StorageOptions;
  readonly live?: LiveOptions;
  readonly subscriptions?: SubscriptionOptions;
  readonly allowExternalWrites?: boolean;
  readonly mirrorEvents?: boolean;
  readonly authenticatePrincipal?: (
    request: Request,
  ) => Principal | null | Promise<Principal | null>;
  readonly logger?: (message: string) => void;
  readonly onEvent?: (event: ServerEvent) => void;
  readonly onError?: ServerOptions["onError"];
};

export type NeonDurableStreamsHealth = {
  readonly ready: boolean;
  readonly mode: "hot-log" | "tiered";
  readonly features: readonly string[];
};

export type NeonDurableStreamsTransport = {
  readonly basePath: string;
  readonly fetch: (request: Request) => Promise<Response>;
  readonly mirrorEvent: (event: DomainEvent) => Promise<void>;
  readonly flush: () => Promise<void>;
  readonly maintain: (options?: MaintenanceOptions) => Promise<MaintenanceResult>;
  readonly inspectHealth: () => Promise<NeonDurableStreamsHealth>;
  readonly close: (options?: { readonly deadlineMs?: number }) => Promise<void>;
};

export class NeonDurableStreamsConfigService extends Context.Service<
  NeonDurableStreamsConfigService,
  NeonDurableStreamsTransportOptions
>()("message-layer/transports/neon-durable-streams/adapter/NeonDurableStreamsConfigService") {}

const isWriteOperation = (operation: AuthorizationContext["operation"]): boolean =>
  operation === "create" || operation === "append" || operation === "delete";

const createAuthHooks = (
  options: NeonDurableStreamsTransportOptions,
  internalRequests: WeakMap<Request, string>,
) => {
  const allowExternalWrites = options.allowExternalWrites ?? false;
  const resolvedPrincipals = new WeakMap<Request, Principal>();

  const resolveExternalPrincipal = async (request: Request): Promise<Principal | null> => {
    if (options.authenticatePrincipal !== undefined) {
      return options.authenticatePrincipal(request);
    }

    return parsePrincipalHeader(request.headers.get("x-principal") ?? undefined);
  };

  return {
    authenticate: async (request: Request): Promise<DurableStreamPrincipal | null> => {
      const internalOrg = internalRequests.get(request);

      if (internalOrg !== undefined) {
        return {
          tenantId: internalOrg,
          subject: INTERNAL_MIRROR_SUBJECT,
        };
      }

      const principal = await resolveExternalPrincipal(request);

      if (principal === null) {
        return null;
      }

      resolvedPrincipals.set(request, principal);

      return {
        tenantId: principal.orgId,
        subject: principal.actorId,
      };
    },
    authorize: async (context: AuthorizationContext): Promise<boolean> => {
      const parsed = parseDurableStreamPath(context.path);

      if (parsed === null) {
        return false;
      }

      const principal = resolvedPrincipals.get(context.request);

      if (principal === undefined) {
        return (
          context.principal.subject === INTERNAL_MIRROR_SUBJECT &&
          isWriteOperation(context.operation)
        );
      }

      if (isWriteOperation(context.operation) && !allowExternalWrites) {
        return false;
      }

      try {
        await options.service.assertCanReadStream(principal, parsed.streamId);

        return true;
      } catch {
        return false;
      }
    },
  };
};

export const migrateNeonDurableStreams = (
  pool: Pool,
  options?: NeonDurableStreamsMigrationOptions,
): Effect.Effect<readonly string[], DurableStreamTransportError> =>
  Effect.tryPromise({
    try: async () => migrate(pool, options),
    catch: (cause) =>
      DurableStreamTransportError.make({
        operation: "migrate",
        message: toTransportErrorMessage(cause),
        cause,
      }),
  });

export const createNeonDurableStreamsTransport = (
  options: NeonDurableStreamsTransportOptions,
): NeonDurableStreamsTransport => {
  const basePath = normalizeBasePath(options.basePath);
  const internalRequests = new WeakMap<Request, string>();

  const server: DurableStreamsServer = createDurableStreams({
    postgres: {
      pool: options.pool,
      schema: options.schema,
      environmentId: options.environmentId,
    },
    basePath,
    publicBaseUrl: options.publicBaseUrl,
    allowedOrigins: options.allowedOrigins,
    storage: options.storage,
    live: options.live,
    subscriptions: options.subscriptions,
    onEvent: options.onEvent,
    onError: options.onError,
    auth: createAuthHooks(options, internalRequests),
  });

  const mirrorer = createStreamMirrorer({
    server,
    internalRequests,
    basePath,
    logger: options.logger,
  });

  const unsubscribe =
    options.bus !== undefined && (options.mirrorEvents ?? true)
      ? options.bus.subscribe(async (event) => mirrorer.enqueueMirror(event))
      : null;

  return {
    basePath,
    fetch: async (request: Request) => server.fetch(request),
    mirrorEvent: mirrorer.enqueueMirror,
    flush: mirrorer.flush,
    maintain: async (maintainOptions?: MaintenanceOptions) => server.maintain(maintainOptions),
    inspectHealth: async () => server.inspectHealth(),
    close: async (closeOptions?: { readonly deadlineMs?: number }) => {
      if (mirrorer.markClosed()) {
        return;
      }

      unsubscribe?.();
      await mirrorer.flush();
      await server.close(closeOptions);
    },
  };
};

export const createNeonDurableStreamsTransportEffect = (
  options: NeonDurableStreamsTransportOptions,
): Effect.Effect<NeonDurableStreamsTransport, DurableStreamTransportError> =>
  Effect.try({
    try: () => createNeonDurableStreamsTransport(options),
    catch: (cause) =>
      DurableStreamTransportError.make({
        operation: "createTransport",
        message: toTransportErrorMessage(cause),
        cause,
      }),
  });

export class NeonDurableStreamsTransportService extends Context.Service<
  NeonDurableStreamsTransportService,
  NeonDurableStreamsTransport
>()("message-layer/transports/neon-durable-streams/adapter/NeonDurableStreamsTransportService") {
  static readonly make = Effect.gen(function* () {
    const options = yield* NeonDurableStreamsConfigService;

    return yield* Effect.acquireRelease(
      createNeonDurableStreamsTransportEffect(options),
      (transport) => Effect.promise(async () => transport.close()),
    );
  });

  static readonly layer = Layer.effect(this, this.make);
}

export const NeonDurableStreamsTransportLive = (
  options: NeonDurableStreamsTransportOptions,
): Layer.Layer<NeonDurableStreamsTransportService, DurableStreamTransportError> =>
  NeonDurableStreamsTransportService.layer.pipe(
    Layer.provide(Layer.succeed(NeonDurableStreamsConfigService, options)),
  );
