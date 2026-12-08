import { createDurableStreams } from "@neon/durable-streams";
import type {
  AuthorizationContext,
  DurableStreamsServer,
  LiveOptions,
  MaintenanceOptions,
  MaintenanceResult,
  Principal as DurableStreamPrincipal,
  ServerOptions,
  StorageOptions,
} from "@neon/durable-streams";
import { migrate } from "@neon/durable-streams/migrations";
import { Effect } from "effect";
import type { Tracer } from "effect";
import type { Pool } from "pg";
import { NotFoundError, PermissionError } from "../../core/errors.js";
import type { MessageLayer } from "../../core/facade.js";
import type { Principal } from "../../core/schemas.js";
import type { EventBus } from "../../event-bus.js";
import { parsePrincipalHeader } from "../../http/helpers.js";
import {
  DurableStreamTransportError,
  formatErrorDetail,
  toTransportErrorMessage,
} from "./errors.js";
import { INTERNAL_MIRROR_SUBJECT, createStreamMirrorer } from "./mirror.js";
import { normalizeBasePath, parseDurableStreamPath } from "./protocol.js";

const DEFAULT_MAX_LIVE_SESSION_MS = 30_000;
const DEFAULT_CLOSE_DEADLINE_MS = 4000;
const MAX_CLOSE_DEADLINE_MS = 300_000;

export type NeonDurableStreamsMigrationOptions = {
  readonly schema?: string;
  readonly storageIdentity?: string;
  readonly environmentId?: string;
};

export type AuthenticatedStreamPrincipal = {
  readonly principal: Principal;
  readonly expiresAt?: number;
};

export type AuthenticatePrincipalResult = Principal | AuthenticatedStreamPrincipal | null;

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
  readonly maxLiveSessionMs?: number;
  readonly authenticatePrincipal?: (
    request: Request,
  ) => AuthenticatePrincipalResult | Promise<AuthenticatePrincipalResult>;
  readonly logger?: (message: string) => void;
  readonly onError?: ServerOptions["onError"];
  readonly tracer?: Tracer.Tracer;
};

export type NeonDurableStreamsHealth = {
  readonly ready: boolean;
  readonly mode: "hot-log" | "tiered";
  readonly features: readonly string[];
};

export type NeonDurableStreamsTransport = {
  readonly basePath: string;
  readonly fetch: (request: Request) => Promise<Response>;
  readonly flush: () => Promise<void>;
  readonly maintain: (options?: MaintenanceOptions) => Promise<MaintenanceResult>;
  readonly inspectHealth: () => Promise<NeonDurableStreamsHealth>;
  readonly close: (options?: { readonly deadlineMs?: number }) => Promise<void>;
};

const isWriteOperation = (operation: AuthorizationContext["operation"]): boolean =>
  operation === "create" || operation === "append" || operation === "delete";

const isReadOperation = (operation: AuthorizationContext["operation"]): boolean =>
  operation === "read" || operation === "head";

const normalizeAuthResult = (
  result: AuthenticatePrincipalResult,
): AuthenticatedStreamPrincipal | null => {
  if (result === null) {
    return null;
  }

  return "principal" in result ? result : { principal: result };
};

const computeSessionExpiry = (maxLiveSessionMs: number, tokenExpiresAt?: number): number => {
  const cappedWindow = Date.now() + maxLiveSessionMs;

  if (tokenExpiresAt === undefined) {
    return cappedWindow;
  }

  return Math.min(cappedWindow, tokenExpiresAt);
};

const createAuthHooks = (
  options: NeonDurableStreamsTransportOptions,
  internalRequests: WeakMap<Request, string>,
  maxLiveSessionMs: number,
) => {
  const resolvedPrincipals = new WeakMap<Request, Principal>();

  const resolveExternalPrincipal = async (
    request: Request,
  ): Promise<AuthenticatedStreamPrincipal | null> => {
    if (options.authenticatePrincipal !== undefined) {
      return normalizeAuthResult(await options.authenticatePrincipal(request));
    }

    const parsed = parsePrincipalHeader(request.headers.get("x-principal") ?? undefined);

    return parsed === null ? null : { principal: parsed };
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

      const authResult = await resolveExternalPrincipal(request);

      if (authResult === null) {
        return null;
      }

      resolvedPrincipals.set(request, authResult.principal);

      return {
        tenantId: authResult.principal.orgId,
        subject: authResult.principal.actorId,
        expiresAt: computeSessionExpiry(maxLiveSessionMs, authResult.expiresAt),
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

      if (!isReadOperation(context.operation)) {
        return false;
      }

      try {
        await options.service.assertCanReadStream(principal, parsed.streamId);

        return true;
      } catch (error) {
        if (error instanceof PermissionError || error instanceof NotFoundError) {
          return false;
        }

        throw error;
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
  }).pipe(
    Effect.withSpan("neon_durable_streams.migrate", {
      attributes: {
        schema: options?.schema ?? "durable_streams",
        environmentId: options?.environmentId ?? "default",
      },
    }),
  );

export const createNeonDurableStreamsTransport = (
  options: NeonDurableStreamsTransportOptions,
): NeonDurableStreamsTransport => {
  const basePath = normalizeBasePath(options.basePath);
  const rawMaxLiveMs = options.maxLiveSessionMs ?? DEFAULT_MAX_LIVE_SESSION_MS;

  if (!Number.isFinite(rawMaxLiveMs) || rawMaxLiveMs < 1) {
    throw new Error("neon-durable-streams maxLiveSessionMs must be a positive finite number");
  }

  const internalRequests = new WeakMap<Request, string>();

  const logger = options.logger ?? console.error;

  const defaultOnError: ServerOptions["onError"] = (error) => {
    logger(`[neon-durable-streams] ${formatErrorDetail(error)}`);
  };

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
    onError: options.onError ?? defaultOnError,
    auth: createAuthHooks(options, internalRequests, rawMaxLiveMs),
  });

  const mirrorer = createStreamMirrorer({
    server,
    internalRequests,
    basePath,
    tracer: options.tracer,
    onFailure: (error) => {
      if (options.onError !== undefined) {
        options.onError(error);

        return;
      }

      logger(formatErrorDetail(error));
    },
  });

  const unsubscribe =
    options.bus === undefined
      ? null
      : options.bus.subscribe(async (event) => mirrorer.enqueueMirror(event));

  let closePromise: Promise<void> | null = null;

  return {
    basePath,
    fetch: async (request: Request) => server.fetch(request),
    flush: async () => {
      await mirrorer.flush();
    },
    maintain: async (maintainOptions?: MaintenanceOptions) => server.maintain(maintainOptions),
    inspectHealth: async () => server.inspectHealth(),
    close: async (closeOptions?: { readonly deadlineMs?: number }) => {
      const deadlineMs = closeOptions?.deadlineMs ?? DEFAULT_CLOSE_DEADLINE_MS;

      if (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > MAX_CLOSE_DEADLINE_MS) {
        throw new RangeError(
          `neon-durable-streams close deadlineMs must be an integer between 0 and ${MAX_CLOSE_DEADLINE_MS}`,
        );
      }

      if (closePromise !== null) {
        return closePromise;
      }

      const runClose = async (): Promise<void> => {
        unsubscribe?.();

        const startedAt = Date.now();

        try {
          await mirrorer.flush(deadlineMs);
        } finally {
          const remainingMs = Math.max(0, deadlineMs - (Date.now() - startedAt));

          try {
            await server.close({ deadlineMs: remainingMs });
          } finally {
            await mirrorer.dispose();
          }
        }
      };

      closePromise = runClose();

      return closePromise;
    },
  };
};
