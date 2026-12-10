import { Context, Layer } from "effect";
import { McpProtocol, McpServer } from "effect/ai";
import { HttpRouter } from "effect/http";
import type { MessageLayer } from "../core/facade.js";
import type { Principal } from "../core/schemas.js";
import { MessageLayerMcpHandlersLayer } from "./handlers.js";
import { CurrentPrincipal } from "./principal.js";
import { MessageLayerMcpToolkit } from "./tools.js";

const DEFAULT_MCP_PROTOCOLS = [
  McpProtocol.v2026_07_28,
  McpProtocol.v2025_11_25,
  McpProtocol.v2025_06_18,
  McpProtocol.v2025_03_26,
] as const;

export type MessageLayerMcpOptions = {
  readonly path?: HttpRouter.PathInput;
  readonly name?: string;
  readonly version?: string;
  readonly instructions?: string;
  readonly allowedOrigins?: readonly string[];
  readonly requestScoped?: boolean;
  readonly wwwAuthenticate?: string;
  readonly resolvePrincipal: (request: Request) => Promise<Principal | null> | Principal | null;
};

export type MessageLayerMcpHandler = {
  readonly path: HttpRouter.PathInput;
  readonly fetch: (request: Request) => Promise<Response>;
  readonly dispose: () => Promise<void>;
};

const unauthorizedResponse = (wwwAuthenticate: string | undefined): Response => {
  const headers = new Headers();

  if (wwwAuthenticate !== undefined && wwwAuthenticate.length > 0) {
    headers.set("www-authenticate", wwwAuthenticate);
  }

  return Response.json(
    {
      error: {
        code: "unauthorized",
        message: "authentication required",
      },
    },
    { status: 401, headers },
  );
};

const buildServerLayer = (
  service: MessageLayer,
  options: MessageLayerMcpOptions,
  path: HttpRouter.PathInput,
) => {
  const serviceContextLayer = Layer.effectContext(service.runtime.contextEffect);

  const registrations = McpServer.toolkit(MessageLayerMcpToolkit).pipe(
    Layer.provide(MessageLayerMcpHandlersLayer),
    Layer.provide(serviceContextLayer),
  );

  const common = {
    name: options.name ?? "message-layer",
    version: options.version ?? "0.1.0",
    instructions: options.instructions,
    path,
    allowedOrigins: options.allowedOrigins,
    registrations,
  };

  if (options.requestScoped === true) {
    return McpServer.layerHttpRequestScoped({
      ...common,
      protocols: [McpProtocol.v2026_07_28],
    });
  }

  return McpServer.layerHttp({
    ...common,
    protocols: DEFAULT_MCP_PROTOCOLS,
  });
};

export const createMessageLayerMcpHandler = (
  service: MessageLayer,
  options: MessageLayerMcpOptions,
): MessageLayerMcpHandler => {
  const path = options.path ?? "/mcp";
  const serverLayer = buildServerLayer(service, options, path);

  const { handler, dispose } = HttpRouter.toWebHandler(serverLayer, {
    disableLogger: true,
  });

  const fetch = async (request: Request): Promise<Response> => {
    const principal = await options.resolvePrincipal(request);

    if (principal === null) {
      return unauthorizedResponse(options.wwwAuthenticate);
    }

    return handler(request, Context.make(CurrentPrincipal, principal));
  };

  return {
    path,
    fetch,
    dispose,
  };
};
