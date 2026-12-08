import type { EventBus } from "../event-bus.js";
import type { ServerPlugin } from "../plugins.js";
import type { MessageLayerService } from "../service.js";
import { attachWebSocketServer } from "../ws.js";
import type { WebSocketServerHandle } from "../ws.js";

export type WebSocketPluginOptions = {
  /** WebSocket endpoint path. Defaults to `"/v1/ws"`. */
  readonly path?: string;
};

export const websocketPlugin = (options: WebSocketPluginOptions = {}): ServerPlugin => {
  let handle: WebSocketServerHandle | null = null;
  let capturedService: MessageLayerService | null = null;
  let capturedBus: EventBus | null = null;

  return {
    name: "websocket",

    setup: (ctx) => {
      capturedService = ctx.service;
      capturedBus = ctx.bus;
    },

    onServerBound: (server) => {
      if (capturedService === null || capturedBus === null) {
        throw new Error("websocket plugin: setup was not called before onServerBound");
      }

      handle = attachWebSocketServer(server, capturedService, capturedBus, {
        path: options.path,
      });
    },

    dispose: async () => {
      await handle?.close();
      handle = null;
    },
  };
};
