import type { MessageLayerService } from "./service.js";
import { MessageLayerHttpApp } from "./http/app.js";
import { registerChannelRoutes } from "./http/routes-channels.js";
import { registerGrantRoutes } from "./http/routes-grants.js";
import { registerMessageRoutes } from "./http/routes-messages.js";
import { registerOrgRoutes } from "./http/routes-orgs.js";
import { registerResourceRoutes } from "./http/routes-resources.js";

export {
  MessageLayerHttpApp,
  registerNodeRequestAbortSignal,
  toEffectWebHandler,
} from "./http/app.js";

export type {
  EffectRouteHandler,
  HttpMethod,
  HttpRouteContext,
  HttpRouteRequest,
  WebRouteHandler,
} from "./http/app.js";

export const createApp = (service: MessageLayerService): MessageLayerHttpApp => {
  const app = new MessageLayerHttpApp(service);

  registerOrgRoutes(app);
  registerChannelRoutes(app);
  registerMessageRoutes(app);
  registerGrantRoutes(app);
  registerResourceRoutes(app);

  return app;
};
