import { Layer } from "effect";
import type { SqlDatabase } from "../db.js";
import { ArtifactService } from "./artifacts.js";
import { AuditService } from "./audit.js";
import { ChannelService } from "./channels.js";
import { ClientService } from "./clients.js";
import { RuntimeClockId } from "./clock-id.js";
import { CommandService } from "./commands.js";
import { DatabaseService } from "./db.js";
import { EventBusService, EventEmitterService } from "./events.js";
import { GrantService } from "./grants.js";
import { MessageService } from "./messages.js";
import { OrgService } from "./orgs.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService } from "./privacy.js";
import { BlobStorageService } from "./storage.js";
import type { MessageLayerOptions } from "./types.js";

export type MessageLayerServices =
  | DatabaseService
  | RuntimeClockId
  | EventBusService
  | EventEmitterService
  | BlobStorageService
  | PrivacyService
  | AuditService
  | GrantService
  | PermissionRequestService
  | OrgService
  | ChannelService
  | CommandService
  | MessageService
  | ArtifactService
  | ClientService;

export const buildMessageLayerLive = (
  db: SqlDatabase,
  options: MessageLayerOptions = {},
): Layer.Layer<MessageLayerServices> => {
  const tier0 = Layer.mergeAll(
    DatabaseService.layer(db),
    RuntimeClockId.layer({ now: options.now, id: options.id }),
    EventBusService.layer(options.bus),
    BlobStorageService.layer({
      adapter: options.storage,
      maxArtifactBytes: options.maxArtifactBytes,
    }),
  );

  const tier1 = Layer.mergeAll(
    EventEmitterService.layer,
    PrivacyService.layer,
    AuditService.layer,
  ).pipe(Layer.provideMerge(tier0));

  const tier2 = GrantService.layer.pipe(Layer.provideMerge(tier1));

  const tier2b = PermissionRequestService.layer.pipe(Layer.provideMerge(tier2));

  return Layer.mergeAll(
    OrgService.layer,
    ChannelService.layer,
    CommandService.layer,
    MessageService.layer,
    ArtifactService.layer,
    ClientService.layer,
  ).pipe(Layer.provideMerge(tier2b));
};
