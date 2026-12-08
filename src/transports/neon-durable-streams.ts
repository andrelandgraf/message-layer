export { DurableStreamTransportError } from "./neon-durable-streams/errors.js";

export {
  DEFAULT_NEON_DURABLE_STREAMS_BASE_PATH,
  DomainEventFrameArraySchema,
  DomainEventFrameSchema,
  STREAM_PATH_PREFIX,
  decodeDomainEventFrames,
  isValidStreamId,
  matchesBasePath,
  normalizeBasePath,
  parseDurableStreamPath,
  resolveMirrorAction,
  toDurableStreamPath,
  type MirrorAction,
} from "./neon-durable-streams/protocol.js";

export {
  createNeonDurableStreamsClient,
  type DurableStreamAppendResult,
  type DurableStreamHeadResult,
  type DurableStreamProducer,
  type DurableStreamReadResult,
  type NeonDurableStreamsClient,
  type NeonDurableStreamsClientOptions,
} from "./neon-durable-streams/client.js";

export {
  NeonDurableStreamsConfigService,
  NeonDurableStreamsTransportLive,
  NeonDurableStreamsTransportService,
  createNeonDurableStreamsTransport,
  createNeonDurableStreamsTransportEffect,
  migrateNeonDurableStreams,
  type NeonDurableStreamsHealth,
  type NeonDurableStreamsMigrationOptions,
  type NeonDurableStreamsTransport,
  type NeonDurableStreamsTransportOptions,
} from "./neon-durable-streams/adapter.js";
