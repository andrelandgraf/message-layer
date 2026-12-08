import { Context, Effect, Layer } from "effect";
import { DEFAULT_ARTIFACT_MAX_BYTES, InMemoryStorageAdapter } from "../storage.js";
import type { StorageAdapter, StoredObject } from "../storage.js";
import { StorageError } from "./errors.js";

export type BlobStorageOptions = {
  readonly adapter?: StorageAdapter;
  readonly maxArtifactBytes?: number;
};

type PutBlobInput = {
  readonly key: string;
  readonly content: Buffer;
  readonly contentType: string;
};

type KeyInput = {
  readonly key: string;
};

export type BlobStorageApi = {
  readonly raw: StorageAdapter;
  readonly kind: StorageAdapter["kind"];
  readonly maxArtifactBytes: number;
  readonly put: (input: PutBlobInput) => Effect.Effect<void, StorageError>;
  readonly get: (input: KeyInput) => Effect.Effect<StoredObject | null, StorageError>;
  readonly delete: (input: KeyInput) => Effect.Effect<void, StorageError>;
};

export class BlobStorageService extends Context.Service<BlobStorageService, BlobStorageApi>()(
  "message-layer/core/storage/BlobStorageService",
) {
  static readonly make = (options: BlobStorageOptions = {}) =>
    Effect.sync(() => {
      const adapter = options.adapter ?? new InMemoryStorageAdapter();
      const maxArtifactBytes = options.maxArtifactBytes ?? DEFAULT_ARTIFACT_MAX_BYTES;

      return {
        raw: adapter,
        kind: adapter.kind,
        maxArtifactBytes,
        put: ({ key, content, contentType }: PutBlobInput) =>
          Effect.tryPromise({
            try: async () => adapter.put(key, content, { contentType }),
          catch: (cause) =>
            StorageError.make({
              operation: "storage.put",
              key,
              message: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(Effect.withSpan("storage.put", { attributes: { key } })),
      get: ({ key }: KeyInput) =>
        Effect.tryPromise({
          try: async () => adapter.get(key),
          catch: (cause) =>
            StorageError.make({
              operation: "storage.get",
              key,
              message: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(Effect.withSpan("storage.get", { attributes: { key } })),
      delete: ({ key }: KeyInput) =>
        Effect.tryPromise({
          try: async () => adapter.delete(key),
          catch: (cause) =>
            StorageError.make({
              operation: "storage.delete",
              key,
              message: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
          }).pipe(Effect.withSpan("storage.delete", { attributes: { key } })),
      };
    });

  static readonly layer = (options: BlobStorageOptions = {}): Layer.Layer<BlobStorageService> =>
    Layer.effect(this, this.make(options));
}
