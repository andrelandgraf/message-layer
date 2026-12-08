import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { Predicate, Result, Schema } from "effect";
import type { S3StorageOptions } from "./storage/s3.js";

export type StorageKind = "memory" | "local-fs" | "s3";

export type StoredObject = {
  readonly content: Buffer;
  readonly contentType: string;
  readonly size: number;
};

export type StorageAdapter = {
  readonly kind: StorageKind;
  readonly put: (key: string, content: Buffer, opts: { readonly contentType: string }) => Promise<void>;
  readonly get: (key: string) => Promise<StoredObject | null>;
  readonly delete: (key: string) => Promise<void>;
};

const SidecarMetaSchema = Schema.Struct({
  contentType: Schema.String,
  size: Schema.optional(Schema.Finite),
});

export class InMemoryStorageAdapter implements StorageAdapter {
  readonly kind: StorageKind = "memory";
  private readonly blobs = new Map<string, StoredObject>();

  async put(key: string, content: Buffer, opts: { readonly contentType: string }): Promise<void> {
    this.blobs.set(key, {
      content: Buffer.from(content),
      contentType: opts.contentType,
      size: content.byteLength,
    });
  }

  async get(key: string): Promise<StoredObject | null> {
    const hit = this.blobs.get(key);

    if (hit === undefined) {
      return null;
    }

    return { content: Buffer.from(hit.content), contentType: hit.contentType, size: hit.size };
  }

  async delete(key: string): Promise<void> {
    this.blobs.delete(key);
  }
}

export class LocalFileSystemStorageAdapter implements StorageAdapter {
  readonly kind: StorageKind = "local-fs";
  private readonly basePath: string;

  constructor(basePath: string) {
    this.basePath = resolve(basePath);
  }

  private safePath(key: string): string {
    if (key.length === 0 || key.includes("..") || key.startsWith("/") || key.startsWith("\\")) {
      throw new Error(`invalid storage key: ${key}`);
    }

    const full = resolve(this.basePath, key);

    if (!full.startsWith(`${this.basePath}/`) && full !== this.basePath) {
      throw new Error(`invalid storage key (escape attempt): ${key}`);
    }

    return full;
  }

  async put(key: string, content: Buffer, opts: { readonly contentType: string }): Promise<void> {
    const path = this.safePath(key);

    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, content);
    await writeFile(
      `${path}.meta.json`,
      JSON.stringify({ contentType: opts.contentType, size: content.byteLength }),
    );
  }

  async get(key: string): Promise<StoredObject | null> {
    const path = this.safePath(key);

    try {
      const [content, metaRaw] = await Promise.all([
        readFile(path),
        readFile(`${path}.meta.json`, "utf8"),
      ]);

      const decoded = Schema.decodeResult(Schema.fromJsonString(SidecarMetaSchema))(metaRaw);

      if (Result.isFailure(decoded)) {
        throw new Error(`corrupt storage metadata for key ${key}`);
      }

      const meta = decoded.success;

      return { content, contentType: meta.contentType, size: meta.size ?? content.byteLength };
    } catch (error) {
      if (Predicate.isObject(error) && "code" in error && error.code === "ENOENT") {
        return null;
      }

      throw error;
    }
  }

  async delete(key: string): Promise<void> {
    const path = this.safePath(key);

    await Promise.all([rm(path, { force: true }), rm(`${path}.meta.json`, { force: true })]);
  }
}

export type StorageConfig = {
  readonly kind: StorageKind;
  readonly basePath?: string;
  readonly s3Options?: S3StorageOptions;
  readonly maxBytes?: number;
};

export const DEFAULT_ARTIFACT_MAX_BYTES = 10 * 1024 * 1024;

export const createStorageAdapter = (config: StorageConfig): StorageAdapter => {
  if (config.kind === "memory") {
    return new InMemoryStorageAdapter();
  }

  if (config.kind === "local-fs") {
    if (config.basePath === undefined || config.basePath.length === 0) {
      throw new Error("artifacts.basePath is required for local-fs");
    }

    return new LocalFileSystemStorageAdapter(config.basePath);
  }

  if (config.kind === "s3") {
    // Loaded dynamically in startServer() so @aws-sdk/client-s3 stays off the cold path when unused.
    throw new Error(
      "S3 storage must be configured via startServer() or createS3StorageAdapter(). " +
        "Import S3StorageAdapter from 'message-layer/storage/s3'.",
    );
  }

  throw new Error(`unsupported storage kind: ${String(config.kind)}`);
};

/**
 * Partition object keys by orgId and a 2-char shard prefix so org data remains isolated
 * and object listings do not concentrate in a single prefix.
 */
export const deriveStorageKey = (orgId: string, artifactId: string): string =>
  `${orgId}/${artifactId.slice(0, 2)}/${artifactId}`;
