import {
  DeleteObjectCommand,
  GetObjectCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import type { S3ClientConfig } from "@aws-sdk/client-s3";
import { Predicate } from "effect";
import type { StorageAdapter, StorageConfig, StoredObject } from "../storage.js";

export type S3StorageOptions = {
  readonly bucket: string;
  readonly region?: string;
  readonly endpoint?: string;
  readonly forcePathStyle?: boolean;
  readonly credentials?: {
    readonly accessKeyId: string;
    readonly secretAccessKey: string;
    readonly sessionToken?: string;
  };
  readonly maxBytes?: number;
};

export class S3StorageAdapter implements StorageAdapter {
  readonly kind = "s3" as const;
  private readonly client: S3Client;
  private readonly bucket: string;

  constructor(opts: S3StorageOptions) {
    this.bucket = opts.bucket;

    const clientCfg: S3ClientConfig = {
      region: opts.region ?? "us-east-1",
    };

    if (opts.endpoint !== undefined && opts.endpoint.length > 0) {
      clientCfg.endpoint = opts.endpoint;
      // Custom S3-compatible endpoints (MinIO, R2, Tigris) typically require path-style addressing.
      clientCfg.forcePathStyle = opts.forcePathStyle ?? true;
    } else if (opts.forcePathStyle !== undefined) {
      clientCfg.forcePathStyle = opts.forcePathStyle;
    }

    // Omit credentials to fall back to the default AWS SDK credential chain (env/IAM/instance profile).
    if (opts.credentials !== undefined) {
      clientCfg.credentials = opts.credentials;
    }

    this.client = new S3Client(clientCfg);
  }

  async put(key: string, content: Buffer, opts: { readonly contentType: string }): Promise<void> {
    await this.client.send(
      new PutObjectCommand({
        Bucket: this.bucket,
        Key: key,
        Body: content,
        ContentType: opts.contentType,
        ContentLength: content.byteLength,
      }),
    );
  }

  async get(key: string): Promise<StoredObject | null> {
    try {
      const res = await this.client.send(
        new GetObjectCommand({ Bucket: this.bucket, Key: key }),
      );

      if (res.Body === undefined) {
        return null;
      }

      const bytes = await res.Body.transformToByteArray();
      const content = Buffer.from(bytes);

      return {
        content,
        contentType: res.ContentType ?? "application/octet-stream",
        size: content.byteLength,
      };
    } catch (error) {
      if (
        Predicate.isObject(error) &&
        (("name" in error && error.name === "NoSuchKey") ||
          ("Code" in error && error.Code === "NoSuchKey"))
      ) {
        return null;
      }

      throw error;
    }
  }

  async delete(key: string): Promise<void> {
    await this.client.send(new DeleteObjectCommand({ Bucket: this.bucket, Key: key }));
  }
}

export type S3StorageConfig = StorageConfig & {
  readonly kind: "s3";
  readonly s3Options: S3StorageOptions;
};

export const s3 = (opts: S3StorageOptions): S3StorageConfig => ({
  kind: "s3",
  maxBytes: opts.maxBytes,
  s3Options: opts,
});
