export type ObjectStorageEnvConfig = {
  readonly endpoint: string;
  readonly region: string;
  readonly artifactsBucket: string;
  readonly streamsBucket: string;
  readonly accessKeyId?: string;
  readonly secretAccessKey?: string;
};

export type DurableStreamsEnvConfig = {
  readonly schema: string;
  readonly environmentId?: string;
  readonly objectStorage?: ObjectStorageEnvConfig;
};

const readNonEmpty = (env: NodeJS.ProcessEnv, key: string): string | undefined => {
  const value = env[key]?.trim();

  return value !== undefined && value.length > 0 ? value : undefined;
};

export const readDurableStreamsEnv = (
  env: NodeJS.ProcessEnv = process.env,
): DurableStreamsEnvConfig => {
  const endpoint = readNonEmpty(env, "AWS_ENDPOINT_URL_S3");
  const region = readNonEmpty(env, "AWS_REGION") ?? "us-east-2";
  const artifactsBucket = readNonEmpty(env, "ARTIFACTS_BUCKET") ?? "artifacts";
  const streamsBucket = readNonEmpty(env, "DS_BUCKET") ?? "streams";

  return {
    schema: readNonEmpty(env, "DS_SCHEMA") ?? "durable_streams",
    environmentId: readNonEmpty(env, "DS_ENVIRONMENT_ID"),
    objectStorage:
      endpoint === undefined
        ? undefined
        : {
            endpoint,
            region,
            artifactsBucket,
            streamsBucket,
            accessKeyId: readNonEmpty(env, "AWS_ACCESS_KEY_ID"),
            secretAccessKey: readNonEmpty(env, "AWS_SECRET_ACCESS_KEY"),
          },
  };
};
