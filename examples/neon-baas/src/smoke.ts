import { generateKeyPairSync, randomBytes, sign } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect } from "effect";
import { createNeonDurableStreamsClient } from "message-layer/transports/neon-durable-streams";
import { Pool } from "pg";
import { createNeonBaasApp } from "./app.js";
import type { NeonBaasApp } from "./app.js";

const signEd25519Jwt = (
  privateKey: ReturnType<typeof generateKeyPairSync>["privateKey"],
  kid: string,
  payload: Record<string, unknown>,
): string => {
  const headerB64 = Buffer.from(JSON.stringify({ alg: "EdDSA", kid, typ: "JWT" })).toString(
    "base64url",
  );
  const payloadB64 = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const sigB64 = sign(null, Buffer.from(`${headerB64}.${payloadB64}`), privateKey).toString(
    "base64url",
  );

  return `${headerB64}.${payloadB64}.${sigB64}`;
};

const assertOkJson = async (step: string, response: Response): Promise<unknown> => {
  const text = await response.text();

  if (!response.ok) {
    throw new Error(`${step} failed (${response.status}): ${text}`);
  }

  return JSON.parse(text);
};

const main = async (): Promise<void> => {
  const connectionString = process.env.DATABASE_URL?.trim();

  if (connectionString === undefined || connectionString.length === 0) {
    throw new Error("Set DATABASE_URL to run the Neon BaaS smoke script");
  }

  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const publicJwk = { ...publicKey.export({ format: "jwk" }), kid: "smoke-key-1", alg: "EdDSA" };
  const baseUrl = "https://smoke.neonauth.local/neondb/auth";
  const issuer = new URL(baseUrl).origin;
  const cronSecret = randomBytes(16).toString("hex");
  const realtimeSecret = `nrt_live_1${randomBytes(32).toString("base64url")}`;
  const smokeSchema = `ds_smoke_${randomBytes(4).toString("hex")}`;
  const artifactsDir = mkdtempSync(join(tmpdir(), "ml-neon-baas-smoke-"));
  const pool = new Pool({ connectionString, max: 3 });

  let app: NeonBaasApp | null = null;
  let orgId: string | null = null;
  let adminActorId: string | null = null;
  let runError: unknown;

  try {
    app = await createNeonBaasApp({
      pool,
      databaseName: decodeURIComponent(new URL(connectionString).pathname.slice(1)) || "neondb",
      durableStreamsSchema: smokeSchema,
      environmentId: "smoke-local",
      localArtifactsDir: artifactsDir,
      auth: {
        jwksUrl: `${baseUrl}/.well-known/jwks.json`,
        issuer,
        fetch: async () => Response.json({ keys: [publicJwk] }),
      },
      realtime: {
        url: "wss://smoke.realtime.local",
        secret: realtimeSecret,
      },
      cronSecret,
    });

    orgId = await app.service.createOrg("Neon BaaS Smoke Org");
    adminActorId = await app.service.createActor(orgId, "human", "Smoke Admin");

    const token = signEd25519Jwt(privateKey, "smoke-key-1", {
      sub: "neon-auth-smoke-user-1",
      name: "Smoke User",
      org_id: orgId,
      iss: issuer,
      exp: Math.floor(Date.now() / 1000) + 300,
    });

    const authHeaders = { authorization: `Bearer ${token}` };

    const health = await assertOkJson("GET /health", await app.fetch(new Request("http://neon.local/health")));

    const createdChannel = (await assertOkJson(
      "POST /v1/channels",
      await app.fetch(
        new Request("http://neon.local/v1/channels", {
          method: "POST",
          headers: { ...authHeaders, "content-type": "application/json" },
          body: JSON.stringify({ name: "general", visibility: "public" }),
        }),
      ),
    )) as { channelId: string };

    const { channelId } = createdChannel;

    await assertOkJson(
      "POST /v1/messages",
      await app.fetch(
        new Request("http://neon.local/v1/messages", {
          method: "POST",
          headers: { ...authHeaders, "content-type": "application/json" },
          body: JSON.stringify({
            streamType: "channel",
            streamId: channelId,
            idempotencyKey: "smoke-msg-1",
            parts: [{ type: "text", payload: { text: "Hello from Neon BaaS!" } }],
          }),
        }),
      ),
    );

    await app.transport.flush();

    const dsClient = createNeonDurableStreamsClient({
      baseUrl: "http://neon.local",
      fetch: app.fetch,
      headers: authHeaders,
    });

    const replay = await Effect.runPromise(dsClient.readEvents(channelId));

    const maintain = await assertOkJson(
      "POST /internal/maintain",
      await app.fetch(
        new Request("http://neon.local/internal/maintain", {
          method: "POST",
          headers: { authorization: `Bearer ${cronSecret}` },
        }),
      ),
    );

    console.log(
      JSON.stringify(
        {
          health,
          channelId,
          replayedEventCount: replay.events.length,
          nextOffset: replay.nextOffset,
          maintain,
        },
        null,
        2,
      ),
    );
  } catch (error) {
    runError = error;
    throw error;
  } finally {
    const cleanupErrors: unknown[] = [];

    const runCleanup = async (step: () => Promise<void> | void): Promise<void> => {
      try {
        await step();
      } catch (error) {
        cleanupErrors.push(error);
      }
    };

    if (app !== null && orgId !== null) {
      const createdOrgId = orgId;
      const activeApp = app;

      await runCleanup(async () => {
        await activeApp.db.query("DELETE FROM neon_auth_identities WHERE org_id = ?", [
          createdOrgId,
        ]);
      });

      await runCleanup(async () => {
        const deleterActorId =
          adminActorId ?? (await activeApp.service.createActor(createdOrgId, "human", "Cleanup"));

        await activeApp.service.deleteOrg(
          { orgId: createdOrgId, actorId: deleterActorId, scopes: ["org:admin"], provider: "smoke" },
          createdOrgId,
        );
      });

      await runCleanup(async () => {
        await activeApp.transport.flush();
      });
    }

    if (app !== null) {
      const activeApp = app;

      await runCleanup(async () => {
        await activeApp.close();
      });
    }

    await runCleanup(async () => {
      await pool.query(`DROP SCHEMA IF EXISTS "${smokeSchema}" CASCADE`);
    });

    await runCleanup(async () => {
      await pool.end();
    });

    await runCleanup(() => {
      rmSync(artifactsDir, { recursive: true, force: true });
    });

    if (cleanupErrors.length > 0) {
      throw new AggregateError(
        runError === undefined ? cleanupErrors : [runError, ...cleanupErrors],
        "Neon BaaS smoke cleanup failed",
      );
    }
  }
};

await main();
