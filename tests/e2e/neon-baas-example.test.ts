import { generateKeyPairSync, randomBytes, sign } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect } from "effect";
import { Pool } from "pg";
import { describe, expect, it } from "vitest";
import { createNeonBaasApp } from "../../examples/neon-baas/src/app.js";
import { createNeonDurableStreamsClient } from "../../src/transports/neon-durable-streams.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

const signJwt = (
  alg: "EdDSA" | "RS256" | "ES256",
  privateKey: ReturnType<typeof generateKeyPairSync>["privateKey"],
  kid: string,
  payload: Record<string, unknown>,
): string => {
  const headerB64 = Buffer.from(JSON.stringify({ alg, kid, typ: "JWT" })).toString("base64url");
  const payloadB64 = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const signingInput = Buffer.from(`${headerB64}.${payloadB64}`, "utf8");

  const signature =
    alg === "EdDSA"
      ? sign(null, signingInput, privateKey)
      : alg === "RS256"
        ? sign("sha256", signingInput, privateKey)
        : sign("sha256", signingInput, { key: privateKey, dsaEncoding: "ieee-p1363" });

  return `${headerB64}.${payloadB64}.${signature.toString("base64url")}`;
};

describe("e2e: examples/neon-baas full stack", () => {
  it("runs message-layer on Neon BaaS primitives (Postgres, Auth JWKS, Durable Streams, Realtime Seal, Maintenance)", async () => {
    const pgServer = await startLocalPostgresServer();
    // PGlite is single-session; max: 1 serializes concurrent pg.Pool transactions cleanly.
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 1 });
    const artifactsDir = mkdtempSync(join(tmpdir(), "ml-neon-baas-e2e-"));

    const { publicKey, privateKey } = generateKeyPairSync("ed25519");
    const publicJwk = { ...publicKey.export({ format: "jwk" }), kid: "k-ed-1", alg: "EdDSA" };
    const issuer = "https://ep-demo.neonauth.us-east-2.aws.neon.tech/neondb/auth";
    const cronSecret = randomBytes(16).toString("hex");
    const realtimeSecret = `nrt_live_1${randomBytes(32).toString("base64url")}`;

    const app = await createNeonBaasApp({
      pool,
      databaseName: "neondb",
      durableStreamsSchema: "ds_baas_e2e",
      environmentId: "br-e2e-1",
      localArtifactsDir: artifactsDir,
      auth: {
        jwksUrl: `${issuer}/.well-known/jwks.json`,
        issuer,
        fetch: async () => Response.json({ keys: [publicJwk] }),
      },
      realtime: {
        url: "wss://ep-demo.realtime.us-east-2.aws.neon.tech",
        secret: realtimeSecret,
      },
      cronSecret,
    });

    try {
      // Health reports all Neon BaaS primitives.
      const healthRes = await app.fetch(new Request("http://neon.local/health"));

      expect(healthRes.status).toBe(200);
      expect(await healthRes.json()).toMatchObject({
        ok: true,
        primitives: {
          postgres: true,
          durableStreams: { ready: true, mode: "hot-log" },
          objectStorage: "local",
          realtime: true,
          auth: "neon-auth-jwks",
        },
      });

      // Unauthenticated requests are rejected across /v1/*, /v1/stream/*, and /v1/realtime/seal.
      expect((await app.fetch(new Request("http://neon.local/v1/channels"))).status).toBe(401);
      expect(
        (await app.fetch(new Request("http://neon.local/v1/stream/streams/ch_1"))).status,
      ).toBe(401);
      expect(
        (
          await app.fetch(
            new Request("http://neon.local/v1/realtime/seal", {
              method: "POST",
              body: JSON.stringify({ streamId: "ch_1" }),
            }),
          )
        ).status,
      ).toBe(401);

      const orgId = await app.service.createOrg("Neon BaaS Org");
      const aliceId = await app.service.createActor(orgId, "human", "Alice");
      const bobId = await app.service.createActor(orgId, "human", "Bob");

      const fullScopes = [
        "org:admin",
        "channel:create",
        "channel:admin",
        "message:append",
        "stream:read",
      ];

      const aliceToken = signJwt("EdDSA", privateKey, "k-ed-1", {
        sub: aliceId,
        org_id: orgId,
        iss: issuer,
        exp: Math.floor(Date.now() / 1000) + 300,
        scopes: fullScopes,
      });

      const bobToken = signJwt("EdDSA", privateKey, "k-ed-1", {
        sub: bobId,
        org_id: orgId,
        iss: issuer,
        exp: Math.floor(Date.now() / 1000) + 300,
        scopes: ["stream:read", "message:append"],
      });

      const expiredToken = signJwt("EdDSA", privateKey, "k-ed-1", {
        sub: aliceId,
        org_id: orgId,
        iss: issuer,
        exp: Math.floor(Date.now() / 1000) - 10,
      });

      expect(
        (
          await app.fetch(
            new Request("http://neon.local/v1/channels", {
              headers: { authorization: `Bearer ${expiredToken}` },
            }),
          )
        ).status,
      ).toBe(401);

      // Alice creates a private channel and appends a message over authenticated HTTP API.
      const createRes = await app.fetch(
        new Request("http://neon.local/v1/channels", {
          method: "POST",
          headers: {
            authorization: `Bearer ${aliceToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ name: "private-ops", visibility: "private" }),
        }),
      );

      expect(createRes.status).toBe(200);
      const { channelId } = (await createRes.json()) as { channelId: string };

      const appendRes = await app.fetch(
        new Request("http://neon.local/v1/messages", {
          method: "POST",
          headers: {
            authorization: `Bearer ${aliceToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            streamType: "channel",
            streamId: channelId,
            idempotencyKey: "baas-msg-1",
            parts: [{ type: "text", payload: { text: "Deploy to Neon BaaS" } }],
          }),
        }),
      );

      expect(appendRes.status).toBe(200);
      await app.transport.flush();

      // Alice replays the committed event via @neon/durable-streams.
      const aliceDs = createNeonDurableStreamsClient({
        baseUrl: "http://neon.local",
        fetch: app.fetch,
        headers: { authorization: `Bearer ${aliceToken}` },
      });

      const replay = await Effect.runPromise(aliceDs.readEvents(channelId));

      expect(replay.events.map((evt) => evt.type)).toEqual([
        "channel.created",
        "membership.updated",
        "message.appended",
      ]);
      expect(replay.upToDate).toBe(true);

      // Bob cannot read Alice's private channel via Durable Streams OR seal a Realtime live query.
      const bobDsRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: { authorization: `Bearer ${bobToken}` },
        }),
      );

      expect(bobDsRes.status).toBe(403);

      const bobSealRes = await app.fetch(
        new Request("http://neon.local/v1/realtime/seal", {
          method: "POST",
          headers: {
            authorization: `Bearer ${bobToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ streamId: channelId, limit: 20 }),
        }),
      );

      expect(bobSealRes.status).toBe(403);

      // Alice seals a Neon Realtime live query for her private channel.
      const aliceSealRes = await app.fetch(
        new Request("http://neon.local/v1/realtime/seal", {
          method: "POST",
          headers: {
            authorization: `Bearer ${aliceToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ streamId: channelId, limit: 20 }),
        }),
      );

      expect(aliceSealRes.status).toBe(200);
      const sealedBody = (await aliceSealRes.json()) as {
        realtimeUrl: string;
        sealedQuery: { capability: string; queryFingerprint: string; expiresAt: number };
      };

      expect(sealedBody.realtimeUrl).toBe("wss://ep-demo.realtime.us-east-2.aws.neon.tech");
      expect(sealedBody.sealedQuery.capability).toBeTruthy();
      expect(sealedBody.sealedQuery.queryFingerprint).toBeTruthy();
      expect(sealedBody.sealedQuery.expiresAt).toBeGreaterThan(Date.now());

      // Maintenance route rejects unauthorized requests and succeeds with valid secret.
      expect(
        (await app.fetch(new Request("http://neon.local/internal/maintain", { method: "POST" })))
          .status,
      ).toBe(401);

      const maintainRes = await app.fetch(
        new Request("http://neon.local/internal/maintain", {
          method: "POST",
          headers: { authorization: `Bearer ${cronSecret}` },
        }),
      );

      expect(maintainRes.status).toBe(200);
      expect(await maintainRes.json()).toMatchObject({ ok: true });
    } finally {
      await app.close();
      await pool.end();
      rmSync(artifactsDir, { recursive: true, force: true });
      await pgServer.close();
    }
  });
});
