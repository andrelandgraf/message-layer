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
  it("runs message-layer on Neon BaaS primitives with jose JWKS auth, deadlock-free identity provisioning, Durable Streams, and Maintenance", async () => {
    const pgServer = await startLocalPostgresServer();
    // Pool size 2 tests that >2 distinct concurrent first-time logins never deadlock the pool.
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 2 });
    const artifactsDir = mkdtempSync(join(tmpdir(), "ml-neon-baas-e2e-"));

    const edPair = generateKeyPairSync("ed25519");
    const rsaPair = generateKeyPairSync("rsa", { modulusLength: 2048 });
    const ecPair = generateKeyPairSync("ec", { namedCurve: "P-256" });

    const edJwk = { ...edPair.publicKey.export({ format: "jwk" }), kid: "k-ed-1", alg: "EdDSA", use: "sig" };
    const rsaJwk = { ...rsaPair.publicKey.export({ format: "jwk" }), kid: "k-rsa-1", alg: "RS256", use: "sig" };
    const ecJwk = { ...ecPair.publicKey.export({ format: "jwk" }), kid: "k-ec-1", alg: "ES256", use: "sig" };

    // Managed Neon Auth sets `iss` to the origin of NEON_AUTH_BASE_URL.
    const authBaseUrl = "https://ep-demo.neonauth.us-east-2.aws.neon.tech/neondb/auth";
    const issuer = new URL(authBaseUrl).origin;
    const audience = "message-layer-api";
    const cronSecret = randomBytes(16).toString("hex");
    const realtimeSecret = `nrt_live_1${randomBytes(32).toString("base64url")}`;

    let jwksMode: "initial" | "rotated" | "error" = "initial";
    let jwksFetchCount = 0;

    // Pre-create org + an existing agent actor so we verify `sub` cannot hijack an existing actor ID.
    const bootstrapApp = await createNeonBaasApp({
      pool,
      databaseName: "neondb",
      durableStreamsSchema: "ds_baas_e2e",
      environmentId: "br-e2e-1",
      localArtifactsDir: artifactsDir,
      cronSecret,
    });

    const defaultOrgId = await bootstrapApp.service.createOrg("Neon BaaS Org");
    const agentActorId = await bootstrapApp.service.createActor(defaultOrgId, "agent", "Bot");

    await bootstrapApp.close();

    const app = await createNeonBaasApp({
      pool,
      databaseName: "neondb",
      durableStreamsSchema: "ds_baas_e2e",
      environmentId: "br-e2e-1",
      localArtifactsDir: artifactsDir,
      auth: {
        jwksUrl: `${authBaseUrl}/.well-known/jwks.json`,
        issuer,
        audience,
        defaultOrgId,
        refreshCooldownMs: 0,
        fetch: async () => {
          jwksFetchCount += 1;

          if (jwksMode === "error") {
            return new Response("upstream down", { status: 502 });
          }

          const keys = jwksMode === "initial" ? [edJwk, rsaJwk] : [edJwk, rsaJwk, ecJwk];

          return Response.json({ keys });
        },
      },
      realtime: {
        url: "wss://ep-demo.realtime.us-east-2.aws.neon.tech",
        secret: realtimeSecret,
      },
      cronSecret,
    });

    try {
      const healthRes = await app.fetch(new Request("http://neon.local/health"));

      expect(healthRes.status).toBe(200);
      expect(await healthRes.json()).toMatchObject({
        ok: true,
        primitives: {
          durableStreams: { ready: true, mode: "hot-log" },
          objectStorage: "local",
          realtime: true,
          auth: "neon-auth-jwks",
        },
      });

      expect((await app.fetch(new Request("http://neon.local/v1/channels"))).status).toBe(401);
      expect(
        (await app.fetch(new Request("http://neon.local/v1/stream/streams/ch_1"))).status,
      ).toBe(401);

      // Fresh Neon Auth user (only `sub`, no `org_id`, no pre-created actor) auto-provisions once even under concurrency.
      const freshAliceToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: "neon_user_alice_001",
        name: "Alice from Neon Auth",
        iss: issuer,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      const concurrentSameUser = await Promise.all([
        app.fetch(
          new Request("http://neon.local/v1/channels", {
            headers: { authorization: `Bearer ${freshAliceToken}` },
          }),
        ),
        app.fetch(
          new Request("http://neon.local/v1/channels", {
            headers: { authorization: `Bearer ${freshAliceToken}` },
          }),
        ),
      ]);

      expect(concurrentSameUser.every((res) => res.status === 200)).toBe(true);

      const aliceActors = await app.db.query(
        "SELECT id FROM actors WHERE org_id = ? AND display_name = ?",
        [defaultOrgId, "Alice from Neon Auth"],
      );

      expect(aliceActors.rows).toHaveLength(1);

      const distinctTokens = [1, 2, 3, 4].map((idx) =>
        signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
          sub: `neon_concurrent_user_${idx}`,
          name: `Concurrent User ${idx}`,
          iss: issuer,
          aud: audience,
          exp: Math.floor(Date.now() / 1000) + 300,
        }),
      );

      const concurrentDistinct = await Promise.all(
        distinctTokens.map((tok) =>
          app.fetch(
            new Request("http://neon.local/v1/channels", {
              headers: { authorization: `Bearer ${tok}` },
            }),
          ),
        ),
      );

      expect(concurrentDistinct.every((res) => res.status === 200)).toBe(true);

      // Token whose `sub` matches an existing agent actor ID does NOT take over that actor.
      const subMatchesAgentToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: agentActorId,
        name: "Impersonator",
        iss: issuer,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      expect(
        (
          await app.fetch(
            new Request("http://neon.local/v1/channels", {
              headers: { authorization: `Bearer ${subMatchesAgentToken}` },
            }),
          )
        ).status,
      ).toBe(200);

      const mappedForAgentSub = await app.db.query(
        "SELECT actor_id FROM neon_auth_identities WHERE org_id = ? AND subject = ?",
        [defaultOrgId, agentActorId],
      );

      expect(mappedForAgentSub.rows[0]?.actor_id).toBeTruthy();
      expect(mappedForAgentSub.rows[0]?.actor_id).not.toBe(agentActorId);

      const freshBobToken = signJwt("RS256", rsaPair.privateKey, "k-rsa-1", {
        sub: "neon_user_bob_002",
        email: "bob@example.com",
        iss: issuer,
        aud: [audience, "other-aud"],
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      const expiredToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: "neon_user_alice_001",
        iss: issuer,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) - 60,
      });

      const missingExpToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: "neon_user_alice_001",
        iss: issuer,
        aud: audience,
      });

      const wrongIssuerToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: "neon_user_alice_001",
        iss: authBaseUrl,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      const wrongAudToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: "neon_user_alice_001",
        iss: issuer,
        aud: "wrong-audience",
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      for (const badToken of [expiredToken, missingExpToken, wrongIssuerToken, wrongAudToken]) {
        expect(
          (
            await app.fetch(
              new Request("http://neon.local/v1/channels", {
                headers: { authorization: `Bearer ${badToken}` },
              }),
            )
          ).status,
        ).toBe(401);
      }

      // Missing org during identity provisioning surfaces as 500 (not 503 auth outage).
      const missingOrgToken = signJwt("EdDSA", edPair.privateKey, "k-ed-1", {
        sub: "neon_user_missing_org",
        org_id: "org_does_not_exist",
        iss: issuer,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      const missingOrgRes = await app.fetch(
        new Request("http://neon.local/v1/channels", {
          headers: { authorization: `Bearer ${missingOrgToken}` },
        }),
      );

      expect(missingOrgRes.status).toBe(500);

      const createRes = await app.fetch(
        new Request("http://neon.local/v1/channels", {
          method: "POST",
          headers: {
            authorization: `Bearer ${freshAliceToken}`,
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
            authorization: `Bearer ${freshAliceToken}`,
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

      const aliceDs = createNeonDurableStreamsClient({
        baseUrl: "http://neon.local",
        fetch: app.fetch,
        headers: { authorization: `Bearer ${freshAliceToken}` },
      });

      const replay = await Effect.runPromise(aliceDs.readEvents(channelId));

      expect(replay.events.map((evt) => evt.type)).toEqual([
        "channel.created",
        "membership.updated",
        "message.appended",
      ]);
      expect(replay.upToDate).toBe(true);

      const bobDsRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: { authorization: `Bearer ${freshBobToken}` },
        }),
      );

      expect(bobDsRes.status).toBe(403);

      jwksMode = "rotated";
      const rotatedEcToken = signJwt("ES256", ecPair.privateKey, "k-ec-1", {
        sub: "neon_user_alice_001",
        iss: issuer,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      const rotatedReplayRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: { authorization: `Bearer ${rotatedEcToken}` },
        }),
      );

      expect(rotatedReplayRes.status).toBe(200);
      expect(jwksFetchCount).toBeGreaterThanOrEqual(2);

      // Crafted JWT with unsupported `crit` header returns 401 (never 503 auth_unavailable).
      const critHeader = Buffer.from(
        JSON.stringify({ alg: "EdDSA", kid: "k-ed-1", crit: ["x"], x: 1 }),
      ).toString("base64url");

      const critPayload = Buffer.from(
        JSON.stringify({
          sub: "neon_user_alice_001",
          iss: issuer,
          aud: audience,
          exp: Math.floor(Date.now() / 1000) + 300,
        }),
      ).toString("base64url");

      const critSig = sign(null, Buffer.from(`${critHeader}.${critPayload}`, "utf8"), edPair.privateKey).toString(
        "base64url",
      );

      const critRes = await app.fetch(
        new Request("http://neon.local/v1/channels", {
          headers: { authorization: `Bearer ${critHeader}.${critPayload}.${critSig}` },
        }),
      );

      expect(critRes.status).toBe(401);

      // Upstream JWKS failure surfaces as 503 (never silent 401) on both /v1/* and /v1/stream/*.
      jwksMode = "error";
      const unknownKidToken = signJwt("EdDSA", edPair.privateKey, "k-unknown-99", {
        sub: "neon_user_alice_001",
        iss: issuer,
        aud: audience,
        exp: Math.floor(Date.now() / 1000) + 300,
      });

      const jwksFailRes = await app.fetch(
        new Request("http://neon.local/v1/channels", {
          headers: { authorization: `Bearer ${unknownKidToken}` },
        }),
      );

      expect(jwksFailRes.status).toBe(503);

      const jwksFailStreamRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: { authorization: `Bearer ${unknownKidToken}` },
        }),
      );

      expect(jwksFailStreamRes.status).toBe(503);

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

  it("rejects malformed x-principal fallback headers with 401 on stream routes", async () => {
    const pgServer = await startLocalPostgresServer();
    const pool = new Pool({ connectionString: pgServer.connectionString, max: 2 });
    const artifactsDir = mkdtempSync(join(tmpdir(), "ml-neon-baas-fallback-"));
    const app = await createNeonBaasApp({
      pool,
      databaseName: "neondb",
      durableStreamsSchema: "ds_baas_fallback",
      environmentId: "br-e2e-fallback",
      localArtifactsDir: artifactsDir,
      allowHeaderPrincipalFallback: true,
    });

    try {
      const orgId = await app.service.createOrg("Fallback Org");
      const aliceId = await app.service.createActor(orgId, "human", "Alice");
      const alicePrincipal = {
        actorId: aliceId,
        orgId,
        scopes: ["channel:create", "stream:read"],
        provider: "header",
      };
      const channelId = await app.service.createChannel(alicePrincipal, "public-room", "public");

      await app.transport.flush();

      const emptyProviderRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: {
            "x-principal": JSON.stringify({
              actorId: aliceId,
              orgId,
              scopes: [],
              provider: "",
            }),
          },
        }),
      );

      expect(emptyProviderRes.status).toBe(401);

      const emptyActorRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: {
            "x-principal": JSON.stringify({ actorId: "", orgId, scopes: [] }),
          },
        }),
      );

      expect(emptyActorRes.status).toBe(401);

      const validRes = await app.fetch(
        new Request(`http://neon.local/v1/stream/streams/${channelId}?offset=-1`, {
          headers: {
            "x-principal": JSON.stringify({
              actorId: aliceId,
              orgId,
              scopes: ["stream:read"],
            }),
          },
        }),
      );

      expect(validRes.status).toBe(200);
    } finally {
      await app.close();
      await pool.end();
      rmSync(artifactsDir, { recursive: true, force: true });
      await pgServer.close();
    }
  });
});
