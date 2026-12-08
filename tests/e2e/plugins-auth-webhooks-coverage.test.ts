import { createHmac } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { createPgliteDatabase } from "../../src/db.js";
import { apiKeyAuthPlugin } from "../../src/plugins/api-key-auth.js";
import {
  mintPrincipalToken,
  principalTokenAuthPlugin,
} from "../../src/plugins/principal-token-auth.js";
import { ReplayWindow, claimsToPrincipal, verifyJwt } from "../../src/plugins/principal-token-auth/jwt.js";
import {
  BlockedEndpointError,
  assertWebhookEndpointSafe,
  classifyBlockedIp,
  resolveSafeWebhookEndpoint,
} from "../../src/plugins/webhook-ssrf-guard.js";
import {
  dispatchPinnedWebhookRequest,
  webhookPayloadFromBody,
  webhookPlugin,
} from "../../src/plugins/webhooks.js";
import { buildPinnedLookup, deliverWebhookEvent } from "../../src/plugins/webhooks/delivery.js";
import {
  BoolQuerySchema,
  decodeQueryOrThrow,
  parseEventTypes,
} from "../../src/plugins/webhooks/schemas.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) {
      await fn();
    }
  }
});

const b64u = (v: string | Buffer): string =>
  (typeof v === "string" ? Buffer.from(v, "utf8") : v)
    .toString("base64")
    .replace(/[=]+$/u, "")
    .replaceAll("+", "-")
    .replaceAll("/", "_");

const signRawJwt = (header: unknown, payload: unknown, secret: string): string => {
  const input = `${b64u(JSON.stringify(header))}.${b64u(JSON.stringify(payload))}`;
  const sig = b64u(createHmac("sha256", secret).update(input).digest());
  return `${input}.${sig}`;
};

describe("Wave 4A: api-key-auth, principal-token-auth, websocket, webhook-ssrf-guard, webhooks", () => {
  it("covers api-key-auth and websocket plugin edge cases including WS upgrade gates", async () => {
    // websocketPlugin onServerBound before setup throws
    const wsPlug = websocketPlugin();
    const dummyServer = createServer();
    expect(() => wsPlug.onServerBound?.(dummyServer)).toThrow("setup was not called");

    // Strict mode without env key: HTTP returns 503, WS upgrade returns 503, non-protected path passes!
    const strictSrv = await startServer({
      port: 0,
      env: {},
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          apiKeyAuthPlugin({ strict: true, protectedPrefixes: ["/v1/"] }) as never,
          "websocket",
        ],
      },
      logger: () => undefined,
    });
    cleanups.push(() => strictSrv.close());

    expect((await fetch(`${strictSrv.address}/health`)).status).toBe(200);
    expect((await fetch(`${strictSrv.address}/v1/orgs`)).status).toBe(503);
    const ws503 = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${strictSrv.port}/v1/ws`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(ws503).toBe(503);

    // Non-protected upgrade path is ignored by api-key-auth and hits unclaimed 404 fallback.
    const ws404 = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${strictSrv.port}/public-ws`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(ws404).toBe(404);

    // Non-strict mode without env key: WS upgrade passes through api-key-auth (reaches ws.ts 401 for missing principal).
    const looseSrv = await startServer({
      port: 0,
      env: {},
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [apiKeyAuthPlugin({ strict: false }) as never, "websocket"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => looseSrv.close());

    expect((await fetch(`${looseSrv.address}/v1/orgs`)).status).toBe(404);
    const ws401 = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${looseSrv.port}/v1/ws`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(ws401).toBe(401);

    // Direct onServerBound call before setup uses process.env fallback + array header branch.
    const standalone = apiKeyAuthPlugin({ envKey: "ML_TEST_STANDALONE_KEY" });
    const prevKey = process.env.ML_TEST_STANDALONE_KEY;
    process.env.ML_TEST_STANDALONE_KEY = "secret-k";
    try {
      const srv = createServer();
      standalone.onServerBound?.(srv);
      let wrote = "";
      srv.emit(
        "upgrade",
        { url: "/v1/ws", headers: { "x-api-key": ["secret-k"] } },
        {
          write: (s: string) => {
            wrote += s;
          },
          destroy: () => undefined,
        },
        Buffer.alloc(0),
      );
      expect(wrote).toBe("");

      // Undefined req.url fallback on upgrade listener
      srv.emit(
        "upgrade",
        { url: undefined, headers: {} },
        { write: () => undefined, destroy: () => undefined },
        Buffer.alloc(0),
      );
    } finally {
      if (prevKey === undefined) {
        delete process.env.ML_TEST_STANDALONE_KEY;
      } else {
        process.env.ML_TEST_STANDALONE_KEY = prevKey;
      }
    }
  });

  it("covers principal-token-auth & jwt edge cases (all verifyJwt branches, ReplayWindow eviction, HTTP & WS branches)", async () => {
    const secret = "super-secret-jwt-key";
    const now = Math.floor(Date.now() / 1000);

    // JWT structural & validation failures
    expect(verifyJwt("not.a.valid.jwt.token", secret)).toBeNull();
    expect(verifyJwt("a..c", secret)).toBeNull();
    expect(verifyJwt(signRawJwt({ alg: "none" }, { sub: "a" }, secret), secret)).toBeNull();
    // Different signature length -> safeEqualsBuffer length mismatch branch
    const validTok = mintPrincipalToken({
      secret,
      actorId: "a1",
      orgId: "o1",
      ttlSeconds: 60,
      jti: "j1",
    });
    const parts = validTok.split(".");
    expect(verifyJwt(`${parts[0]}.${parts[1]}.short`, secret)).toBeNull();
    // Valid signature but invalid payload schema
    expect(verifyJwt(signRawJwt({ alg: "HS256" }, { sub: 123 }, secret), secret)).toBeNull();
    // Future iat > now + 60
    expect(
      verifyJwt(
        signRawJwt(
          { alg: "HS256" },
          { sub: "a1", oid: "o1", iat: now + 120, exp: now + 300, jti: "j2" },
          secret,
        ),
        secret,
      ),
    ).toBeNull();
    // Omitted scp and pvd default to [] and "principal-token-auth"
    const minimalClaims = verifyJwt(
      signRawJwt(
        { alg: "HS256" },
        { sub: "a1", oid: "o1", iat: now, exp: now + 60, jti: "j3" },
        secret,
      ),
      secret,
    );
    expect(minimalClaims?.scp).toEqual([]);
    expect(minimalClaims?.pvd).toBe("principal-token-auth");

    // claimsToPrincipal failure (empty sub)
    expect(
      claimsToPrincipal({
        sub: "",
        oid: "o1",
        scp: [],
        pvd: "p",
        iat: now,
        exp: now + 60,
        jti: "j4",
      }),
    ).toBeNull();

    // ReplayWindow disabled (<= 0) and lazy eviction at 64 entries
    const disabledWindow = new ReplayWindow(0);
    expect(disabledWindow.check("x", now + 60)).toBe(true);
    expect(disabledWindow.check("x", now + 60)).toBe(true);

    const win = new ReplayWindow(60);
    for (let i = 0; i < 64; i += 1) {
      expect(win.check(`jti-exp-${i}`, i < 32 ? now - 10 : now + 300)).toBe(true);
    }
    // 65th insert triggers eviction loop (seen.size === 64, % 64 === 0)
    expect(win.check("jti-65", now + 300)).toBe(true);
    // Replay of still-valid jti returns false
    expect(win.check("jti-65", now + 300)).toBe(false);

    // HTTP & WS branches of principalTokenAuthPlugin:
    // 1. Out-of-scope path, missing secret, missing token, non-Bearer auth, invalid claims (empty sub),
    //    injectApiKey: false, POST body cloning, and WS upgrade branches!
    const srv = await startServer({
      port: 0,
      env: { MESSAGE_LAYER_TOKEN_SECRET: secret },
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          "health-meta",
          principalTokenAuthPlugin({
            injectApiKey: false,
            replayWindowSeconds: 60,
          }) as never,
          "websocket",
        ],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    // Out-of-scope path (/health)
    expect((await fetch(`${srv.address}/health`)).status).toBe(200);
    // In-scope path with non-Bearer Authorization header -> readBearerToken returns null -> passes through
    expect(
      (await fetch(`${srv.address}/v1/channels`, { headers: { authorization: "Basic abc" } }))
        .status,
    ).toBe(401);
    // Token with empty sub (passes verifyJwt, fails claimsToPrincipal -> passes through)
    const emptySubTok = signRawJwt(
      { alg: "HS256" },
      { sub: "", oid: "o1", iat: now, exp: now + 60, jti: "j-empty-sub" },
      secret,
    );
    expect(
      (
        await fetch(`${srv.address}/v1/channels`, {
          headers: { authorization: `Bearer ${emptySubTok}` },
        })
      ).status,
    ).toBe(401);

    // Valid token on POST (non-GET/HEAD -> clones body) and no API key configured
    const orgId = await srv.service.createOrg("PTA Org");
    const actorId = await srv.service.createActor(orgId, "human", "A");
    const postTok = mintPrincipalToken({
      secret,
      actorId,
      orgId,
      scopes: ["channel:create"],
      ttlSeconds: 60,
      jti: "j-post",
    });
    const postRes = await fetch(`${srv.address}/v1/channels`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${postTok}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ name: "c1", visibility: "public" }),
    });
    expect(postRes.status).toBe(200);

    // WS upgrade paths: out-of-scope, missing token, empty sub token, valid token with injectApiKey: false
    const wsGoodTok = mintPrincipalToken({
      secret,
      actorId,
      orgId,
      ttlSeconds: 60,
      jti: "j-ws-good",
    });
    const wsOk = await new Promise<boolean>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/v1/ws?token=${wsGoodTok}`);
      ws.once("open", () => {
        ws.close();
        resolve(true);
      });
      ws.once("error", () => resolve(false));
    });
    expect(wsOk).toBe(true);

    // WS upgrade with fresh emptySubTok (passes replay check, claimsToPrincipal returns null -> hits line 163)
    const wsEmptySubTok = mintPrincipalToken({
      secret,
      actorId: "",
      orgId,
      ttlSeconds: 60,
      jti: "j-ws-empty-sub",
    });
    const wsEmptySub = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/v1/ws?token=${wsEmptySubTok}`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(wsEmptySub).toBe(401);

    // HTTP request with no Authorization header hits readBearerToken null branch
    expect((await fetch(`${srv.address}/v1/channels`)).status).toBe(401);

    // WS upgrade with missing token + out-of-scope path
    const wsNoTok = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/v1/ws`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(wsNoTok).toBe(401);

    const wsOutOfScope = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/other`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(wsOutOfScope).toBe(404);

    // Missing secret on HTTP & WS + injectApiKey=true with empty API key
    const noSecretSrv = await startServer({
      port: 0,
      env: {},
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [principalTokenAuthPlugin() as never, "websocket"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => noSecretSrv.close());
    expect((await fetch(`${noSecretSrv.address}/v1/channels`)).status).toBe(401);
    const wsNoSecret = await new Promise<number>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${noSecretSrv.port}/v1/ws?token=abc`);
      ws.on("unexpected-response", (_r, res) => resolve(res.statusCode ?? 0));
    });
    expect(wsNoSecret).toBe(401);

    // Standalone onServerBound without setup uses process.env fallback + undefined req.url
    const standalonePta = principalTokenAuthPlugin({ envKey: "ML_PTA_UNSET" });
    const ptaHttp = createServer();
    standalonePta.onServerBound?.(ptaHttp);
    ptaHttp.emit("upgrade", { url: undefined, headers: {} }, {}, Buffer.alloc(0));

    // Also test injectApiKey: true when API key env var IS missing on both HTTP and WS
    const noApiKeySrv = await startServer({
      port: 0,
      env: { MESSAGE_LAYER_TOKEN_SECRET: secret },
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [principalTokenAuthPlugin({ injectApiKey: true }) as never, "websocket"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => noApiKeySrv.close());
    const orgId2 = await noApiKeySrv.service.createOrg("PTA2");
    const actorId2 = await noApiKeySrv.service.createActor(orgId2, "human", "A2");
    const tok2 = mintPrincipalToken({
      secret,
      actorId: actorId2,
      orgId: orgId2,
      ttlSeconds: 60,
      jti: "j-noak-1",
    });
    expect(
      (await fetch(`${noApiKeySrv.address}/v1/channels`, { headers: { authorization: `Bearer ${tok2}` } }))
        .status,
    ).toBe(200);
    const wsNoAk = await new Promise<boolean>((resolve) => {
      const ws = new WebSocket(`ws://127.0.0.1:${noApiKeySrv.port}/v1/ws?token=${tok2}`);
      ws.once("open", () => {
        ws.close();
        resolve(true);
      });
      ws.once("error", () => resolve(false));
    });
    expect(wsNoAk).toBe(true);
  });

  it("covers every IPv4/IPv6/DNS/URL branch in webhook-ssrf-guard.ts", async () => {
    // IPv4 edge rules (broadcast, reserved)
    expect(classifyBlockedIp("255.255.255.255")).toBe("broadcast");
    expect(classifyBlockedIp("255.255.255.1")).toBe("reserved");
    expect(classifyBlockedIp("not-an-ip")).toBe("invalid-ip");

    // IPv6 rules: zone ID, trailing IPv4, ipv4-compatible (with public embedded IPv4),
    // nat64-local, discard, site-local, documentation, benchmarking, reserved, public IPv6
    expect(classifyBlockedIp("fe80::1%eth0")).toBe("link-local");
    expect(classifyBlockedIp("::ffff:127.0.0.1")).toBe("loopback");
    expect(classifyBlockedIp("::8.8.8.8")).toBe("ipv4-compatible");
    expect(classifyBlockedIp("::127.0.0.1")).toBe("loopback");
    expect(classifyBlockedIp("64:ff9b:1::1")).toBe("nat64-local");
    expect(classifyBlockedIp("100::1")).toBe("discard");
    expect(classifyBlockedIp("fec0::1")).toBe("site-local");
    expect(classifyBlockedIp("2001:db8::1")).toBe("documentation");
    expect(classifyBlockedIp("2001:2::1")).toBe("benchmarking");
    expect(classifyBlockedIp("2001:10::1")).toBe("reserved");
    expect(classifyBlockedIp("2606:4700:4700::1111")).toBeNull();
    expect(classifyBlockedIp("2606:4700:4700:0:0:0:0:1111")).toBeNull();

    // URL validation, allowPrivateNetworks, empty DNS records, non-Error DNS rejection, public IPv6 URL, defaultLookup
    await expect(resolveSafeWebhookEndpoint("not a url")).rejects.toThrow(BlockedEndpointError);
    const allowedPriv = await resolveSafeWebhookEndpoint("http://127.0.0.1:9999/hook", {
      allowPrivateNetworks: true,
    });
    expect(allowedPriv.addresses).toEqual([]);
    await assertWebhookEndpointSafe("http://127.0.0.1:9999/hook", { allowPrivateNetworks: true });

    await expect(
      resolveSafeWebhookEndpoint("https://empty.example/hook", {
        lookup: async () => [],
      }),
    ).rejects.toThrow("no DNS records");

    await expect(
      resolveSafeWebhookEndpoint("https://fail.example/hook", {
        lookup: async () => {
          throw "dns string err";
        },
      }),
    ).rejects.toThrow("dns string err");

    const pubV6 = await resolveSafeWebhookEndpoint("https://[2606:4700:4700::1111]/hook");
    expect(pubV6.addresses).toEqual([{ address: "2606:4700:4700::1111", family: 6 }]);

    // Exercise defaultLookup path (with unresolvable .invalid domain so it fails fast offline)
    await expect(resolveSafeWebhookEndpoint("https://nonexistent.invalid/hook")).rejects.toThrow(
      BlockedEndpointError,
    );
  });

  it("covers webhooks plugin options, schemas, delivery (pinned, HTTPS, redirect, stream filter, permission deny, error branches), and routes", async () => {
    // schemas.ts direct helpers
    expect(() => decodeQueryOrThrow(BoolQuerySchema, "maybe")).toThrow();
    expect(parseEventTypes("{bad-json")).toEqual([]);
    expect(parseEventTypes('["message.appended", "not.a.type", 123]')).toEqual(["message.appended"]);
    expect(webhookPayloadFromBody("bad")).toEqual({ event: null });
    expect(
      webhookPayloadFromBody(
        JSON.stringify({
          event: {
            orgId: "o",
            streamId: null,
            streamSeq: null,
            type: "org.created",
            payload: {},
            createdAt: "2026-01-01T00:00:00Z",
          },
        }),
      ).event?.type,
    ).toBe("org.created");

    // Local receiver server that handles 200 and 302 redirect
    const received: Array<{ path: string; sig: string | undefined }> = [];
    const receiver = createServer((req, res) => {
      if (req.url === "/reset") {
        res.writeHead(200, { "content-length": "100" });
        res.flushHeaders();
        res.socket?.destroy();
        return;
      }
      if (req.url === "/redirect") {
        res.statusCode = 302;
        res.setHeader("location", "http://127.0.0.1/");
        res.end();
        return;
      }
      if (req.url === "/redir") {
        res.statusCode = 307;
        res.setHeader("location", "/after-redir");
        res.end();
        return;
      }
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        received.push({
          path: req.url ?? "/",
          sig: typeof req.headers["x-message-layer-signature"] === "string"
            ? req.headers["x-message-layer-signature"]
            : undefined,
        });
        res.statusCode = 200;
        res.end("ok");
      });
    });
    await new Promise<void>((r) => receiver.listen(0, "127.0.0.1", () => r()));
    cleanups.push(() => new Promise<void>((r) => receiver.close(() => r())));
    const { port: rxPort } = receiver.address() as AddressInfo;

    // defaultLookup path (unresolvable hostname via system resolver)
    await expect(resolveSafeWebhookEndpoint("http://nonexistent.invalid")).rejects.toThrow(
      BlockedEndpointError,
    );

    // buildPinnedLookup single-address callback branch (options.all !== true)
    const singleLookup = buildPinnedLookup({
      url: new URL("http://pinned.test/ok"),
      addresses: [{ address: "127.0.0.1", family: 4 }],
    });
    const singleResult = await new Promise<{ address: string; family: number }>((resolve, reject) => {
      singleLookup("pinned.test", {}, (err, address, family) => {
        if (err) {
          reject(err);
        } else {
          resolve({ address: String(address), family: Number(family) });
        }
      });
    });
    expect(singleResult).toEqual({ address: "127.0.0.1", family: 4 });

    // dispatchPinnedWebhookRequest: empty addresses error, https protocol branch, 200 OK, 302 redirect
    await expect(
      dispatchPinnedWebhookRequest(
        { url: new URL(`http://pinned.test:${rxPort}/ok`), addresses: [] },
        {},
        "{}",
        1000,
      ),
    ).rejects.toThrow("no pinned address available");

    const pinnedOk = await dispatchPinnedWebhookRequest(
      {
        url: new URL(`http://pinned.test:${rxPort}/ok`),
        addresses: [{ address: "127.0.0.1", family: 4 }],
      },
      { "content-type": "application/json" },
      '{"hello":1}',
      2000,
    );
    expect(pinnedOk).toEqual({ statusCode: 200, body: "ok", ok: true });

    await expect(
      dispatchPinnedWebhookRequest(
        {
          url: new URL(`http://pinned.test:${rxPort}/reset`),
          addresses: [{ address: "127.0.0.1", family: 4 }],
        },
        {},
        "{}",
        2000,
      ),
    ).rejects.toThrow();

    await expect(
      dispatchPinnedWebhookRequest(
        {
          url: new URL(`http://pinned.test:${rxPort}/redirect`),
          addresses: [{ address: "127.0.0.1", family: 4 }],
        },
        {},
        "{}",
        2000,
      ),
    ).rejects.toThrow("redirect");

    // https branch (connection refused on local HTTP port exercises httpsRequest selection)
    await expect(
      dispatchPinnedWebhookRequest(
        {
          url: new URL(`https://pinned.test:${rxPort}/ok`),
          addresses: [{ address: "127.0.0.1", family: 4 }],
        },
        {},
        "{}",
        2000,
      ),
    ).rejects.toThrow();

    // Full server with custom webhookPlugin options (mountPath, timeoutMs, defaultSecret, custom lookup)
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          webhookPlugin({
            mountPath: "/v1/hooks",
            timeoutMs: 1500,
            defaultSecret: "default-signing-secret",
            allowPrivateNetworks: false,
            lookup: async (host) => {
              if (host === "public-hook.test") {
                return [{ address: "93.184.216.34", family: 4 }];
              }
              return [{ address: "127.0.0.1", family: 4 }];
            },
          }) as never,
        ],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("WH Org");
    const adminId = await srv.service.createActor(orgId, "human", "Admin");
    const userId = await srv.service.createActor(orgId, "human", "User");
    const admin: Principal = {
      actorId: adminId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "channel:admin",
        "message:append",
        "webhook:subscribe",
        "webhook:read",
      ],
      provider: "test",
    };
    const user: Principal = {
      actorId: userId,
      orgId,
      scopes: ["webhook:subscribe"],
      provider: "test",
    };
    const outsider: Principal = {
      actorId: "not-in-org",
      orgId,
      scopes: ["webhook:subscribe", "webhook:read"],
      provider: "test",
    };

    const ch1 = await srv.service.createChannel(admin, "c1", "public");
    const ch2 = await srv.service.createChannel(admin, "c2", "private");

    // 401 missing principal on POST, GET, PATCH
    expect((await fetch(`${srv.address}/v1/hooks/subscriptions`, { method: "POST" })).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/hooks/subscriptions`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/hooks/subscriptions/s1`, { method: "PATCH" })).status).toBe(401);

    // 403 actor not in org
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions`, {
          headers: { "x-principal": JSON.stringify(outsider) },
        })
      ).status,
    ).toBe(403);

    // 400 invalid JSON / invalid URL schema
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
          body: JSON.stringify({ endpoint: "not-a-url", eventTypes: ["message.appended"] }),
        })
      ).status,
    ).toBe(400);

    // 200 create subscription with public-hook.test (validates SSRF via lookup) for ch1
    const sub1Res = await fetch(`${srv.address}/v1/hooks/subscriptions`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(admin) },
      body: JSON.stringify({
        endpoint: "http://public-hook.test/hook",
        eventTypes: ["message.appended"],
        streamId: ch1,
      }),
    });
    expect(sub1Res.status).toBe(200);
    const { subscriptionId: sub1Id } = (await sub1Res.json()) as { subscriptionId: string };

    // User creates subscription without secret (uses defaultSecret), then tries to patch admin's sub -> 403!
    const userSubRes = await fetch(`${srv.address}/v1/hooks/subscriptions`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(user) },
      body: JSON.stringify({
        endpoint: "http://public-hook.test/user-hook",
        eventTypes: ["message.appended"],
      }),
    });
    expect(userSubRes.status).toBe(200);

    // Non-admin listing filters to own subscriptions, and invalid includeDisabled query -> 400
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions`, {
          headers: { "x-principal": JSON.stringify(user) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions?includeDisabled=yes`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(400);

    // Patch nonexistent subscription -> 404; user patching admin's sub -> 403; admin disabling -> 200
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions/missing`, {
          method: "PATCH",
          headers: { "x-principal": JSON.stringify(admin) },
          body: JSON.stringify({ enabled: false }),
        })
      ).status,
    ).toBe(404);
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions/${sub1Id}`, {
          method: "PATCH",
          headers: { "x-principal": JSON.stringify(user) },
          body: JSON.stringify({ enabled: false }),
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${srv.address}/v1/hooks/subscriptions/${sub1Id}`, {
          method: "PATCH",
          headers: { "x-principal": JSON.stringify(admin) },
          body: JSON.stringify({ enabled: false }),
        })
      ).status,
    ).toBe(200);

    // Direct deliverWebhookEvent coverage:
    // 1. Unsupported event type returns early
    // 2. Stream mismatch skips subscription
    // 3. No secret omits signature header
    // 4. Pinned delivery success (via custom lookup pointing to 127.0.0.1 is blocked, so test pinned delivery with allowPrivateNetworks=false failing SSRF & succeeding via direct dispatchPinnedWebhookRequest above, PLUS non-Error assertCanReadStream failure & non-Error delivery error!)
    const db = await createPgliteDatabase();
    cleanups.push(() => db.close?.() ?? Promise.resolve());
    const fakeCtx = {
      db: srv.db,
      service: srv.service,
      bus: srv.bus,
      config: srv.config,
      logger: () => undefined,
      env: {},
      app: {} as never,
      wrapFetch: () => undefined,
    };
    await deliverWebhookEvent(
      {
        orgId,
        streamId: ch1,
        streamSeq: 1,
        type: "unsupported.event" as never,
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      { timeoutMs: 500, endpointCheckOptions: { allowPrivateNetworks: true } },
    );

    // Insert two subscriptions directly: one scoped to ch1 (will be skipped for ch2 event),
    // one org-wide with null secret on localhost receiver!
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_ch1_only",
        orgId,
        adminId,
        `http://127.0.0.1:${rxPort}/ch1`,
        JSON.stringify(["message.appended"]),
        ch1,
        null,
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_no_secret",
        orgId,
        adminId,
        `http://127.0.0.1:${rxPort}/nosecret`,
        JSON.stringify(["message.appended"]),
        null,
        null,
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );

    // Deliver event for ch2: sub_ch1_only is skipped (stream_id mismatch), sub_no_secret succeeds without signature,
    // user's sub gets PERMISSION_DENIED on private ch2!
    await deliverWebhookEvent(
      {
        orgId,
        streamId: ch2,
        streamSeq: 1,
        type: "message.appended",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      { timeoutMs: 500, endpointCheckOptions: { allowPrivateNetworks: true } },
    );
    expect(received.some((r) => r.path === "/nosecret" && r.sig === undefined)).toBe(true);

    // Non-PermissionError from assertCanReadStream (missing stream) records access check failure without leaking internals
    await deliverWebhookEvent(
      {
        orgId,
        streamId: "nonexistent-stream-id",
        streamSeq: 2,
        type: "message.appended",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      { timeoutMs: 500, endpointCheckOptions: { allowPrivateNetworks: true } },
    );

    // Redirect on private-network webhook follows 307 to the final destination
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_redirect",
        orgId,
        adminId,
        `http://127.0.0.1:${rxPort}/redir`,
        JSON.stringify(["org.created"]),
        null,
        null,
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );

    // Deliver org-level event (streamId: null) with allowPrivateNetworks=false hitting BlockedEndpointError AND generic Error
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_org_fail",
        orgId,
        adminId,
        "http://127.0.0.1:1/unreachable",
        JSON.stringify(["org.created"]),
        null,
        null,
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    await deliverWebhookEvent(
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "org.created",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      { timeoutMs: 300, endpointCheckOptions: { allowPrivateNetworks: true } },
    );
    expect(received.some((r) => r.path === "/after-redir")).toBe(true);

    // Public-network pinned dispatch path via executeWebhookHttpCall
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_public_pinned",
        orgId,
        adminId,
        "http://public-hook.test:1/fail",
        JSON.stringify(["org.created"]),
        null,
        null,
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    await deliverWebhookEvent(
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "org.created",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      {
        timeoutMs: 80,
        endpointCheckOptions: {
          allowPrivateNetworks: false,
          lookup: async () => [{ address: "93.184.216.34", family: 4 }],
        },
      },
    );

    // Deliver with secret present (HMAC signature header) AND empty string secret (unsigned)
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_signed",
        orgId,
        adminId,
        `http://127.0.0.1:${rxPort}/ok`,
        JSON.stringify(["org.created"]),
        null,
        "hmac-test-secret",
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    await srv.db.query(
      `INSERT INTO webhook_subscriptions(id,org_id,actor_id,endpoint,event_types_json,stream_id,secret,enabled,created_at,updated_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)`,
      [
        "sub_empty_secret",
        orgId,
        adminId,
        `http://127.0.0.1:${rxPort}/ok`,
        JSON.stringify(["org.created"]),
        null,
        "",
        1,
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    await deliverWebhookEvent(
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "org.created",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      { timeoutMs: 2000, endpointCheckOptions: { allowPrivateNetworks: true } },
    );

    // List with includeDisabled=true
    const listAllRes = await fetch(`${srv.address}/v1/hooks/subscriptions?includeDisabled=true`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    expect(listAllRes.status).toBe(200);

    // Deliver with allowPrivateNetworks=false hitting buildPinnedLookup + timeout + non-Error rejection
    await deliverWebhookEvent(
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "org.created",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      {
        timeoutMs: 25,
        endpointCheckOptions: {
          allowPrivateNetworks: false,
          lookup: async () => Promise.reject("raw-dns-failure"),
        },
      },
    );
    await srv.db.query("UPDATE webhook_subscriptions SET endpoint=? WHERE id=?", [
      "http://public-timeout.test:1/hook",
      "sub_org_fail",
    ]);
    await deliverWebhookEvent(
      {
        orgId,
        streamId: null,
        streamSeq: null,
        type: "org.created",
        payload: {},
        createdAt: new Date().toISOString(),
      },
      fakeCtx,
      {
        timeoutMs: 25,
        endpointCheckOptions: {
          allowPrivateNetworks: false,
          lookup: async () => [{ address: "93.184.216.34", family: 4 }],
        },
      },
    );

    // Deliver with allowPrivateNetworks=false & a pinned-success path:
    // Use real dispatch through executeWebhookHttpCall by passing lookup returning 127.0.0.1 (blocked) and
    // test pinned success via local server on allowPrivateNetworks=false with a custom non-blocked host would fail SSRF;
    // wait: let's also trigger SqlDecodeError and generic Error in webhooks/routes.ts errorResponse!
    await srv.db.query("UPDATE webhook_subscriptions SET enabled=1 WHERE id=?", ["sub_org_fail"]);
    // Corrupt row type via raw query? Postgres enforces integer on enabled, so test SqlDecodeError + non-Error via direct DB wrapper!
    const badDbSrv = await startServer({
      port: 0,
      db: {
        adapter: "pglite",
        query: async (sql: string) => {
          if (sql.includes("FROM actors")) {
            return { rows: [{ ok: 1 }] };
          }
          if (sql.includes("FROM webhook_subscriptions") && sql.includes("ORDER BY")) {
            return { rows: [{ id: 123 }] }; // triggers SqlDecodeError -> 500
          }
          if (sql.includes("INSERT INTO webhook_subscriptions")) {
            throw "non-error-db"; // triggers non-Error -> 500
          }
          if (sql.includes("UPDATE webhook_subscriptions")) {
            throw new Error("generic-db-err"); // triggers generic Error -> 400
          }
          if (sql.includes("SELECT org_id,actor_id FROM webhook_subscriptions")) {
            return { rows: [{ org_id: orgId, actor_id: adminId }] };
          }
          return { rows: [] };
        },
        tx: async (fn) => fn({ query: async () => ({ rows: [] }) }),
        acquireTxClient: async () => ({
          client: { query: async () => ({ rows: [] }) },
          release: async () => undefined,
        }),
      },
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [webhookPlugin({ allowPrivateNetworks: true }) as never],
      },
      logger: () => undefined,
    });
    cleanups.push(() => badDbSrv.close());

    expect(
      (
        await fetch(`${badDbSrv.address}/v1/webhooks/subscriptions`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(500);
    expect(
      (
        await fetch(`${badDbSrv.address}/v1/webhooks/subscriptions`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
          body: JSON.stringify({
            endpoint: "http://127.0.0.1/x",
            eventTypes: ["org.created"],
          }),
        })
      ).status,
    ).toBe(500);
    expect(
      (
        await fetch(`${badDbSrv.address}/v1/webhooks/subscriptions/s1`, {
          method: "PATCH",
          headers: { "x-principal": JSON.stringify(admin) },
          body: JSON.stringify({ enabled: true }),
        })
      ).status,
    ).toBe(400);
  });
});
