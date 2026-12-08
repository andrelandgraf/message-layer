import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { Result } from "effect";
import { afterEach, describe, expect, it } from "vitest";
import { createPgliteDatabase } from "../../src/db.js";
import { telegramBridgePlugin } from "../../src/plugins/telegram-bridge.js";
import {
  computeWebhookSecret,
  decryptToken,
  deriveEncryptionKey,
  encryptToken,
  extractTelegramResult,
  runTelegramStep,
  secureEquals,
  telegramCall,
} from "../../src/plugins/telegram-bridge/crypto-api.js";
import { deliverOutboundTelegramEvent } from "../../src/plugins/telegram-bridge/outbound.js";
import {
  SetupIdParamSchema,
  TelegramGetMeResultSchema,
  composeTelegramText,
  decodeParams,
} from "../../src/plugins/telegram-bridge/schemas.js";
import { startServer } from "../../src/server-runtime.js";
import { ValidationError, type Principal } from "../../src/types.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) {
      await fn();
    }
  }
});

describe("Wave 4C-2: telegram-bridge 100% coverage", () => {
  it("covers plugin option validation, crypto-api, schemas, routes, inbound, and outbound edge cases", async () => {
    // Plugin missing publicBaseUrl / missing webhookSecretSigningKey errors
    await expect(
      startServer({
        port: 0,
        env: {},
        config: {
          port: 0,
          storage: { adapter: "pglite", path: "memory://" },
          artifacts: { kind: "memory" },
          plugins: [telegramBridgePlugin() as never],
        },
        logger: () => undefined,
      }),
    ).rejects.toThrow("publicBaseUrl");

    await expect(
      startServer({
        port: 0,
        env: { PUBLIC_BASE_URL: "https://example.test" },
        config: {
          port: 0,
          storage: { adapter: "pglite", path: "memory://" },
          artifacts: { kind: "memory" },
          plugins: [telegramBridgePlugin() as never],
        },
        logger: () => undefined,
      }),
    ).rejects.toThrow("webhookSecretSigningKey");

    // Pure schema & crypto helpers
    expect(() => decodeParams(SetupIdParamSchema, { setupId: "" })).toThrow(ValidationError);
    expect(composeTelegramText([])).toContain("non-text");
    expect(
      composeTelegramText([
        { part_type: "mention", payload_json: null },
        { part_type: "text", payload_json: null },
        { part_type: "text", payload_json: "{invalid-json" },
        { part_type: "text", payload_json: { notText: 1 } },
        { part_type: "text", payload_json: { text: "  " } },
      ]),
    ).toContain("non-text");
    expect(
      composeTelegramText([{ part_type: "text", payload_json: { text: "A".repeat(4200) } }]).endsWith(
        "...",
      ),
    ).toBe(true);

    const encKey = deriveEncryptionKey("test-key");
    const enc = encryptToken("123456:ABCDEFGH", encKey);
    expect(decryptToken(enc, encKey)).toBe("123456:ABCDEFGH");
    expect(() => decryptToken("bad-format", encKey)).toThrow(ValidationError);
    expect(() => decryptToken("v1::tag:payload", encKey)).toThrow(ValidationError);
    expect(() => decryptToken("v1:iv::payload", encKey)).toThrow(ValidationError);
    expect(() => decryptToken("v1:iv:tag:", encKey)).toThrow(ValidationError);
    expect(secureEquals("abc", "abcd")).toBe(false);
    expect(secureEquals("abc", "abd")).toBe(false);
    expect(secureEquals("abc", "abc")).toBe(true);
    expect(() => extractTelegramResult({ ok: true, result: {} }, TelegramGetMeResultSchema, "getMe")).toThrow(
      ValidationError,
    );

    // Local real HTTP server emulating Telegram Bot API responses
    let apiMode: "ok" | "ok-no-username" | "non-json" | "empty-500" | "ok-false-desc" | "ok-false-nodesc" | "fail-setwebhook" | "fail-deletewebhook" | "fail-send" = "ok";
    const tgApi = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const url = req.url ?? "";
        if (apiMode === "non-json") {
          res.statusCode = 200;
          res.end("not-json");
          return;
        }
        if (apiMode === "empty-500") {
          res.statusCode = 500;
          res.end("");
          return;
        }
        if (apiMode === "ok-false-desc") {
          res.statusCode = 200;
          res.end(JSON.stringify({ ok: false, description: "bad token" }));
          return;
        }
        if (apiMode === "ok-false-nodesc") {
          res.statusCode = 200;
          res.end(JSON.stringify({ ok: false }));
          return;
        }
        if (url.endsWith("/getMe")) {
          res.statusCode = 200;
          res.end(
            JSON.stringify({
              ok: true,
              result:
                apiMode === "ok-no-username"
                  ? { id: 9001 }
                  : { id: 9001, username: "test_bot" },
            }),
          );
          return;
        }
        if (url.endsWith("/setWebhook")) {
          if (apiMode === "fail-setwebhook") {
            res.statusCode = 500;
            res.end(JSON.stringify({ ok: false, description: "webhook fail" }));
            return;
          }
          res.statusCode = 200;
          res.end(JSON.stringify({ ok: true, result: true }));
          return;
        }
        if (url.endsWith("/deleteWebhook")) {
          if (apiMode === "fail-deletewebhook") {
            res.statusCode = 500;
            res.end(JSON.stringify({ ok: false, description: "del fail" }));
            return;
          }
          res.statusCode = 200;
          res.end(JSON.stringify({ ok: true, result: true }));
          return;
        }
        if (url.endsWith("/sendMessage")) {
          if (apiMode === "fail-send") {
            res.statusCode = 500;
            res.end(JSON.stringify({ ok: false, description: "send fail" }));
            return;
          }
          res.statusCode = 200;
          res.end(JSON.stringify({ ok: true, result: { message_id: 777 } }));
          return;
        }
        res.statusCode = 404;
        res.end("{}");
      });
    });
    await new Promise<void>((r) => tgApi.listen(0, "127.0.0.1", () => r()));
    cleanups.push(() => new Promise<void>((r) => tgApi.close(() => r())));
    const { port: tgPort } = tgApi.address() as AddressInfo;
    const tgBase = `http://127.0.0.1:${tgPort}`;

    // Exercise telegramCall error branches
    for (const mode of ["non-json", "empty-500", "ok-false-desc", "ok-false-nodesc"] as const) {
      apiMode = mode;
      await expect(
        telegramCall({ apiBaseUrl: tgBase, token: "123456:TOKEN", method: "getMe", payload: {}, timeoutMs: 2000 }),
      ).rejects.toThrow(ValidationError);
    }
    apiMode = "ok";

    const signingKey = "tg-signing-secret-key";
    const srv = await startServer({
      port: 0,
      env: {
        PUBLIC_BASE_URL: "https://bridge.example.test/",
        TELEGRAM_WEBHOOK_SECRET_KEY: signingKey,
      },
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          telegramBridgePlugin({
            mountPath: "/v1/tg",
            telegramApiBaseUrl: tgBase,
            requestTimeoutMs: 2000,
            publicBaseUrl: "https://bridge.example.test",
            webhookSecretSigningKey: signingKey,
          }) as never,
        ],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("TG Org");
    const otherOrgId = await srv.service.createOrg("TG Other Org");
    const human1Id = await srv.service.createActor(orgId, "human", "Alice");
    const human2Id = await srv.service.createActor(orgId, "human", "Bob");
    const agentId = await srv.service.createActor(orgId, "agent", "BotActor");
    const outsiderId = await srv.service.createActor(otherOrgId, "human", "Outsider");

    const manager: Principal = {
      actorId: human1Id,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "channel:admin",
        "grant:create",
        "message:append",
        "bridge:telegram:manage",
      ],
      provider: "test",
    };
    const human2: Principal = { actorId: human2Id, orgId, scopes: [], provider: "test" };
    const outsider: Principal = { actorId: outsiderId, orgId, scopes: [], provider: "test" };
    const otherOrgPrincipal: Principal = {
      actorId: outsiderId,
      orgId: otherOrgId,
      scopes: ["bridge:telegram:manage"],
      provider: "test",
    };

    const pubCh = await srv.service.createChannel(manager, "tg-pub", "public");
    const privCh = await srv.service.createChannel(manager, "tg-priv", "private");
    await srv.service.createGrant(manager, human1Id, "channel", pubCh, "message:append");

    const base = `${srv.address}/v1/tg`;

    // 401 unauthorized + 403 outsider not in org
    expect((await fetch(`${base}/setups`, { method: "POST" })).status).toBe(401);
    expect(
      (await fetch(`${base}/setups`, { headers: { "x-principal": JSON.stringify(outsider) } }))
        .status,
    ).toBe(403);

    // POST /setups validation errors: bad JSON, non-manager trying to manage another human, non-human actorId
    expect(
      (
        await fetch(`${base}/setups`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(manager) },
          body: "{bad",
        })
      ).status,
    ).toBe(400);
    expect(
      (
        await fetch(`${base}/setups`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(human2) },
          body: JSON.stringify({ humanActorId: human1Id, channelId: pubCh, botToken: "123456:ABCDEFGH" }),
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${base}/setups`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(manager) },
          body: JSON.stringify({ humanActorId: agentId, channelId: pubCh, botToken: "123456:ABCDEFGH" }),
        })
      ).status,
    ).toBe(400);

    const missingChannelRes = await fetch(`${base}/setups`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(manager) },
      body: JSON.stringify({ humanActorId: human1Id, channelId: "nonexistent-channel", botToken: "123456:ABCDEFGH" }),
    });
    expect(missingChannelRes.status).toBe(404);
    expect(await missingChannelRes.json()).toEqual({
      error: "channel not found: nonexistent-channel",
      code: "NOT_FOUND",
    });

    // setWebhook failure during createSetupRecord marks status='error' and returns 400
    apiMode = "fail-setwebhook";
    expect(
      (
        await fetch(`${base}/setups`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(manager) },
          body: JSON.stringify({ humanActorId: human1Id, channelId: pubCh, botToken: "123456:ABCDEFGH" }),
        })
      ).status,
    ).toBe(400);
    apiMode = "ok-no-username";

    // Create setup 1 (autoBind=true, no username)
    const create1 = await fetch(`${base}/setups`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(manager) },
      body: JSON.stringify({ humanActorId: human1Id, channelId: pubCh, botToken: "123456:ABCDEFGH" }),
    });
    expect(create1.status).toBe(200);
    const setup1Id = ((await create1.json()) as { setupId: string }).setupId;

    // Duplicate setup returns 409 conflict
    expect(
      (
        await fetch(`${base}/setups`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(manager) },
          body: JSON.stringify({ humanActorId: human1Id, channelId: pubCh, botToken: "123456:ABCDEFGH" }),
        })
      ).status,
    ).toBe(409);

    apiMode = "ok";
    // Create setup 2 for human2 on pubCh with autoBindOnFirstMessage=false
    const create2 = await fetch(`${base}/setups`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(human2) },
      body: JSON.stringify({
        humanActorId: human2Id,
        channelId: pubCh,
        botToken: "123456:ABCDEFGH",
        autoBindOnFirstMessage: false,
      }),
    });
    expect(create2.status).toBe(200);
    const setup2Id = ((await create2.json()) as { setupId: string }).setupId;

    // Create setup 3 for human1 on privCh (same bot_id -> tests chat-already-bound conflict!)
    const create3 = await fetch(`${base}/setups`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(manager) },
      body: JSON.stringify({ humanActorId: human1Id, channelId: privCh, botToken: "123456:ABCDEFGH" }),
    });
    expect(create3.status).toBe(200);
    const setup3Id = ((await create3.json()) as { setupId: string }).setupId;

    // List setups: manager sees all, human2 sees only own
    const listMgr = (await (await fetch(`${base}/setups`, { headers: { "x-principal": JSON.stringify(manager) } })).json()) as { setups: unknown[] };
    expect(listMgr.setups.length).toBeGreaterThanOrEqual(3);
    const listH2 = (await (await fetch(`${base}/setups`, { headers: { "x-principal": JSON.stringify(human2) } })).json()) as { setups: unknown[] };
    expect(listH2.setups).toHaveLength(1);

    // GET /setups/:id -> 200, 404 missing, 404 cross-org, 403 unauthorized
    expect((await fetch(`${base}/setups/${setup1Id}`, { headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(200);
    expect((await fetch(`${base}/setups/missing`, { headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(404);
    expect((await fetch(`${base}/setups/${setup1Id}`, { headers: { "x-principal": JSON.stringify(otherOrgPrincipal) } })).status).toBe(404);
    expect((await fetch(`${base}/setups/${setup1Id}`, { headers: { "x-principal": JSON.stringify(human2) } })).status).toBe(403);

    // Helper to read secret token for a setup
    const getSecret = async (id: string) => {
      const r = await srv.db.query("SELECT webhook_secret_salt FROM telegram_bridge_setups WHERE id=?", [id]);
      return computeWebhookSecret(signingKey, id, String((r.rows[0] as { webhook_secret_salt: string }).webhook_secret_salt));
    };

    // Inbound webhook edge cases: 404 missing setup, 401 missing/bad secret, invalid shape, missing message, non-private chat, empty text, caption text, duplicate update, chat mismatch, auto-bind disabled, chat-already-bound, denied message append, internal error
    expect((await fetch(`${base}/webhook/missing`, { method: "POST" })).status).toBe(404);
    expect((await fetch(`${base}/webhook/${setup1Id}`, { method: "POST" })).status).toBe(401);

    const sec1 = await getSecret(setup1Id);
    const postWh = (id: string, secret: string, body: string) =>
      fetch(`${base}/webhook/${id}`, {
        method: "POST",
        headers: { "x-telegram-bot-api-secret-token": secret },
        body,
      });

    // Invalid update shape
    expect(((await (await postWh(setup1Id, sec1, "{bad")).json()) as { reason: string }).reason).toBe("invalid-update-shape");
    // Missing message
    expect(((await (await postWh(setup1Id, sec1, JSON.stringify({ update_id: 1 }))).json()) as { reason: string }).reason).toBe("missing-message");
    // Duplicate update_id=1
    expect(((await (await postWh(setup1Id, sec1, JSON.stringify({ update_id: 1 }))).json()) as { duplicate: boolean }).duplicate).toBe(true);
    // Group chat (non-private)
    expect(
      ((await (await postWh(setup1Id, sec1, JSON.stringify({ update_id: 2, message: { message_id: 2, text: "hi", chat: { id: 100, type: "group" } } }))).json()) as { reason: string }).reason,
    ).toBe("unsupported-chat-type");
    // Missing text & caption
    expect(
      ((await (await postWh(setup1Id, sec1, JSON.stringify({ update_id: 3, message: { message_id: 3, chat: { id: 100, type: "private" } } }))).json()) as { reason: string }).reason,
    ).toBe("missing-text");
    // First valid message via caption auto-binds chat 100 and appends message!
    const okInbound = await (
      await postWh(
        setup1Id,
        sec1,
        JSON.stringify({ update_id: 4, message: { message_id: 4, caption: "hello via caption", chat: { id: 100, type: "private" } } }),
      )
    ).json() as { messageId: string };
    expect(okInbound.messageId).toBeTruthy();
    // Already bound chat matches (chat 100)
    expect(
      ((await (await postWh(setup1Id, sec1, JSON.stringify({ update_id: 5, message: { message_id: 5, text: "second msg", chat: { id: 100, type: "private" } } }))).json()) as { messageId: string }).messageId,
    ).toBeTruthy();
    // Chat mismatch (chat 999 != 100)
    expect(
      ((await (await postWh(setup1Id, sec1, JSON.stringify({ update_id: 6, message: { message_id: 6, text: "wrong chat", chat: { id: 999, type: "private" } } }))).json()) as { reason: string }).reason,
    ).toBe("chat-mismatch");

    // Setup 2 has autoBind=false -> denied
    const sec2 = await getSecret(setup2Id);
    expect(
      ((await (await postWh(setup2Id, sec2, JSON.stringify({ update_id: 10, message: { message_id: 10, text: "hi", chat: { id: 200, type: "private" } } }))).json()) as { reason: string }).reason,
    ).toBe("auto-bind-disabled");
    // Manually bind setup 2 to chat 200 so human2 (no message:append grant) triggers append.denied === true!
    await srv.db.query("UPDATE telegram_bridge_setups SET bound_chat_id='200', status='active' WHERE id=?", [setup2Id]);
    expect(
      ((await (await postWh(setup2Id, sec2, JSON.stringify({ update_id: 11, message: { message_id: 11, text: "denied msg", chat: { id: 200, type: "private" } } }))).json()) as { denied: boolean }).denied,
    ).toBe(true);

    // Setup 3 tries to auto-bind chat 100 (already bound to active setup1 on same bot_id) -> chat-already-bound
    const sec3 = await getSecret(setup3Id);
    expect(
      ((await (await postWh(setup3Id, sec3, JSON.stringify({ update_id: 20, message: { message_id: 20, text: "conflict", chat: { id: 100, type: "private" } } }))).json()) as { reason: string }).reason,
    ).toBe("chat-already-bound");

    // Direct pure unit check for runTelegramStep with Error and non-Error rejections
    const errStep = await runTelegramStep(async () => {
      throw new Error("step-error");
    });
    expect(Result.isFailure(errStep) && errStep.failure.message).toBe("step-error");
    const rawStep = await runTelegramStep(async () => {
      throw "raw-step-error";
    });
    expect(Result.isFailure(rawStep) && rawStep.failure.message).toBe("raw-step-error");

    // Real internal error during processInboundUpdate when setup points to a channel in another org
    const otherOrgCh = await srv.service.createChannel(
      { actorId: outsiderId, orgId: otherOrgId, scopes: ["channel:create"], provider: "test" },
      "other-org-tg-ch",
      "public",
    );
    await srv.db.query("UPDATE telegram_bridge_setups SET channel_id=? WHERE id=?", [
      otherOrgCh,
      setup2Id,
    ]);
    expect(
      (
        (await (
          await postWh(
            setup2Id,
            sec2,
            JSON.stringify({ update_id: 77, message: { message_id: 77, text: "err1", chat: { id: 200, type: "private" } } }),
          )
        ).json()) as { error: string }
      ).error,
    ).toBe("internal-error");
    await srv.db.query("UPDATE telegram_bridge_setups SET channel_id=? WHERE id=?", [pubCh, setup2Id]);

    // Outbound delivery: non-message event, missing payload fields, no setups, missing signing key, successful send, duplicate send skip, sendMessage failure, non-Error failure, permission denied & unexpected error in assertCanReadStream
    const fakeCtx = { service: srv.service, db: srv.db, env: {}, logger: () => undefined } as never;
    const nowIso = new Date().toISOString();
    await deliverOutboundTelegramEvent(
      { orgId, streamId: pubCh, streamSeq: 1, type: "org.created", payload: {}, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    await deliverOutboundTelegramEvent(
      { orgId, streamId: null, streamSeq: null, type: "message.appended", payload: {}, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    await deliverOutboundTelegramEvent(
      { orgId, streamId: "no-setups-ch", streamSeq: 1, type: "message.appended", payload: { messageId: "m1", actorId: agentId }, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    // Missing signing key logs & skips
    await deliverOutboundTelegramEvent(
      { orgId, streamId: pubCh, streamSeq: 1, type: "message.appended", payload: { messageId: okInbound.messageId, actorId: agentId }, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: undefined, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    // Successful outbound send (setup1 + setup2 receive agent's message), then duplicate delivery skips!
    await deliverOutboundTelegramEvent(
      { orgId, streamId: pubCh, streamSeq: 1, type: "message.appended", payload: { messageId: okInbound.messageId, actorId: agentId }, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    await deliverOutboundTelegramEvent(
      { orgId, streamId: pubCh, streamSeq: 1, type: "message.appended", payload: { messageId: okInbound.messageId, actorId: agentId }, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    // Outbound sendMessage failure (Error)
    apiMode = "fail-send";
    const msgFail = await srv.service.appendMessage(manager, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "tg-out-fail-1",
      parts: [{ type: "text", payload: { text: "outbound fail test" } }],
    });
    await deliverOutboundTelegramEvent(
      { orgId, streamId: pubCh, streamSeq: msgFail.streamSeq, type: "message.appended", payload: { messageId: msgFail.messageId, actorId: agentId }, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );
    apiMode = "ok";

    // Outbound PermissionError (human2 cannot read privCh if bound)
    await srv.db.query("UPDATE telegram_bridge_setups SET bound_chat_id='300', status='active', human_actor_id=? WHERE id=?", [human2Id, setup3Id]);
    await deliverOutboundTelegramEvent(
      { orgId, streamId: privCh, streamSeq: 1, type: "message.appended", payload: { messageId: msgFail.messageId, actorId: agentId }, createdAt: nowIso },
      fakeCtx,
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );

    // Rotate secret: 404 missing, 200 active, then disable (with deleteWebhook failure logged), idempotent disable, webhook on disabled setup, rotate on disabled -> 400
    expect((await fetch(`${base}/setups/missing/rotate-webhook-secret`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(404);
    expect((await fetch(`${base}/setups/${setup1Id}/rotate-webhook-secret`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(200);

    expect((await fetch(`${base}/setups/missing/disable`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(404);
    apiMode = "fail-deletewebhook";
    expect((await fetch(`${base}/setups/${setup1Id}/disable`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(200);
    apiMode = "ok";
    expect((await fetch(`${base}/setups/${setup1Id}/disable`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(200);
    expect((await fetch(`${base}/setups/${setup1Id}/rotate-webhook-secret`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(400);
    expect(
      ((await (await postWh(setup1Id, sec1, "{}")).json()) as { reason: string }).reason,
    ).toBe("setup-disabled");

    expect((await fetch(`${base}/setups/${setup2Id}/disable`, { method: "POST", headers: { "x-principal": JSON.stringify(manager) } })).status).toBe(200);

    // Real closed-DB failures trigger sanitized 500 in routes and non-PermissionError handling in outbound delivery
    const errDb = await createPgliteDatabase();
    const errSrv = await startServer({
      port: 0,
      db: errDb,
      logger: () => {},
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: [
          {
            name: "telegram-bridge",
            options: {
              publicBaseUrl: "https://bridge.example.test",
              webhookSecretSigningKey: signingKey,
              telegramApiBaseUrl: tgBase,
              requestTimeoutMs: 2000,
            },
          },
        ],
      },
    });
    cleanups.push(async () => errSrv.close());
    const errOrg = await errSrv.service.createOrg("tg-err-org");
    const errMgrId = await errSrv.service.createActor(errOrg, "human", "err-mgr");
    const errAgId = await errSrv.service.createActor(errOrg, "agent", "err-ag");
    const errMgr: Principal = {
      orgId: errOrg,
      actorId: errMgrId,
      actorType: "human",
      provider: "test",
      scopes: ["channel:create", "stream:read", "bridge:telegram:manage"],
    };
    const errCh = await errSrv.service.createChannel(errMgr, "err-ch", "public");
    await errSrv.db.query(
      "INSERT INTO actors(id, org_id, type, display_name, created_at) VALUES (?,?,?,?,?)",
      ["", errOrg, "human", "invalid-empty-id", nowIso],
    );
    await errSrv.db.query(
      `INSERT INTO telegram_bridge_setups(
         id, org_id, human_actor_id, channel_id, bot_token_encrypted, bot_id, bot_username,
         status, bound_chat_id, bound_chat_type, auto_bind_on_first_message,
         webhook_secret_salt, last_error, created_at, updated_at
       ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
      [
        "setup_err",
        errOrg,
        "",
        errCh,
        encryptToken("1:err", deriveEncryptionKey(signingKey)),
        "1",
        "err_bot",
        "active",
        "999",
        "private",
        1,
        "salt",
        null,
        nowIso,
        nowIso,
      ],
    );

    // Invalid human_actor_id on setup causes real ValidationError from assertCanReadStream (non-PermissionError rethrow)
    await deliverOutboundTelegramEvent(
      { orgId: errOrg, streamId: errCh, streamSeq: 1, type: "message.appended", payload: { messageId: "m1", actorId: errAgId }, createdAt: nowIso },
      {
        app: errSrv.app,
        service: errSrv.service,
        db: errSrv.db,
        bus: errSrv.bus,
        storage: errSrv.storage,
        logger: () => {},
        config: {},
      },
      { webhookSecretSigningKey: signingKey, telegramApiBaseUrl: tgBase, requestTimeoutMs: 2000 },
    );

    await errDb.close?.();

    const closedRouteRes = await fetch(`${errSrv.address}/v1/bridges/telegram/setups`, {
      headers: { "x-principal": JSON.stringify(errMgr) },
    });
    expect(closedRouteRes.status).toBe(500);
    expect(await closedRouteRes.json()).toEqual({ error: "internal error", code: "ERROR" });
  });
});
