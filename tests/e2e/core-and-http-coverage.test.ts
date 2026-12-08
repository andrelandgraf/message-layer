import { Effect, Schema } from "effect";
import { HttpServerRequest } from "effect/http";
import { afterEach, describe, expect, it } from "vitest";
import { ArtifactService } from "../../src/core/artifacts.js";
import { ChannelService } from "../../src/core/channels.js";
import { RuntimeClockId } from "../../src/core/clock-id.js";
import { DatabaseService } from "../../src/core/db.js";
import {
  DatabaseError,
  StorageError,
  TransportError,
  toBoundaryError,
  toHttpErrorPayload,
} from "../../src/core/errors.js";
import { EventBusService, EventEmitterService } from "../../src/core/events.js";
import { MessageLayer } from "../../src/core/facade.js";
import { GrantService } from "../../src/core/grants.js";
import { MessageService } from "../../src/core/messages.js";
import { PermissionRequestService } from "../../src/core/permission-requests.js";
import { PrivacyService } from "../../src/core/privacy.js";
import {
  decodeJsonString,
  decodeJsonValue,
  formatIssuePathSegment,
  formatSchemaError,
  parseJsonValueResult,
} from "../../src/core/schemas.js";
import { BlobStorageService } from "../../src/core/storage.js";
import {
  computeAuditEventHash,
  parseJsonRecord,
  sanitizeDispositionFilename,
  stableJson,
} from "../../src/core/utils.js";
import { createPgliteDatabase } from "../../src/db.js";
import { createApp, toEffectWebHandler } from "../../src/http.js";
import { MessageLayerHttpApp } from "../../src/http/app.js";
import {
  decodeJsonBody,
  decodeOptionalJsonBody,
  jsonResponse,
  readPathParam,
} from "../../src/http/helpers.js";
import { InMemoryStorageAdapter } from "../../src/storage.js";
import type { StorageAdapter } from "../../src/storage.js";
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

const makeAdmin = (orgId: string, actorId: string): Principal => ({
  actorId,
  orgId,
  scopes: [
    "org:admin",
    "channel:create",
    "channel:admin",
    "thread:create",
    "message:append",
    "message:redact",
    "grant:create",
    "grant:revoke",
    "command:register",
    "command:invoke",
    "command:delete",
    "artifact:register",
    "artifact:admin",
    "memory:promote",
    "audit:read",
  ],
  provider: "test",
});

const makeMember = (orgId: string, actorId: string): Principal => ({
  actorId,
  orgId,
  scopes: [],
  provider: "test",
});

describe("core services & helpers full branch coverage", () => {
  it("covers pure helpers: schemas.ts, utils.ts, errors.ts, clock-id.ts, events.ts, storage.ts, db.ts", async () => {
    // schemas.ts helpers
    const NumStruct = Schema.Struct({ n: Schema.Finite });
    expect(
      await Effect.runPromise(decodeJsonString(NumStruct, '{"n":1}', "num")),
    ).toEqual({ n: 1 });
    await expect(
      Effect.runPromise(decodeJsonString(NumStruct, "{bad", "num")),
    ).rejects.toThrow();

    expect(await Effect.runPromise(decodeJsonValue(NumStruct, { n: 2 }, "num"))).toEqual({ n: 2 });
    await expect(
      Effect.runPromise(decodeJsonValue(NumStruct, { n: "nope" }, "num")),
    ).rejects.toThrow();

    expect(parseJsonValueResult(NumStruct, { n: 3 })).toEqual({ ok: true, data: { n: 3 } });
    expect(parseJsonValueResult(NumStruct, { n: "bad" }).ok).toBe(false);

    // formatSchemaError with object path segment + root error (no path)
    const rootErr = Schema.decodeUnknownEither ?? Schema.decodeUnknownResult;
    const r1 = rootErr(Schema.Finite)("bad");
    if (r1._tag === "Failure") {
      expect(formatSchemaError(r1.failure).length).toBeGreaterThan(0);
    }
    const r2 = rootErr(Schema.Struct({ arr: Schema.Array(Schema.Finite) }))({ arr: ["bad"] });
    if (r2._tag === "Failure") {
      expect(formatSchemaError(r2.failure)).toContain("arr.0");
    }
    expect(formatIssuePathSegment("foo")).toBe("foo");
    expect(formatIssuePathSegment({ key: "bar" })).toBe("bar");

    // utils.ts edge cases
    expect(stableJson([1, undefined, { b: 2, a: 1 }])).toBe('[1,null,{"a":1,"b":2}]');
    expect(parseJsonRecord("")).toEqual({});
    expect(parseJsonRecord("{bad")).toEqual({});
    expect(parseJsonRecord(null)).toEqual({});
    expect(parseJsonRecord(undefined)).toEqual({});
    expect(parseJsonRecord({ a: 1 })).toEqual({ a: 1 });
    expect(sanitizeDispositionFilename('a"b\\c\n')).toBe("a_b_c_");

    // errors.ts StorageError + TransportError mappings
    const se = StorageError.make({ operation: "put", key: "k", message: "disk full" });
    const te = TransportError.make({ operation: "http", message: "upstream 502" });
    const de = DatabaseError.make({ operation: "db", message: "db fail" });
    expect(toBoundaryError(se).message).toBe("disk full");
    expect(toBoundaryError(te).message).toBe("upstream 502");
    expect(toHttpErrorPayload(de)).toEqual({
      status: 500,
      body: { error: "unexpected error", code: "ERROR" },
    });
    expect(toHttpErrorPayload(se)).toEqual({
      status: 500,
      body: { error: "unexpected error", code: "ERROR" },
    });
    expect(toHttpErrorPayload(te)).toEqual({
      status: 502,
      body: { error: "upstream 502", code: "ERROR" },
    });

    // RuntimeClockId custom now + id + default
    const fixedDate = new Date("2026-01-02T03:04:05.000Z");
    const customClock = await Effect.runPromise(
      RuntimeClockId.make({ now: () => fixedDate, id: () => "fixed-id" }),
    );
    expect(await Effect.runPromise(customClock.nowIso)).toBe("2026-01-02T03:04:05.000Z");
    expect(await Effect.runPromise(customClock.nextId)).toBe("fixed-id");

    const defaultClock = await Effect.runPromise(RuntimeClockId.make());
    expect((await Effect.runPromise(defaultClock.nextId)).length).toBe(32);

    // EventBusService default make() without bus argument
    const defaultBusSvc = await Effect.runPromise(EventBusService.make());
    expect(defaultBusSvc.raw).toBeDefined();

    // BlobStorageService default make() & error mapping for put/get/delete (Error + non-Error)
    const defaultBlobSvc = await Effect.runPromise(BlobStorageService.make());
    expect(defaultBlobSvc.kind).toBe("memory");

    let throwString = false;
    const failingStorage: StorageAdapter = {
      kind: "memory",
      put: async () => {
        throw throwString ? "put-str" : new Error("put-err");
      },
      get: async () => {
        throw throwString ? "get-str" : new Error("get-err");
      },
      delete: async () => {
        throw throwString ? "del-str" : new Error("del-err");
      },
    };
    const failBlobSvc = await Effect.runPromise(
      BlobStorageService.make({ adapter: failingStorage, maxArtifactBytes: 64 }),
    );
    for (const mode of [false, true]) {
      throwString = mode;
      await expect(
        Effect.runPromise(
          failBlobSvc.put({ key: "k", content: Buffer.from("x"), contentType: "text/plain" }),
        ),
      ).rejects.toThrow();
      await expect(Effect.runPromise(failBlobSvc.get({ key: "k" }))).rejects.toThrow();
      await expect(Effect.runPromise(failBlobSvc.delete({ key: "k" }))).rejects.toThrow();
    }

    // DatabaseService row decode error + code-tagged error + non-Error + rollback failure
    const db = await createPgliteDatabase();
    cleanups.push(() => db.close?.() ?? Promise.resolve());
    const dbSvc = await Effect.runPromise(DatabaseService.make(db));

    await expect(
      Effect.runPromise(
        dbSvc.queryRows("SELECT 1 AS id", [], Schema.Struct({ id: Schema.String })),
      ),
    ).rejects.toThrow("database row decode failed");

    // Trigger non-Error and code-bearing DB error + rollback failure via custom SqlDatabase wrapper.
    let failRollback = false;
    const brokenDb = {
      adapter: "pglite" as const,
      query: async (sql: string) => {
        if (sql === "FAIL_STR") {
          throw "raw-db-str";
        }
        if (sql === "FAIL_CODE") {
          const e = Object.assign(new Error("unique violation"), { code: "23505" });
          throw e;
        }
        return { rows: [] };
      },
      tx: async <T>(fn: (c: { query: typeof brokenDb.query }) => Promise<T>) => fn(brokenDb),
      acquireTxClient: async () => {
        if (failRollback) {
          return {
            client: {
              query: async (sql: string) => {
                if (sql === "ROLLBACK") {
                  throw new Error("rollback failed");
                }
                if (sql === "BOOM") {
                  throw new Error("inner tx boom");
                }
                return { rows: [] };
              },
            },
            release: async () => undefined,
          };
        }
        throw new Error("acquire failed");
      },
    };
    const brokenDbSvc = await Effect.runPromise(DatabaseService.make(brokenDb));
    await expect(Effect.runPromise(brokenDbSvc.query("FAIL_STR"))).rejects.toThrow();
    await expect(Effect.runPromise(brokenDbSvc.query("FAIL_CODE"))).rejects.toThrow();
    await expect(
      Effect.runPromise(brokenDbSvc.tx((tx) => tx.query("SELECT 1"))),
    ).rejects.toThrow();
    failRollback = true;
    await expect(
      Effect.runPromise(brokenDbSvc.tx((tx) => tx.query("BOOM"))),
    ).rejects.toThrow();
  });

  it("covers domain validation, facade methods, defect paths, privacy, orgs, channels, artifacts, grants, messages, commands, and permission requests", async () => {
    const db = await createPgliteDatabase();
    cleanups.push(() => db.close?.() ?? Promise.resolve());

    const backingStorage = new InMemoryStorageAdapter();
    let failDeleteKeys = new Set<string>();
    const spyStorage: StorageAdapter = {
      kind: "memory",
      put: (k, c, o) => backingStorage.put(k, c, o),
      get: (k) => backingStorage.get(k),
      delete: async (k) => {
        if (failDeleteKeys.has(k)) {
          throw new Error("delete blob boom");
        }
        await backingStorage.delete(k);
      },
    };

    const svc = new MessageLayer(db, { storage: spyStorage });
    cleanups.push(() => svc.dispose());

    // Facade defect paths (Error defect and non-Error defect)
    await expect(svc.runEffect(Effect.die(new Error("boom defect")))).rejects.toThrow("boom defect");
    await expect(svc.runEffect(Effect.die("str defect"))).rejects.toThrow("str defect");

    // Invalid EventEmitterService eventType
    await expect(
      svc.runEffect(
        Effect.gen(function* () {
          const dbs = yield* DatabaseService;
          const emitter = yield* EventEmitterService;
          return yield* dbs.tx((tx) =>
            emitter.emit(tx, {
              orgId: "o",
              eventType: "not.a.real.event" as never,
              payload: {},
            }),
          );
        }),
      ),
    ).rejects.toThrow("unsupported event type");

    // Org & actor validations
    await expect(svc.createActor("", "human", "A")).rejects.toThrow("orgId is required");
    const org1 = await svc.createOrg("Org One");
    const org2 = await svc.createOrg("Org Two");
    await expect(svc.createActor(org1, "human", "")).rejects.toThrow("displayName is required");

    const admin1Id = await svc.createActor(org1, "human", "Admin1");
    const member1Id = await svc.createActor(org1, "agent", "Member1");
    const admin2Id = await svc.createActor(org2, "human", "Admin2");

    const admin1 = makeAdmin(org1, admin1Id);
    const member1 = makeMember(org1, member1Id);
    const admin2 = makeAdmin(org2, admin2Id);

    // Invalid principal & invalid streamType
    await expect(
      svc.assertCanReadStream({ actorId: "", orgId: org1, scopes: [], provider: "t" }, "x"),
    ).rejects.toThrow("invalid principal");
    await expect(svc.assertCanReadStream(admin1, "x", "bogus" as never)).rejects.toThrow(
      "invalid streamType",
    );

    // Facade listMembers, listActorSummaries, describeStream
    expect((await svc.listMembers(admin1)).length).toBeGreaterThanOrEqual(2);
    expect((await svc.listActorSummaries(admin1)).length).toBeGreaterThanOrEqual(2);

    // PrivacyService direct helpers: loadThread + resolveStreamChannel + inferStreamType(thread)
    await expect(
      svc.runEffect(
        Effect.flatMap(PrivacyService, (p) => p.resolveStreamChannel("missing", "channel")),
      ),
    ).resolves.toBeNull();

    // Channel creation validation & default visibility
    await expect(svc.createChannel(admin1, "")).rejects.toThrow("name is required");
    const defaultPrivCh = await svc.runEffect(
      Effect.flatMap(ChannelService, (c) => c.createChannel(admin1, "def-priv")),
    );
    await svc.runEffect(
      Effect.flatMap(ChannelService, (c) => c.addChannelMember(admin1, defaultPrivCh, member1Id)),
    );
    expect(await svc.describeStream(admin1, defaultPrivCh)).toMatchObject({
      streamType: "channel",
      visibility: "private",
    });

    const pubCh = await svc.createChannel(admin1, "pub", "public");

    // Append message + validation edges + mentions with negative/inverted spans + command parts
    await expect(
      svc.appendMessage(admin1, {
        streamId: "",
        streamType: "channel",
        idempotencyKey: "k-nostream",
        parts: [{ type: "text", payload: { text: "hi" } }],
      }),
    ).rejects.toThrow("streamId is required");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-empty",
        parts: [],
      }),
    ).rejects.toThrow("parts must be non-empty");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "",
        parts: [{ type: "text", payload: { text: "hi" } }],
      }),
    ).rejects.toThrow("idempotencyKey");

    // autoRequestOnDeny with non-string payload.text in text part
    const autoDenyRes = await svc.appendMessage(member1, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "k-auto-nontext",
      autoRequestOnDeny: true,
      parts: [{ type: "text", payload: { text: 123 } }],
    });
    expect("denied" in autoDenyRes && autoDenyRes.denied).toBe(true);

    // Command part validations (empty command, non-string command, non-object args, unknown long-form cmd for existing actor)
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-cmd-empty",
        parts: [{ type: "command", payload: { command: "" } }],
      }),
    ).rejects.toThrow("non-empty payload.command");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-cmd-nonstring",
        parts: [{ type: "command", payload: { command: 42 } }],
      }),
    ).rejects.toThrow("non-empty payload.command");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-cmd-args",
        parts: [{ type: "command", payload: { command: "ping", args: "not-an-obj" } }],
      }),
    ).rejects.toThrow("must be a JSON object");
    await svc.appendMessage(admin1, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "k-cmd-longform-missing",
      parts: [{ type: "command", payload: { command: "Admin1:nonexistent" } }],
    });

    // Mention validations (empty actorId, non-string actorId, negative start, negative end, end < start, public vs private mention)
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-m-empty",
        parts: [{ type: "mention", payload: { actorId: "" } }],
      }),
    ).rejects.toThrow("non-empty payload.actorId");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-m-nonstring",
        parts: [{ type: "mention", payload: { actorId: 99 } }],
      }),
    ).rejects.toThrow("non-empty payload.actorId");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-m-start",
        parts: [{ type: "mention", payload: { actorId: member1Id, start: -1 } }],
      }),
    ).rejects.toThrow("start must be >= 0");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-m-end",
        parts: [{ type: "mention", payload: { actorId: member1Id, end: -2 } }],
      }),
    ).rejects.toThrow("end must be >= 0");
    await expect(
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-m-order",
        parts: [{ type: "mention", payload: { actorId: member1Id, start: 5, end: 2 } }],
      }),
    ).rejects.toThrow("end must be >= payload.start");

    // Mention with NO start/end/label in public channel hits `?? null` and public visibility branch!
    const rootMsg = await svc.appendMessage(admin1, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "k-root",
      parts: [
        { type: "text", payload: { text: "root" } },
        { type: "mention", payload: { actorId: member1Id } },
      ],
    });
    expect(rootMsg.streamSeq).toBe(2);

    // Concurrent idempotent append with same key hits insertMessageInTx existing !== null!
    const [idemA, idemB] = await Promise.all([
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-race-idem",
        parts: [{ type: "text", payload: { text: "same" } }],
      }),
      svc.appendMessage(admin1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-race-idem",
        parts: [{ type: "text", payload: { text: "same" } }],
      }),
    ]);
    expect(idemA.messageId).toBe(idemB.messageId);
    expect(idemA.idempotent || idemB.idempotent).toBe(true);

    // Thread validations: missing parentMessageId, missing thread:create, default visibility
    await expect(svc.createThread(admin1, pubCh, "missing-msg", "public")).rejects.toThrow(
      "parentMessageId not found",
    );
    await expect(svc.createThread(member1, pubCh, rootMsg.messageId, "public")).rejects.toThrow(
      "missing thread:create",
    );
    const threadId = await svc.runEffect(
      Effect.flatMap(ChannelService, (c) => c.createThread(admin1, pubCh, rootMsg.messageId)),
    );
    expect(await svc.describeStream(admin1, threadId)).toMatchObject({ streamType: "thread" });
    expect(
      await svc.runEffect(Effect.flatMap(PrivacyService, (p) => p.loadThread(threadId))),
    ).not.toBeNull();

    // Update cursor validation: negative lastAckSeq
    await expect(svc.updateCursor(admin1, pubCh, 1, -1)).rejects.toThrow("lastAckSeq must be >= 0");

    // Redact validations: missing message, missing reason, non-author without grant, non-author with grant, concurrent single-use redact
    await expect(svc.redactMessage(admin1, "missing-msg")).rejects.toThrow("message not found");
    await expect(svc.redactMessage(member1, rootMsg.messageId)).rejects.toThrow(
      "missing message:redact",
    );
    const msgForRedact = await svc.appendMessage(admin1, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "k-redact",
      parts: [{ type: "text", payload: { text: "bye" } }],
    });
    const msgForRedact2 = await svc.appendMessage(admin1, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "k-redact-2",
      parts: [{ type: "text", payload: { text: "bye2" } }],
    });
    await svc.createGrant(
      admin1,
      member1Id,
      "channel",
      pubCh,
      "message:redact",
      null,
      {},
      1,
    );
    const redactRace = await Promise.allSettled([
      svc.runEffect(
        Effect.flatMap(MessageService, (m) => m.redactMessage(member1, msgForRedact.messageId)),
      ),
      svc.redactMessage(member1, msgForRedact2.messageId),
    ]);
    expect(redactRace.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect(redactRace.filter((r) => r.status === "rejected").length).toBe(1);

    // Concurrent single-use grant races for channel:create, thread:create, artifact:register, command:invoke!
    await svc.createGrant(admin1, member1Id, "org", org1, "channel:create", null, {}, 1);
    const chRace = await Promise.allSettled([
      svc.createChannel(member1, "race-ch-1", "public"),
      svc.createChannel(member1, "race-ch-2", "public"),
    ]);
    expect(chRace.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect(chRace.filter((r) => r.status === "rejected").length).toBe(1);

    await svc.createGrant(admin1, member1Id, "channel", pubCh, "thread:create", null, {}, 1);
    const thRace = await Promise.allSettled([
      svc.createThread(member1, pubCh, rootMsg.messageId, "public"),
      svc.createThread(member1, pubCh, rootMsg.messageId, "public"),
    ]);
    expect(thRace.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect(thRace.filter((r) => r.status === "rejected").length).toBe(1);

    // Command invoke concurrent single-use race
    await svc.registerCommand(admin1, { name: "ping", description: "p", channelId: pubCh });
    await svc.createGrant(admin1, member1Id, "channel", pubCh, "message:append", null, {}, 2);
    await svc.createGrant(admin1, member1Id, "channel", pubCh, "command:invoke", null, {}, 1);
    const cmdRace = await Promise.allSettled([
      svc.appendMessage(member1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-cmd-r1",
        parts: [{ type: "command", payload: { command: "ping" } }],
      }),
      svc.appendMessage(member1, {
        streamId: pubCh,
        streamType: "channel",
        idempotencyKey: "k-cmd-r2",
        parts: [{ type: "command", payload: { command: "ping" } }],
      }),
    ]);
    expect(cmdRace.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect(cmdRace.filter((r) => r.status === "rejected").length).toBe(1);

    // Artifact validations (missing artifact, empty streamId/filename/contentType, non-Buffer content,
    // missing blob on download, listArtifacts with explicit streamType, delete already deleted,
    // concurrent artifact:register race triggering onError blob cleanup + cleanup failure warning!)
    await expect(svc.getArtifactMetadata(admin1, "no-art")).rejects.toThrow("artifact not found");
    await expect(
      svc.registerArtifact(admin1, {
        streamId: "",
        streamType: "channel",
        filename: "a.txt",
        contentType: "text/plain",
        content: Buffer.from("x"),
      }),
    ).rejects.toThrow("streamId is required");
    await expect(
      svc.registerArtifact(admin1, {
        streamId: pubCh,
        streamType: "channel",
        filename: "",
        contentType: "text/plain",
        content: Buffer.from("x"),
      }),
    ).rejects.toThrow("filename is required");
    await expect(
      svc.registerArtifact(admin1, {
        streamId: pubCh,
        streamType: "channel",
        filename: "a.txt",
        contentType: "",
        content: Buffer.from("x"),
      }),
    ).rejects.toThrow("contentType is required");
    await expect(
      svc.registerArtifact(admin1, {
        streamId: pubCh,
        streamType: "channel",
        filename: "a.txt",
        contentType: "text/plain",
        content: "not-a-buffer" as never,
      }),
    ).rejects.toThrow("must be a Buffer");

    const art = await svc.registerArtifact(admin1, {
      streamId: pubCh,
      streamType: "channel",
      filename: "doc.txt",
      contentType: "text/plain",
      content: Buffer.from("hello"),
    });
    expect(await svc.listArtifacts(admin1, pubCh, { streamType: "channel" })).toHaveLength(1);

    // Delete underlying blob directly so downloadArtifact hits missing-content 404.
    const artKey = `${org1}/${art.id.slice(0, 2)}/${art.id}`;
    await backingStorage.delete(artKey);
    await expect(svc.downloadArtifact(admin1, art.id)).rejects.toThrow("artifact content missing");

    // Delete artifact without reason (via ArtifactService directly to hit `reason ?? ""`), then delete again.
    await svc.runEffect(
      Effect.flatMap(ArtifactService, (a) => a.deleteArtifact(admin1, art.id)),
    );
    await svc.deleteArtifact(admin1, art.id);

    // Concurrent single-use artifact:register race (also make storage.delete fail once to cover cleanup warning!)
    await svc.revokeAllGrantsForActor(admin1, member1Id);
    await svc.createGrant(admin1, member1Id, "channel", pubCh, "artifact:register", null, {}, 1);
    const origDelete = spyStorage.delete;
    let firstCleanup = true;
    failDeleteKeys = new Set();
    const raceSvc = new MessageLayer(db, {
      storage: {
        kind: "memory",
        put: (k, c, o) => backingStorage.put(k, c, o),
        get: (k) => backingStorage.get(k),
        delete: async (k) => {
          if (firstCleanup) {
            firstCleanup = false;
            throw new Error("cleanup warn test");
          }
          await origDelete(k);
        },
      },
    });
    cleanups.push(() => raceSvc.dispose());
    const artRace = await Promise.allSettled([
      raceSvc.registerArtifact(member1, {
        streamId: pubCh,
        streamType: "channel",
        filename: "r1.txt",
        contentType: "text/plain",
        content: Buffer.from("r1"),
      }),
      raceSvc.registerArtifact(member1, {
        streamId: pubCh,
        streamType: "channel",
        filename: "r2.txt",
        contentType: "text/plain",
        content: Buffer.from("r2"),
      }),
    ]);
    expect(artRace.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect(artRace.filter((r) => r.status === "rejected").length).toBe(1);

    // Client & memory promotion validations
    await svc.registerClient(admin1, "https://client.example");
    await expect(
      svc.recordMemoryPromotion(admin1, {
        memoryId: "",
        sourceStreamId: pubCh,
        sourceStreamType: "channel",
        summary: "s",
      }),
    ).rejects.toThrow("memoryId is required");
    await expect(
      svc.recordMemoryPromotion(admin1, {
        memoryId: "m1",
        sourceStreamId: "",
        sourceStreamType: "channel",
        summary: "s",
      }),
    ).rejects.toThrow("sourceStreamId is required");

    // Grants: direct GrantService calls with omitted constraints & reason, checkGrantForPrincipal, listActorEffectiveGrants
    await svc.runEffect(
      Effect.flatMap(GrantService, (g) =>
        g.createGrant({
          principal: admin1,
          actorId: member1Id,
          resourceType: "org",
          resourceId: org1,
          capability: "audit:read",
          expiresAt: null,
          maxUses: null,
        }),
      ),
    );
    await svc.createGrant(admin1, member1Id, "org", org1, "memory:promote", null, {}, 5);
    expect(await svc.checkGrantForPrincipal(admin1, member1Id, "audit:read")).toBe(true);
    const effective = await svc.listActorEffectiveGrants(admin1, member1Id);
    expect(effective.some((g) => g.remainingUses === null)).toBe(true);
    expect(effective.some((g) => g.remainingUses === 5)).toBe(true);
    await expect(svc.listActorEffectiveGrants(admin1, "")).rejects.toThrow("actorId is required");
    await svc.runEffect(
      Effect.flatMap(GrantService, (g) => g.revokeAllGrantsForActor(admin1, member1Id)),
    );

    // Permission requests: direct service calls with omitted context & options, plus command:register with commandId only
    const directReq = await svc.runEffect(
      Effect.flatMap(PermissionRequestService, (p) =>
        p.createPermissionRequest({
          principal: member1,
          action: "message:append",
          resourceType: "channel",
          resourceId: pubCh,
        }),
      ),
    );
    await svc.runEffect(
      Effect.flatMap(PermissionRequestService, (p) =>
        p.resolvePermissionRequest({
          principal: admin1,
          requestId: directReq,
          approve: false,
        }),
      ),
    );
    const cmdReqPartialCtx = await svc.createPermissionRequest(
      member1,
      "command:register",
      "channel",
      pubCh,
      { commandId: "nonexistent-cmd-id" },
    );
    await svc.resolvePermissionRequest(admin1, cmdReqPartialCtx, true);

    // Permission requests: empty action/resourceType, missing requestId, default options, non-admin listing other actor,
    // concurrent command:register resolution race & command:register without commandId in context
    await expect(
      svc.createPermissionRequest(member1, "", "channel", pubCh),
    ).rejects.toThrow("action and resourceType required");
    await expect(
      svc.resolvePermissionRequest(admin1, "missing-req", true),
    ).rejects.toThrow("permission request not found");
    await expect(svc.listOpenPermissionRequests(member1, admin1Id)).rejects.toThrow(
      "cannot list permission requests for another actor",
    );

    const stdReq = await svc.createPermissionRequest(member1, "message:append", "channel", pubCh);
    await svc.resolvePermissionRequest(admin1, stdReq, false);

    // command:register request without commandId + concurrent command:register resolution race
    const cmdReqNoId = await svc.createPermissionRequest(
      member1,
      "command:register",
      "channel",
      pubCh,
    );
    await svc.resolvePermissionRequest(admin1, cmdReqNoId, true);

    const pendingCmd = await svc.registerCommand(member1, {
      name: "racecmd",
      channelId: pubCh,
    });
    expect(pendingCmd.requestId).toBeTruthy();
    const cmdResolveRace = await Promise.allSettled([
      svc.resolvePermissionRequest(admin1, pendingCmd.requestId!, true),
      svc.resolvePermissionRequest(admin1, pendingCmd.requestId!, true),
    ]);
    expect(cmdResolveRace.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect(cmdResolveRace.filter((r) => r.status === "rejected").length).toBe(1);

    // Delete channel with failing blob delete (covers catch warning in channels.ts line 171)
    const chForDel = await svc.createChannel(admin1, "del-me", "public");
    const artDel = await svc.registerArtifact(admin1, {
      streamId: chForDel,
      streamType: "channel",
      filename: "x.txt",
      contentType: "text/plain",
      content: Buffer.from("x"),
    });
    failDeleteKeys.add(`${org1}/${artDel.id.slice(0, 2)}/${artDel.id}`);
    await svc.deleteChannel(admin1, chForDel);

    // Org delete permission errors + deleteOrg with failing blob delete (covers orgs.ts lines 150, 156, 183)
    await expect(svc.deleteOrg(admin1, org2)).rejects.toThrow("own org");
    await expect(svc.deleteOrg(member1, org1)).rejects.toThrow("missing org:admin");
    const artOrg = await svc.registerArtifact(admin1, {
      streamId: pubCh,
      streamType: "channel",
      filename: "o.txt",
      contentType: "text/plain",
      content: Buffer.from("o"),
    });
    failDeleteKeys.add(`${org1}/${artOrg.id.slice(0, 2)}/${artOrg.id}`);
    await svc.deleteOrg(admin1, org1);

    // Also test ArtifactService.make/layer sanity via deleteOrg on org2 (zero artifacts)
    await svc.deleteOrg(admin2, org2);
    expect(ArtifactService).toBeDefined();
  });

  it("covers all remaining HTTP app, helper, and route branches", async () => {
    const db = await createPgliteDatabase();
    cleanups.push(() => db.close?.() ?? Promise.resolve());
    const svc = new MessageLayer(db);
    cleanups.push(() => svc.dispose());

    const orgId = await svc.createOrg("HTTP Org");
    const adminId = await svc.createActor(orgId, "human", "Admin");
    const memberId = await svc.createActor(orgId, "human", "Member");
    const admin = makeAdmin(orgId, adminId);
    const member = makeMember(orgId, memberId);
    const chId = await svc.createChannel(admin, "general", "public");
    const msg = await svc.appendMessage(admin, {
      streamId: chId,
      streamType: "channel",
      idempotencyKey: "http-k1",
      parts: [{ type: "text", payload: { text: "hi" } }],
    });

    const app = createApp(svc);
    cleanups.push(() => app.dispose());

    const adminHdr = { "x-principal": JSON.stringify(admin), "content-type": "application/json" };
    const memberHdr = { "x-principal": JSON.stringify(member), "content-type": "application/json" };

    // routes-grants.ts: POST /v1/permission-requests without context, POST /v1/grants without constraints,
    // GET /v1/grants/check without actorId & without capability
    const prRes = await app.request("/v1/permission-requests", {
      method: "POST",
      headers: memberHdr,
      body: JSON.stringify({ action: "message:append", resourceType: "channel" }),
    });
    expect(prRes.status).toBe(200);

    const gRes = await app.request("/v1/grants", {
      method: "POST",
      headers: adminHdr,
      body: JSON.stringify({
        actorId: memberId,
        resourceType: "channel",
        capability: "message:append",
      }),
    });
    expect(gRes.status).toBe(200);

    const checkNoActor = await app.request("/v1/grants/check?capability=message:append", {
      headers: memberHdr,
    });
    expect(checkNoActor.status).toBe(200);

    const checkNoCap = await app.request("/v1/grants/check", { headers: memberHdr });
    expect(checkNoCap.status).toBe(400);

    // routes-messages.ts: redact without reason
    const redactRes = await app.request(`/v1/messages/${msg.messageId}/redact`, {
      method: "POST",
      headers: adminHdr,
      body: JSON.stringify({}),
    });
    expect(redactRes.status).toBe(200);

    // routes-resources.ts: POST /v1/clients without metadata, GET /v1/audit/verify without audit:read scope
    const clientRes = await app.request("/v1/clients", {
      method: "POST",
      headers: adminHdr,
      body: JSON.stringify({ endpoint: "https://e.example" }),
    });
    expect(clientRes.status).toBe(200);

    const auditDeny = await app.request("/v1/audit/verify", { headers: memberHdr });
    expect(auditDeny.status).toBe(403);

    // helpers.ts: invalid JSON body on decodeJsonBody
    const badJsonRes = await app.request("/v1/clients", {
      method: "POST",
      headers: adminHdr,
      body: "{not-json",
    });
    expect(badJsonRes.status).toBe(400);

    // Adding routes AFTER first fetch triggers invalidateCompiled()!
    // Also covers: toPathInput without leading slash, app.put, app.delete, c.req.param("missing"),
    // c.req.json(), c.text(), DatabaseError/StorageError/TransportError logging, tapDefect,
    // decodeOptionalJsonBody (empty, valid, invalid), readPathParam("missing"),
    // app.request(Request) & app.request("http://localhost/...").
    app.put("custom-put/:id", async (c) => {
      const body = await c.req.json();
      const missing = c.req.param("missing");
      return c.text(`${c.req.param("id")}:${missing}:${JSON.stringify(body)}`, 201);
    });
    app.delete("/custom-del", (c) => c.text("deleted"));

    app.addEffectRoute(
      "POST",
      "/opt-json",
      Effect.gen(function* () {
        const body = yield* decodeOptionalJsonBody(Schema.Struct({ ok: Schema.Boolean }));
        return jsonResponse({ body });
      }),
    );
    app.addEffectRoute(
      "GET",
      "/missing-param",
      Effect.gen(function* () {
        const p = yield* readPathParam("nope");
        return jsonResponse({ p });
      }),
    );
    app.addEffectRoute(
      "GET",
      "/err-db",
      Effect.fail(DatabaseError.make({ operation: "test", message: "db boom" })),
    );
    app.addEffectRoute(
      "GET",
      "/err-storage",
      Effect.fail(StorageError.make({ operation: "test", key: "k", message: "st boom" })),
    );
    app.addEffectRoute(
      "GET",
      "/err-transport",
      Effect.fail(TransportError.make({ operation: "test", message: "tr boom" })),
    );
    app.addEffectRoute("GET", "/err-defect", Effect.die(new Error("route defect")));

    const putRes = await app.request(
      new Request("http://localhost/custom-put/42", {
        method: "PUT",
        body: JSON.stringify({ x: 1 }),
      }),
    );
    expect(putRes.status).toBe(201);
    expect(await putRes.text()).toBe('42::{"x":1}');

    const delRes = await app.request("http://localhost/custom-del", { method: "DELETE" });
    expect(delRes.status).toBe(200);
    expect(await delRes.text()).toBe("deleted");

    expect((await app.request("/opt-json", { method: "POST", body: "   " })).status).toBe(200);
    expect(
      (await app.request("/opt-json", { method: "POST", body: '{"ok":true}' })).status,
    ).toBe(200);
    expect(
      (await app.request("/opt-json", { method: "POST", body: '{"ok":"bad"}' })).status,
    ).toBe(400);
    expect((await app.request("/missing-param")).status).toBe(400);
    expect((await app.request("/err-db")).status).toBe(500);
    expect((await app.request("/err-storage")).status).toBe(500);
    expect((await app.request("/err-transport")).status).toBe(502);
    expect((await app.request("/err-defect")).status).toBe(500);

    // decodeOptionalJsonBody handles failing request body streams via real ReadableStream error.
    const brokenStream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.error(new Error("read failed"));
      },
    });
    const brokenReq = HttpServerRequest.fromWeb(
      new Request("http://localhost/x", {
        method: "POST",
        body: brokenStream,
        duplex: "half",
      } as RequestInit),
    );
    await expect(
      Effect.runPromise(
        decodeOptionalJsonBody(Schema.Struct({ a: Schema.String })).pipe(
          Effect.provideService(HttpServerRequest.HttpServerRequest, brokenReq),
        ),
      ),
    ).rejects.toThrow("invalid body");

    // Pre-upgrade audit rows whose payload_json has unsorted keys inside arrays still verify valid.
    const legacyOrgId = await svc.createOrg("Legacy Audit Org");
    const legacyPayload = JSON.stringify({
      items: [{ z: 1, a: 2 }],
    });
    const legacyCreatedAt = new Date().toISOString();
    const legacyPrev = (
      await db.query(
        "SELECT event_hash FROM audit_events WHERE org_id=? ORDER BY audit_seq DESC LIMIT 1",
        [legacyOrgId],
      )
    ).rows[0]?.event_hash as string;
    const legacyHash = computeAuditEventHash({
      prevHash: legacyPrev,
      eventType: "org.created",
      payloadJson: legacyPayload,
      createdAt: legacyCreatedAt,
    });
    await db.query(
      "INSERT INTO audit_events(id,org_id,event_type,payload_json,prev_hash,event_hash,created_at) VALUES (?,?,?,?,?,?,?)",
      ["legacy_row_1", legacyOrgId, "org.created", legacyPayload, legacyPrev, legacyHash, legacyCreatedAt],
    );
    expect((await svc.verifyAuditChain(legacyOrgId)).valid).toBe(true);

    // toEffectWebHandler serves real requests without a registered Node abort signal.
    const customApp = new MessageLayerHttpApp(svc);
    customApp.get("/ok", (c) => c.text("ok"));
    const webHandler = toEffectWebHandler(customApp);
    const okRes = await Effect.runPromise(
      webHandler.pipe(
        Effect.provideService(
          HttpServerRequest.HttpServerRequest,
          HttpServerRequest.fromWeb(new Request("http://localhost/ok")),
        ),
      ),
    );
    expect(okRes.status).toBe(200);

    await customApp.dispose();
  });
});
