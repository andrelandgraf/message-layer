# message-layer on Neon BaaS

Complete runnable example deploying `message-layer` on Neon's full backend stack:

| Primitive | How it is used |
|---|---|
| **Lakebase Postgres** | Primary relational store for `message-layer` (`orgs`, `channels`, `messages`, `audit_events`, `grants`) and `@neon/durable-streams` hot frames & manifests, sharing one module-scope `pg.Pool` (`max: 5`) via `attachDatabasePool(pool)`. |
| **Neon Functions** | Long-running Node.js 24 web-standard `fetch(request)` handler (`src/index.ts`) hosting the Effect HTTP API, Durable Streams mount (`/v1/stream`), Realtime sealing (`/v1/realtime/seal`), and maintenance cron route (`/internal/maintain`). |
| **Neon Object Storage** | Two private S3-compatible buckets declared in `neon.ts`: `artifacts` for `message-layer` binary blobs (`S3StorageAdapter`, `forcePathStyle: true`) and `streams` for `@neon/durable-streams` sealed immutable chunks (`createS3ChunkStorage`). |
| **Neon Durable Streams** | `@neon/durable-streams` mounted at `/v1/stream/streams/<streamId>`, acting as a best-effort post-commit per-process mirror of `message-layer` `DomainEvent`s with `message-layer` privacy authorization on reads and bounded live sessions (`expiresAt`). |
| **Neon Realtime** | Powers both cross-isolate durable-streams live fan-out (`createNeonRealtimeNotifier`) and live SQL query sealing (`POST /v1/realtime/seal` via `createRealtime` + `rawSql`) authorized through `service.assertCanReadStream`. |
| **Neon Auth** | Verifies `Authorization: Bearer <jwt>` tokens against `NEON_AUTH_JWKS_URL` using `jose` (`createRemoteJWKSet` + `jwtVerify`, `EdDSA`/`RS256`/`ES256`, issuer = `new URL(NEON_AUTH_BASE_URL).origin`, required `exp`), auto-provisions Neon Auth subjects in `neon_auth_identities`, and bounds stream sessions by `exp`. |
| **Neon Function Triggers** | Minute-cadence schedule trigger (`maintain-streams`) posting to `/internal/maintain`, verified with `parseTriggerDelivery` (`@neon/functions/triggers`) to seal hot chunks and dispatch subscription work. |

## Files

- `neon.ts` — Neon infrastructure-as-code (`@neon/config/v1`) declaring Postgres branch scaling, Auth, Realtime, Object Storage buckets, the `messagelayer` Function, and the `maintain-streams` schedule trigger.
- `src/auth.ts` — `jose` JWKS JWT verifier for Neon Auth bearer tokens.
- `src/app.ts` — `createNeonBaasApp()` wiring `message-layer`, `@neon/durable-streams`, Object Storage, Realtime sealing, Auth middleware, and maintenance.
- `src/index.ts` — Neon Function entrypoint (`export default { fetch }`) with `attachDatabasePool(pool)`.
- `src/migrate.ts` — Explicit deploy-time migration runner for `DIRECT_DATABASE_URL` that also idempotently ensures the default `message-layer` org and prints its `orgId`.
- `src/smoke.ts` — End-to-end smoke script exercising JWT auth, channel/message creation, Durable Streams replay, Realtime query sealing, and maintenance.

## Setup and deploy

```bash
cd examples/neon-baas
pnpm install

# Create or link a Neon project and pull branch environment variables
neon init
neon env pull .env.local

# Run explicit schema migrations against the direct connection string and print MESSAGE_LAYER_ORG_ID
pnpm run migrate

# Develop locally with hot reload and injected Neon env vars
pnpm run dev

# Prepare production env (.env.prod without ALLOW_HEADER_PRINCIPAL_FALLBACK) and deploy
cp .env.example .env.prod
pnpm run deploy
```

## Endpoints

- `GET /health` — Health check reporting Postgres, Durable Streams (`ready`, `mode`, `features`), Object Storage, Realtime, and Auth status (returns `503` when `ready` is false).
- `/v1/*` — Full `message-layer` HTTP API, authenticated with Neon Auth Bearer JWTs.
- `/v1/stream/streams/<streamId>?offset=-1[&live=long-poll|sse]` — Resumable `@neon/durable-streams` transport for any channel or thread, authorized by `message-layer` privacy rules with bounded live session expiry.
- `POST /v1/realtime/seal` — Issues a signed `@neon/realtime` sealed live SQL query for `{ "streamId": "<id>", "limit": 50 }` after verifying `assertCanReadStream`.
- `POST /internal/maintain` — Maintenance handler triggered by Neon Function Triggers (`parseTriggerDelivery`) or `Authorization: Bearer $CRON_SECRET`.
