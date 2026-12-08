# message-layer on Neon BaaS

Complete runnable example deploying `message-layer` on Neon's full backend stack:

| Primitive | How it is used |
|---|---|
| **Lakebase Postgres** | Primary relational store for `message-layer` (`orgs`, `channels`, `messages`, `audit_events`, `grants`) and `@neon/durable-streams` hot frames & manifests, sharing one module-scope `pg.Pool` (`max: 5`) via `attachDatabasePool(pool)`. |
| **Neon Functions** | Long-running Node.js 24 web-standard `fetch(request)` handler (`src/index.ts`) hosting the Effect HTTP API, Durable Streams mount (`/v1/stream`), and maintenance route (`/internal/maintain`). |
| **Neon Object Storage** | Two private S3-compatible buckets declared in `neon.ts`: `artifacts` for `message-layer` binary blobs (`S3StorageAdapter`, `forcePathStyle: true`) and `streams` for `@neon/durable-streams` sealed immutable chunks (`createS3ChunkStorage`). |
| **Neon Durable Streams** | `@neon/durable-streams` mounted at `/v1/stream/streams/<streamId>`, acting as a best-effort post-commit per-process mirror of `message-layer` `DomainEvent`s with `message-layer` privacy authorization on reads and bounded live sessions (`expiresAt`). |
| **Neon Realtime** | Powers cross-isolate durable-streams live fan-out (`createNeonRealtimeNotifier`) so `live=long-poll` and `live=sse` stream readers wake immediately across serverless isolates while remaining subject to `message-layer` stream authorization and session expiry. |
| **Neon Auth** | Verifies `Authorization: Bearer <jwt>` tokens against `NEON_AUTH_JWKS_URL` using `jose` (`createRemoteJWKSet` + `jwtVerify`, `EdDSA`/`RS256`/`ES256`, issuer = `new URL(NEON_AUTH_BASE_URL).origin`, required `exp`), auto-provisions Neon Auth subjects in `neon_auth_identities` under a transaction-scoped Postgres advisory lock (`pg_advisory_xact_lock`), and bounds stream sessions by `exp`. |

## Files

- `neon.ts` — Neon infrastructure-as-code (`@neon/config/v1`) declaring Postgres branch scaling, Auth, Realtime, Object Storage buckets, and the `messagelayer` Function.
- `src/env.ts` — Shared Durable Streams and Object Storage environment reader used by both `src/migrate.ts` and `src/index.ts`.
- `src/auth.ts` — `jose` JWKS JWT verifier for Neon Auth bearer tokens.
- `src/app.ts` — `createNeonBaasApp()` wiring `message-layer`, `@neon/durable-streams`, Object Storage, Realtime live fan-out, Auth middleware, and maintenance.
- `src/index.ts` — Neon Function entrypoint (`export default { fetch }`) with `attachDatabasePool(pool)`.
- `src/migrate.ts` — Explicit deploy-time migration runner for `DATABASE_URL_UNPOOLED` (falling back to `DATABASE_URL`) that also idempotently ensures the default `message-layer` org and prints its `orgId`.
- `src/smoke.ts` — End-to-end smoke script exercising JWT auth, channel/message creation, Durable Streams replay, and maintenance, cleaning up its temporary org and schema on exit.

## Setup and deploy

```bash
# Build the root message-layer package first (the example links to ../..)
pnpm install && pnpm run build

cd examples/neon-baas
pnpm install

# Create or link a Neon project and pull branch environment variables
neon init
neon env pull .env.local

# Run explicit schema migrations against the direct connection string and print MESSAGE_LAYER_ORG_ID
pnpm run migrate

# Develop locally with hot reload and injected Neon env vars
pnpm run dev

# Prepare production env (.env.prod with CRON_SECRET and without ALLOW_HEADER_PRINCIPAL_FALLBACK) and deploy
cp .env.example .env.prod
pnpm run deploy
```

## Endpoints

- `GET /health` — Health check reporting Durable Streams (`ready`, `mode`, `features`), Object Storage, Realtime, and Auth status (returns `503` when `ready` is false).
- `/v1/*` — Full `message-layer` HTTP API, authenticated with Neon Auth Bearer JWTs.
- `/v1/stream/streams/<streamId>?offset=-1[&live=long-poll|sse]` — Resumable `@neon/durable-streams` transport for any channel or thread, authorized by `message-layer` privacy rules with bounded live session expiry.
- `POST /internal/maintain` — Maintenance handler authenticated with `Authorization: Bearer $CRON_SECRET` to seal hot chunks and reclaim expired stream state (invoke on a schedule from your cron runner).
