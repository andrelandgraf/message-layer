# Contributing to message-layer

## Prerequisites

- Node.js ≥ 22
- [pnpm](https://pnpm.io) (pinned in `package.json` → `packageManager`)

No Docker is required for the default local suite. Tests run against a real PGlite database, a real Effect HTTP server, and a real WebSocket server — no mocks of core systems.

## Install

```bash
pnpm install
pnpm run build
pnpm --dir examples/neon-baas install
pnpm --dir website install --frozen-lockfile
```

## Development commands

```bash
pnpm run dev                    # HTTP + WS server on http://localhost:3000
pnpm run test                   # full unit + e2e suite (no mocks)
pnpm run test:watch             # watch mode
pnpm run build                  # typecheck + emit to dist/ (includes .d.ts)
pnpm run demo:hero              # narrated in-process end-to-end demo

# Clients
pnpm run client:terminal        # interactive terminal REPL
pnpm run client:terminal:demo   # agent-kernel smoke run (no API keys required)
pnpm run client:nextjs          # Next.js web client on http://localhost:3001

# Docs site (Blume)
pnpm run docs:dev               # live docs preview
pnpm run docs:check             # doctor, strict link validation, build and audit

# Agents (require .env in agents/<name>/)
pnpm run agent:poet             # Pi poet agent daemon
pnpm run agent:assistant        # Pi assistant agent daemon
```

### Optional Postgres e2e

```bash
pnpm run test:live:neon
```

When `NEON_TEST_DATABASE_URL` is not set, the test provisions a claimable database from `neon.new`.

## Publishing to npm

Every merge to `main` automatically publishes a new version to npm and creates a matching GitHub Release via `.github/workflows/release.yml` once `verify` passes:

- **Version selection:** `scripts/release-version.ts` reads `package.json`, the npm registry packument (including unpublished `time` entries), and `v*` git tags. If `package.json#version` is higher than every released version, that exact version is published (for intentional minor or major bumps). Otherwise, the highest released version is patch-incremented (`X.Y.(Z+1)`). No release commit is pushed back to `main`.
- **Idempotency and safety:** If `HEAD` no longer matches `origin/main` (for example, when another merge landed during `verify` or an older workflow run is re-run), the release job logs a notice and skips publishing rather than shipping stale code or turning `main` red. If `HEAD` was already published on npm (matched by `gitHead`), the workflow skips `npm publish` and ensures the GitHub Release exists.
- **Authentication:** Uses npm Trusted Publishing (OIDC) with `--provenance --access public`, scoped to the `npm` GitHub Environment (restricted to `main`). Configure `neon-solutions` / `message-layer` / workflow `release.yml` / environment `npm` under **Trusted Publisher** at `https://www.npmjs.com/package/message-layer/access`.
- **Manual re-run:** Trigger `Release` via `workflow_dispatch` on `main` if a publish failed due to a transient registry outage or before Trusted Publishing was configured.

## Repository layout

```
src/
  types.ts              Effect Schema definitions, error classes, DomainEvent
  db.ts                 SqlDatabase interface + PGlite/Postgres adapters
  db-schema.ts          Core SQL schema DDL
  event-bus.ts          In-process event fan-out
  core/                 Effect v4 Context.Service domain modules + buildMessageLayerLive
  service.ts            Public barrel exporting MessageLayer facade and Effect services
  http/                 Effect HTTP router, route modules, helpers, and schemas
  http.ts               createApp() entry point
  ws.ts                 WebSocket subscription transport
  plugins.ts            Plugin runtime + all built-in plugin factories
  plugins/              Individual plugin implementations
    memory.ts
    search.ts
    webhooks.ts
    durable-streams.ts
    durable-streams-storage.ts
  config.ts             Env → ServerConfig parsing
  server-runtime.ts     startServer() — composes DB, service, HTTP, WS, plugins
  server.ts             CLI entry point
  sdk/                  HTTP client SDK (exported as message-layer/sdk)
  agent-kernel/         Pi coding-agent integration (exported as message-layer/agent-kernel)

tests/
  helpers/              Shared harness (createServiceHarness, startServer)
  unit/                 Per-function tests against real PGlite
  e2e/                  Full-stack tests across HTTP + WS + plugins

clients/
  terminal/             Interactive REPL and smoke-test runner
  nextjs/               Full web client (Better Auth, invites, attachments, approval inbox)
    components/genui/   Generative UI renderer — catalog, registry, GenuiPartView
    app/genui-demo/     Standalone demo page (no auth) at /genui-demo

agents/
  poet/                 Example Pi poet agent
  assistant/            Example Pi assistant agent

docs/
  spec/                 HTTP API spec, authentication, hero-flow narrative

website/                Blume documentation site (guides, SDK, API reference and plugins)
```

## Conventions

- **Never bypass `MessageLayer`.** HTTP, WS, the SDK, and the agent kernel all go through it. Plugins consume its `EventBus`. Direct DB access outside the class violates AGENTS.md rule #4.
- **Every mutation emits a domain event** and appends to the per-org audit log inside the same transaction. Do not split those.
- **Tests may not mock the DB, service, or HTTP app.** Use `createServiceHarness()` / `startServer()` from the helpers.
- **Privacy is enforced in the service layer**, not the HTTP layer. `assertStreamReadable` is the single source of truth.
- **Errors are typed:** `PermissionError`, `ValidationError`, `NotFoundError`. The HTTP layer maps them to 403/400/404.

## Adding a plugin

1. Create a factory function `(options?) => ServerPlugin` in `src/plugins/your-plugin.ts`.
2. Import and register it in `builtInPluginFactories` in `src/plugins.ts`.
3. Plugins receive `{ app, db, service, bus, logger, env, config, wrapFetch }` in `setup` and `registerRoutes`.
4. Subscribe to events via `ctx.bus.subscribe` or implement `onEvent` on the plugin object.
5. Add schema migrations to `plugin.schemaSql` if your plugin needs DB tables.
6. Add an e2e test in `tests/e2e/plugins.test.ts` that runs against the real HTTP app.

## Adding a service method + endpoint

1. Add the service method to the appropriate Effect service under `src/core/` and expose it on `MessageLayer` in `src/core/facade.ts` with privacy and permission checks.
2. Emit a `DomainEvent` for every state change (inside the same DB transaction as the write).
3. Wire up an Effect HTTP route in `src/http/` with an `effect/Schema` schema for the request body.
4. Add the endpoint to the HTTP API table in `README.md`, `docs/spec/http-api.md` and `website/docs/reference/`.
5. Add a unit test (service-level against PGlite) and an e2e test (HTTP-level).

## Adding a public SDK method

If you add a new HTTP endpoint that should be accessible from the SDK:

1. Add the method to `MessageLayerClient` in `src/sdk/index.ts`.
2. Export any new public types from the same file.
3. Document the method in `website/docs/sdk/` and rebuild: `pnpm run build`.
