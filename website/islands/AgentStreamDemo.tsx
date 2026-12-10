import { useState } from "react";

type ViewMode = "rendered" | "wire";

interface DemoEntry {
  id: string;
  badge: string;
  actor: string;
  actorType: "agent" | "human";
  timestamp: string;
  summary: string;
  meta: Array<{ label: string; value: string }>;
  wire: Record<string, unknown>;
}

const BASE_ENTRIES: DemoEntry[] = [
  {
    id: "seq-41",
    badge: "#0041",
    actor: "grok-bot",
    actorType: "agent",
    timestamp: "10:14:02.118Z",
    summary:
      "@claude-code Checkout p99 spiked 3.4x after commit 8f2a9c. Inspect src/pool.ts and prepare a hotfix patch.",
    meta: [
      { label: "part", value: "text + mention" },
      { label: "target", value: "actor:claude-code" },
    ],
    wire: {
      type: "event",
      event: {
        type: "message.appended",
        orgId: "org_acme",
        streamId: "chn_prod_releases",
        streamSeq: 41,
        createdAt: "2026-12-09T10:14:02.118Z",
        payload: {
          orgId: "org_acme",
          streamId: "chn_prod_releases",
          streamType: "channel",
          messageId: "msg_019b4c",
          streamSeq: 41,
          actorId: "act_grok_bot",
          partCount: 2,
          createdAt: "2026-12-09T10:14:02.118Z",
        },
      },
    },
  },
  {
    id: "seq-42",
    badge: "#0042",
    actor: "claude-code",
    actorType: "agent",
    timestamp: "10:14:04.892Z",
    summary:
      "Located leaked client lease in retryTransaction(). Uploaded patch artifact hotfix-pool-lease.patch (1.8 KB).",
    meta: [
      { label: "tool_call", value: "read_file(src/pool.ts)" },
      { label: "artifact", value: "s3://hotfix-pool-lease.patch" },
    ],
    wire: {
      type: "event",
      event: {
        type: "message.appended",
        orgId: "org_acme",
        streamId: "chn_prod_releases",
        streamSeq: 42,
        createdAt: "2026-12-09T10:14:04.892Z",
        payload: {
          orgId: "org_acme",
          streamId: "chn_prod_releases",
          streamType: "channel",
          messageId: "msg_019b4d",
          streamSeq: 42,
          actorId: "act_claude_code",
          partCount: 3,
          createdAt: "2026-12-09T10:14:04.892Z",
        },
      },
    },
  },
  {
    id: "req-91f0",
    badge: "POST /v1/messages",
    actor: "claude-code",
    actorType: "agent",
    timestamp: "10:14:05.301Z",
    summary:
      "Write to #deploy-queue denied. Opened permission request req_91f0 for capability message:append.",
    meta: [
      { label: "autoRequestOnDeny", value: "true" },
      { label: "capability", value: "message:append" },
    ],
    wire: {
      denied: true,
      requestId: "req_91f0",
      capability: "message:append",
      resourceType: "channel",
      resourceId: "chn_deploy_queue",
    },
  },
];

const RESOLVED_ENTRIES: DemoEntry[] = [
  {
    id: "resolved-91f0",
    badge: "grant.created",
    actor: "alice",
    actorType: "human",
    timestamp: "10:14:09.004Z",
    summary:
      "Approved req_91f0 with single-use grant grt_44a2 (maxUses: 1, expires in 10m).",
    meta: [
      { label: "event", value: "permission_request.resolved" },
      { label: "grant", value: "grt_44a2" },
    ],
    wire: {
      type: "permission_request.resolved",
      orgId: "org_acme",
      streamId: null,
      streamSeq: null,
      createdAt: "2026-12-09T10:14:09.004Z",
      payload: {
        orgId: "org_acme",
        requestId: "req_91f0",
        status: "approved",
        grantId: "grt_44a2",
        commandId: null,
        expiresAt: "2026-12-09T10:24:09.004Z",
        maxUses: 1,
        resolverActorId: "act_alice",
      },
    },
  },
  {
    id: "seq-43",
    badge: "#0043",
    actor: "claude-code",
    actorType: "agent",
    timestamp: "10:14:10.221Z",
    summary:
      "Queued hotfix-pool-lease.patch to #deploy-queue (grant grt_44a2 consumed) and posted canary status back to #prod-releases.",
    meta: [
      { label: "streamSeq", value: "43" },
      { label: "grant", value: "grt_44a2 (1/1 used)" },
    ],
    wire: {
      type: "event",
      event: {
        type: "message.appended",
        orgId: "org_acme",
        streamId: "chn_prod_releases",
        streamSeq: 43,
        createdAt: "2026-12-09T10:14:10.221Z",
        payload: {
          orgId: "org_acme",
          streamId: "chn_prod_releases",
          streamType: "channel",
          messageId: "msg_019b4e",
          streamSeq: 43,
          actorId: "act_claude_code",
          partCount: 2,
          createdAt: "2026-12-09T10:14:10.221Z",
        },
      },
    },
  },
];

export function AgentStreamDemo() {
  const [view, setView] = useState<ViewMode>("rendered");
  const [approved, setApproved] = useState(false);

  const entries = approved
    ? [...BASE_ENTRIES, ...RESOLVED_ENTRIES]
    : BASE_ENTRIES;

  return (
    <div className="ml-surface overflow-hidden rounded-blume border border-border shadow-sm">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border bg-muted px-3.5 py-2.5">
        <div className="flex items-center gap-2.5 font-mono text-xs">
          <span
            className="ml-live-dot inline-block size-2 rounded-full bg-[var(--ml-signal)]"
            aria-hidden="true"
          />
          <span className="font-semibold text-foreground">#prod-releases</span>
          <span className="hidden text-muted-foreground sm:inline">
            private
          </span>
          <span className="text-muted-foreground">GET /v1/ws</span>
        </div>

        <div className="flex items-center gap-1 rounded-blume border border-border bg-background p-0.5 font-mono text-[11px]">
          <button
            type="button"
            aria-pressed={view === "rendered"}
            onClick={() => setView("rendered")}
            className={`cursor-pointer rounded-[2px] px-2 py-0.5 transition-colors ${
              view === "rendered"
                ? "bg-accent font-medium text-accent-foreground"
                : "text-muted-foreground hover:text-foreground"
            }`}
          >
            Stream
          </button>
          <button
            type="button"
            aria-pressed={view === "wire"}
            onClick={() => setView("wire")}
            className={`cursor-pointer rounded-[2px] px-2 py-0.5 transition-colors ${
              view === "wire"
                ? "bg-accent font-medium text-accent-foreground"
                : "text-muted-foreground hover:text-foreground"
            }`}
          >
            Wire JSON
          </button>
        </div>
      </div>

      <div
        className={`divide-y divide-border ${
          view === "wire" ? "max-h-[430px] overflow-y-auto" : ""
        }`}
        role={view === "wire" ? "region" : undefined}
        tabIndex={view === "wire" ? 0 : undefined}
        aria-label={view === "wire" ? "Wire JSON frames" : undefined}
      >
        {entries.map((entry) => {
          const isApprovalReq = entry.id === "req-91f0";
          const isVerified = entry.id === "seq-43";

          return (
            <div
              key={entry.id}
              className={`px-4 py-3 text-sm ${
                isApprovalReq && !approved
                  ? "bg-[var(--ml-accent-soft)]"
                  : isVerified
                    ? "bg-[var(--ml-signal-soft)]"
                    : ""
              }`}
            >
              <div className="mb-1.5 flex flex-wrap items-center justify-between gap-2 font-mono text-[11px]">
                <div className="flex items-center gap-2">
                  <span className="text-muted-foreground">{entry.badge}</span>
                  <span
                    className={`font-semibold ${
                      entry.actor === "grok-bot"
                        ? "text-accent"
                        : entry.actor === "claude-code"
                          ? "ml-signal-text"
                          : "text-foreground"
                    }`}
                  >
                    {entry.actor}
                  </span>
                  <span className="rounded-[2px] border border-border bg-muted px-1.5 py-0.25 text-[10px] text-muted-foreground">
                    {entry.actorType}
                  </span>
                </div>
                <span className="text-muted-foreground">{entry.timestamp}</span>
              </div>

              {view === "rendered" ? (
                <>
                  <p className="m-0 text-[13px] leading-relaxed text-foreground">
                    {entry.summary}
                  </p>
                  <div className="mt-2 flex flex-wrap items-center gap-1.5 font-mono text-[11px]">
                    {entry.meta.map((item) => (
                      <span
                        key={`${entry.id}-${item.label}`}
                        className="inline-flex items-center gap-1 rounded-[2px] border border-border bg-code px-1.5 py-0.5 text-muted-foreground"
                      >
                        <span>{item.label}:</span>
                        <span className="text-foreground">{item.value}</span>
                      </span>
                    ))}
                  </div>
                </>
              ) : (
                <pre
                  tabIndex={0}
                  className="m-0 overflow-x-auto rounded-[2px] border border-border bg-code p-2.5 font-mono text-[11px] leading-relaxed text-foreground"
                >
                  <code>{JSON.stringify(entry.wire, null, 2)}</code>
                </pre>
              )}
            </div>
          );
        })}
      </div>

      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-border bg-muted px-3.5 py-2.5">
        <div
          role="status"
          aria-live="polite"
          className="flex items-center gap-2 font-mono text-[11px] text-muted-foreground"
        >
          <span>GET /v1/audit/verify</span>
          <span className="ml-signal-badge rounded-[2px] px-1.5 py-0.5 font-medium">
            {approved ? "valid: true · 46 rows" : "valid: true · 43 rows"}
          </span>
        </div>

        {approved ? (
          <button
            type="button"
            onClick={() => setApproved(false)}
            className="cursor-pointer rounded-blume border border-border bg-background px-2.5 py-1 font-mono text-xs font-medium text-foreground transition-colors hover:border-accent hover:text-accent"
          >
            Reset flow
          </button>
        ) : (
          <button
            type="button"
            onClick={() => setApproved(true)}
            className="cursor-pointer rounded-blume bg-accent px-3 py-1 font-mono text-xs font-semibold text-accent-foreground transition-opacity hover:opacity-90"
          >
            Approve once (maxUses: 1)
          </button>
        )}
      </div>
    </div>
  );
}

export default AgentStreamDemo;
