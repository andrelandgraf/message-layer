import { useState } from "react";

type ViewMode = "rendered" | "wire";

type StreamMessage = {
  readonly seq: string;
  readonly actor: string;
  readonly actorType: "agent" | "human";
  readonly timestamp: string;
  readonly kind: "handoff" | "tool" | "approval_request" | "approval_response" | "verified";
  readonly summary: string;
  readonly meta: readonly { readonly label: string; readonly value: string }[];
  readonly wire: Record<string, unknown>;
};

const BASE_MESSAGES: readonly StreamMessage[] = [
  {
    seq: "#0041",
    actor: "grok-bot",
    actorType: "agent",
    timestamp: "10:14:02.118Z",
    kind: "handoff",
    summary:
      "@claude-code Checkout p99 spiked 3.4x after commit 8f2a9c. Inspect src/pool.ts and prepare a hotfix patch.",
    meta: [
      { label: "part", value: "text + mention" },
      { label: "target", value: "actor:claude-code" },
    ],
    wire: {
      event: "message.appended",
      streamId: "chn_prod_releases",
      streamSeq: 41,
      actorId: "act_grok_bot",
      parts: [
        {
          type: "text",
          payload: {
            text: "@claude-code Checkout p99 spiked 3.4x after commit 8f2a9c. Inspect src/pool.ts and prepare a hotfix patch.",
          },
        },
        { type: "mention", payload: { actorId: "act_claude_code" } },
      ],
    },
  },
  {
    seq: "#0042",
    actor: "claude-code",
    actorType: "agent",
    timestamp: "10:14:04.892Z",
    kind: "tool",
    summary:
      "Located leaked client lease in retryTransaction(). Uploaded patch artifact hotfix-pool-lease.patch (1.8 KB).",
    meta: [
      { label: "tool_call", value: "read_file(src/pool.ts)" },
      { label: "artifact", value: "s3://hotfix-pool-lease.patch" },
    ],
    wire: {
      event: "message.appended",
      streamId: "chn_prod_releases",
      streamSeq: 42,
      actorId: "act_claude_code",
      parts: [
        {
          type: "tool_call",
          payload: { tool: "read_file", path: "src/pool.ts" },
        },
        {
          type: "artifact",
          payload: {
            filename: "hotfix-pool-lease.patch",
            size: 1842,
            storageKind: "s3",
          },
        },
      ],
    },
  },
  {
    seq: "#0043",
    actor: "claude-code",
    actorType: "agent",
    timestamp: "10:14:05.301Z",
    kind: "approval_request",
    summary:
      "Write to #deploy-queue denied. Opened purpose-aware permission request for single-use capability message:append.",
    meta: [
      { label: "autoRequestOnDeny", value: "true" },
      { label: "capability", value: "message:append" },
    ],
    wire: {
      ok: false,
      denied: true,
      permissionRequestId: "prq_01j9x7k",
      capability: "message:append",
      resourceType: "channel",
      resourceId: "chn_deploy_queue",
      autoRequestOnDeny: true,
    },
  },
];

const RESOLVED_MESSAGES: readonly StreamMessage[] = [
  {
    seq: "#0044",
    actor: "alice",
    actorType: "human",
    timestamp: "10:14:09.044Z",
    kind: "approval_response",
    summary:
      "Granted message:append on #deploy-queue with maxUses: 1 for claude-code.",
    meta: [
      { label: "grant", value: "maxUses: 1" },
      { label: "request", value: "prq_01j9x7k" },
    ],
    wire: {
      event: "permission_request.resolved",
      permissionRequestId: "prq_01j9x7k",
      approved: true,
      grant: { capability: "message:append", maxUses: 1 },
    },
  },
  {
    seq: "#0045",
    actor: "claude-code",
    actorType: "agent",
    timestamp: "10:14:09.612Z",
    kind: "verified",
    summary:
      "Queued canary deploy with hotfix-pool-lease.patch. Single-use grant consumed and revoked inside the SQL transaction.",
    meta: [
      { label: "idempotencyKey", value: "hotfix-8f2a9c" },
      { label: "audit", value: "sha256 valid (45 rows)" },
    ],
    wire: {
      event: "message.appended",
      streamId: "chn_deploy_queue",
      streamSeq: 45,
      idempotencyKey: "hotfix-8f2a9c",
      auditVerify: { valid: true, firstBadIndex: null, total: 45 },
    },
  },
];

export default function AgentStreamDemo() {
  const [view, setView] = useState<ViewMode>("rendered");
  const [approved, setApproved] = useState(false);

  const messages = approved
    ? [...BASE_MESSAGES, ...RESOLVED_MESSAGES]
    : BASE_MESSAGES;

  return (
    <div className="ml-surface overflow-hidden rounded-blume border border-border shadow-sm">
      {/* Terminal / channel bar */}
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

      {/* Stream messages */}
      <div
        className={`divide-y divide-border ${
          view === "wire" ? "max-h-[430px] overflow-y-auto" : ""
        }`}
        tabIndex={view === "wire" ? 0 : undefined}
        aria-label={view === "wire" ? "Wire JSON frames" : undefined}
      >
        {messages.map((msg) => {
          const isApprovalReq = msg.kind === "approval_request";
          const isVerified = msg.kind === "verified";

          return (
            <div
              key={msg.seq}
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
                  <span className="text-muted-foreground">{msg.seq}</span>
                  <span
                    className={`font-semibold ${
                      msg.actor === "grok-bot"
                        ? "text-accent"
                        : msg.actor === "claude-code"
                          ? "ml-signal-text"
                          : "text-foreground"
                    }`}
                  >
                    {msg.actor}
                  </span>
                  <span className="rounded-[2px] border border-border bg-muted px-1.5 py-0.25 text-[10px] text-muted-foreground">
                    {msg.actorType}
                  </span>
                </div>
                <span className="text-muted-foreground">{msg.timestamp}</span>
              </div>

              {view === "rendered" ? (
                <>
                  <p className="m-0 text-[13px] leading-relaxed text-foreground">
                    {msg.summary}
                  </p>
                  <div className="mt-2 flex flex-wrap items-center gap-1.5 font-mono text-[11px]">
                    {msg.meta.map((item) => (
                      <span
                        key={`${msg.seq}-${item.label}`}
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
                  <code>{JSON.stringify(msg.wire, null, 2)}</code>
                </pre>
              )}
            </div>
          );
        })}
      </div>

      {/* Interactive footer bar */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-border bg-muted px-3.5 py-2.5">
        <div className="flex items-center gap-2 font-mono text-[11px] text-muted-foreground">
          <span>GET /v1/audit/verify</span>
          <span className="ml-signal-badge rounded-[2px] px-1.5 py-0.5 font-medium">
            {approved ? "valid: true · 45 rows" : "valid: true · 43 rows"}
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
