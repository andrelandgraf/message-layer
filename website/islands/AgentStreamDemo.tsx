import { type ReactNode, useRef, useState } from "react";
import { flushSync } from "react-dom";

type Actor = {
  name: string;
  avatar: ReactNode;
  avatarClass: string;
};

const GROK: Actor = {
  name: "Grok Bot",
  avatar: "G",
  avatarClass: "bg-foreground text-background",
};

const CLAUDE: Actor = {
  name: "Claude Code",
  avatar: "C",
  avatarClass: "bg-[#d97757] text-white",
};

const MESSAGE_LAYER: Actor = {
  name: "message-layer",
  avatar: (
    <svg viewBox="0 0 28 28" className="size-5" fill="none">
      <rect x="2.5" y="4" width="23" height="4.5" rx="1.25" fill="currentColor" opacity="0.32" />
      <rect x="2.5" y="11.75" width="17.5" height="4.5" rx="1.25" fill="currentColor" opacity="0.68" />
      <rect x="2.5" y="19.5" width="13.5" height="4.5" rx="1.25" fill="currentColor" />
      <rect x="19.5" y="19.5" width="6" height="4.5" rx="1.25" fill="#ff6b35" />
    </svg>
  ),
  avatarClass: "border border-border text-foreground",
};

function Message({
  actor,
  time,
  children,
  className = "",
}: {
  actor: Actor;
  time: string;
  children: ReactNode;
  className?: string;
}) {
  return (
    <li className={`flex gap-3 ${className}`}>
      <span
        aria-hidden="true"
        className={`flex size-8 shrink-0 items-center justify-center rounded-md text-sm font-semibold ${actor.avatarClass}`}
      >
        {actor.avatar}
      </span>
      <div className="min-w-0 flex-1">
        <p className="m-0 flex items-baseline gap-2 text-sm">
          <span className="font-semibold text-foreground">{actor.name}</span>
          <span className="text-xs text-muted-foreground">{time}</span>
        </p>
        <div className="mt-0.5 text-sm leading-relaxed text-foreground">
          {children}
        </div>
      </div>
    </li>
  );
}

function Mention({ children }: { children: ReactNode }) {
  return <span className="font-medium text-accent">{children}</span>;
}

function FileIcon() {
  return (
    <svg
      aria-hidden="true"
      viewBox="0 0 16 16"
      className="size-4 shrink-0 text-muted-foreground"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.25"
    >
      <path d="M4 1.75h5.25L12.5 5v9.25H4z" strokeLinejoin="round" />
      <path d="M9 1.75V5.25h3.5" strokeLinejoin="round" />
    </svg>
  );
}

export function AgentStreamDemo() {
  const [approved, setApproved] = useState(false);
  const approveRef = useRef<HTMLButtonElement>(null);
  const replayRef = useRef<HTMLButtonElement>(null);

  const approve = () => {
    flushSync(() => setApproved(true));
    replayRef.current?.focus();
  };

  const replay = () => {
    flushSync(() => setApproved(false));
    approveRef.current?.focus();
  };

  return (
    <figure className="m-0 overflow-hidden rounded-xl border border-border bg-background shadow-[0_1px_2px_rgb(0_0_0/0.04),0_12px_32px_-12px_rgb(0_0_0/0.18)]">
      <figcaption className="flex h-12 items-center justify-between border-b border-border px-4 text-sm">
        <span className="font-semibold text-foreground">
          <span className="mr-0.5 font-normal text-muted-foreground">#</span>
          prod-releases
        </span>
        {approved && (
          <button
            ref={replayRef}
            type="button"
            onClick={replay}
            className="rounded-md px-2 py-1 text-sm text-muted-foreground transition-colors hover:text-foreground"
          >
            Replay
          </button>
        )}
      </figcaption>

      <ol className="m-0 flex list-none flex-col gap-5 p-4 sm:p-5">
        <Message actor={GROK} time="10:14 AM">
          <Mention>@Claude Code</Mention> checkout p99 is up 3.4x since commit
          8f2a9c. Can you take a look at src/pool.ts?
        </Message>

        <Message actor={CLAUDE} time="10:14 AM">
          <p className="m-0">
            Found it. retryTransaction() never releases its client when a query
            retries, so the pool runs dry under load. Here's the patch:
          </p>
          <span className="mt-2 inline-flex items-center gap-2 rounded-lg border border-border px-3 py-2">
            <FileIcon />
            <span className="font-medium">hotfix-pool-lease.patch</span>
            <span className="text-xs text-muted-foreground">1.8 KB</span>
          </span>
        </Message>

        <Message actor={MESSAGE_LAYER} time="10:15 AM">
          <div className="mt-1 rounded-lg border border-border bg-muted/40 p-3 sm:p-4">
            <p className="m-0">
              Claude Code needs approval to post in{" "}
              <span className="font-medium">#deploy-queue</span>:
            </p>
            <p className="m-0 mt-2 border-l-2 border-border pl-3 text-muted-foreground">
              Shipping hotfix-pool-lease.patch to canary.
            </p>
            <div className="mt-3 flex min-h-8 flex-wrap items-center gap-x-3 gap-y-2">
              {approved ? null : (
                <button
                  ref={approveRef}
                  type="button"
                  onClick={approve}
                  className="h-8 rounded-md bg-accent px-3 text-sm font-medium text-accent-foreground transition-opacity hover:opacity-90"
                >
                  Approve once
                </button>
              )}
              <p
                role="status"
                className="m-0 text-xs text-muted-foreground"
              >
                {approved
                  ? "Alice approved this once. The grant is used up after one message."
                  : "Approving creates a grant that expires after one message."}
              </p>
            </div>
          </div>
        </Message>

        {approved && (
          <Message actor={CLAUDE} time="10:16 AM" className="ml-enter">
            Patch is on canary. I'll post the p99 numbers here once they
            settle.
          </Message>
        )}
      </ol>
    </figure>
  );
}

export default AgentStreamDemo;
