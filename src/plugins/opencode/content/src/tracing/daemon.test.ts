import { beforeEach, describe, expect, it, vi } from "vite-plus/test";
import type { PluginInput } from "@opencode-ai/plugin";
import type { Event } from "@opencode-ai/sdk";

const mockState = vi.hoisted(() => ({
  logs: [] as Array<Record<string, unknown>>,
  flushes: [] as string[],
  closed: 0,
  logGate: undefined as Promise<void> | undefined,
}));

vi.mock("../runtime/daemon-client", () => ({
  DaemonClient: class {
    async log(envelope: Record<string, unknown>): Promise<boolean> {
      mockState.logs.push(envelope);
      await mockState.logGate;
      return true;
    }
    async flush(sessionId: string): Promise<boolean> {
      mockState.flushes.push(sessionId);
      return true;
    }
    async close(): Promise<void> {
      mockState.closed += 1;
    }
  },
}));

import { createDaemonTracingHooks } from "./daemon";

describe("OpenCode daemon adapter", () => {
  beforeEach(() => {
    mockState.logs.length = 0;
    mockState.flushes.length = 0;
    mockState.closed = 0;
    mockState.logGate = undefined;
  });

  it("awaits journal acknowledgement but leaves lifecycle delivery flushing to the daemon", async () => {
    const input = {
      directory: "/tmp/project",
      worktree: "/tmp/project",
    } as PluginInput;
    const hooks = createDaemonTracingHooks(
      input,
      {
        projectName: "agents",
        route: {
          destination: { type: "project_logs", project_name: "agents" },
          flush_mode: "fire_and_forget",
        },
      },
      () => {},
    );
    const handleEvent = hooks.event as (input: { event: Event }) => Promise<void>;

    let acknowledge!: () => void;
    mockState.logGate = new Promise<void>((resolve) => {
      acknowledge = resolve;
    });
    let idleForwarded = false;
    const idle = handleEvent({
      event: { type: "session.idle", properties: { sessionID: "native-session" } } as Event,
    }).then(() => {
      idleForwarded = true;
    });
    await Promise.resolve();
    expect(idleForwarded).toBe(false);
    acknowledge();
    await idle;

    mockState.logGate = undefined;
    await handleEvent({
      event: {
        type: "session.deleted",
        properties: { info: { id: "native-session" } },
      } as Event,
    });
    await handleEvent({
      event: { type: "session.error", properties: { sessionID: "native-session" } } as Event,
    });
    await handleEvent({
      event: { type: "server.instance.disposed", properties: {} } as Event,
    });

    expect(mockState.logs.map((log) => log.event)).toEqual([
      "session_start",
      "session.idle",
      "session.deleted",
      "session.error",
      "server.instance.disposed",
    ]);
    expect(mockState.logs.every((log) => log.session_id === "native-session")).toBe(true);
    expect(mockState.flushes).toHaveLength(0);
    expect(mockState.closed).toBe(1);
  });

  it("keeps native session identity across process runs and groups subagents with their parent", async () => {
    const input = { directory: "/tmp/project", worktree: "/tmp/project" } as PluginInput;
    const config = {
      projectName: "agents",
      route: { destination: { type: "project_logs", project_name: "agents" } },
    } as Parameters<typeof createDaemonTracingHooks>[1];
    const first = createDaemonTracingHooks(input, config, () => {});
    const firstEvent = first.event as (input: { event: Event }) => Promise<void>;
    await firstEvent({
      event: { type: "session.created", properties: { info: { id: "parent" } } } as Event,
    });
    await firstEvent({
      event: {
        type: "session.created",
        properties: { info: { id: "child", parentID: "parent" } },
      } as Event,
    });
    await (first["tool.execute.before"] as (input: unknown, output: unknown) => Promise<void>)(
      { sessionID: "child", callID: "tool" },
      {},
    );
    await firstEvent({
      event: {
        type: "permission.asked",
        properties: { requestID: "approval", sessionID: "child" },
      } as unknown as Event,
    });
    await firstEvent({
      event: {
        type: "permission.replied",
        properties: { requestID: "approval" },
      } as unknown as Event,
    });
    await firstEvent({
      event: { type: "session.created", properties: { info: { id: "other" } } } as Event,
    });
    expect(mockState.logs.map((log) => log.session_id)).toEqual([
      "parent",
      "parent",
      "parent",
      "parent",
      "parent",
      "other",
    ]);
    await firstEvent({
      event: {
        type: "session.deleted",
        properties: { info: { id: "child", parentID: "parent" } },
      } as Event,
    });
    await firstEvent({
      event: { type: "session.deleted", properties: { info: { id: "other" } } } as Event,
    });
    expect(mockState.logs.slice(-2).map((log) => log.session_id)).toEqual(["parent", "other"]);

    const resumed = createDaemonTracingHooks(input, config, () => {});
    await (resumed["chat.message"] as (input: unknown, output: unknown) => Promise<void>)(
      { sessionID: "parent" },
      { parts: [{ type: "text", text: "continue" }] },
    );
    expect(mockState.logs.slice(-2).map((log) => [log.event, log.session_id])).toEqual([
      ["session_start", "parent"],
      ["chat.message", "parent"],
    ]);
  });
  it("forwards only title changes from session updates, routed to the root session", async () => {
    const input = { directory: "/tmp/project", worktree: "/tmp/project" } as PluginInput;
    const config = {
      projectName: "agents",
      route: { destination: { type: "project_logs", project_name: "agents" } },
    } as Parameters<typeof createDaemonTracingHooks>[1];
    const hooks = createDaemonTracingHooks(input, config, () => {});
    const handleEvent = hooks.event as (input: { event: Event }) => Promise<void>;
    const updated = (info: Record<string, unknown>) =>
      handleEvent({
        event: {
          type: "session.updated",
          properties: { sessionID: info.id, info },
        } as unknown as Event,
      });
    const diffs = [{ file: "a.ts", before: "x".repeat(10_000), after: "y" }];
    await updated({ id: "root", title: "Fix login", summary: { diffs } });
    await updated({ id: "root", title: "Fix login", time: { updated: 2 } });
    await updated({ id: "root", title: "Fix login flow" });
    await updated({ id: "child", parentID: "root", title: "Find tests (@explore subagent)" });
    await updated({ id: "untitled" });

    expect(mockState.logs.map((log) => [log.event, log.session_id])).toEqual([
      ["session_start", "root"],
      ["session.updated", "root"],
      ["session.updated", "root"],
      ["session.updated", "root"],
    ]);
    expect(mockState.logs[1]?.payload).toEqual({
      properties: { sessionID: "root", info: { id: "root", title: "Fix login" } },
      directory: "/tmp/project",
      worktree: "/tmp/project",
    });
    expect(mockState.logs[3]?.payload).toMatchObject({
      properties: {
        sessionID: "child",
        info: { id: "child", parentID: "root", title: "Find tests (@explore subagent)" },
      },
    });

    await handleEvent({
      event: { type: "session.deleted", properties: { info: { id: "root" } } } as Event,
    });
    await updated({ id: "root", title: "Fix login flow" });
    expect(mockState.logs.at(-1)).toMatchObject({ event: "session.updated", session_id: "root" });
  });
});
