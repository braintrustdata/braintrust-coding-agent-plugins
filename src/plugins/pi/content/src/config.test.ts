import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import { loadConfig } from "./config.ts";
import { runningPiPackage } from "./pi-package.ts";

vi.mock("./pi-package.ts", () => ({ runningPiPackage: vi.fn() }));

const ENVIRONMENT_KEYS = [
  "BRAINTRUST_PROFILE",
  "BRAINTRUST_ORG_NAME",
  "BRAINTRUST_PROJECT",
  "BRAINTRUST_ADDITIONAL_METADATA",
  "BRAINTRUST_SHOW_UI",
  "BRAINTRUST_SHOW_TRACE_LINK",
  "TRACE_TO_BRAINTRUST",
  "BT_TRACE_INVOCATION_SETTINGS",
] as const;

const originalEnvironment = new Map<string, string | undefined>();
// os.homedir() reads HOME on POSIX and USERPROFILE on Windows.
const HOME_KEYS = ["HOME", "USERPROFILE"] as const;
const originalHome = new Map<string, string | undefined>();
let home: string;
let cwd: string;

function writeJson(path: string, value: unknown): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, JSON.stringify(value));
}

beforeEach(() => {
  vi.mocked(runningPiPackage).mockReturnValue({ configDir: ".pi" });
  home = mkdtempSync(join(tmpdir(), "pi-config-home-"));
  cwd = mkdtempSync(join(tmpdir(), "pi-config-project-"));
  for (const key of HOME_KEYS) {
    originalHome.set(key, process.env[key]);
    process.env[key] = home;
  }
  for (const key of ENVIRONMENT_KEYS) {
    originalEnvironment.set(key, process.env[key]);
    delete process.env[key];
  }
});

afterEach(() => {
  rmSync(home, { recursive: true, force: true });
  rmSync(cwd, { recursive: true, force: true });
  for (const key of ENVIRONMENT_KEYS) {
    const value = originalEnvironment.get(key);
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
  for (const key of HOME_KEYS) {
    const value = originalHome.get(key);
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
});

const DEFAULT_CONFIG = {
  enabled: false,
  projectName: "pi",
  showUi: true,
  showTraceLink: true,
  profile: undefined,
  orgName: undefined,
  additionalMetadata: undefined,
  route: {
    destination: { type: "project_logs", project_name: "pi" },
    flush_mode: "flush_on_turn_end",
  },
};

describe("loadConfig", () => {
  it("defaults to disabled tracing with the daemon default profile", () => {
    expect(loadConfig(cwd)).toEqual(DEFAULT_CONFIG);
  });

  it("layers global config with project config overriding it", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: true,
      profile: "global",
      org_name: "global-org",
      project: "global-project",
      additional_metadata: { source: "global" },
    });
    writeJson(join(cwd, ".braintrust.json"), {
      profile: "project",
      project: "project-project",
      show_trace_link: false,
    });

    expect(loadConfig(cwd)).toEqual({
      enabled: true,
      profile: "project",
      orgName: "global-org",
      projectName: "project-project",
      additionalMetadata: { source: "global" },
      showUi: true,
      showTraceLink: false,
      route: {
        auth: { profile: "project", org_name: "global-org", source: "saved_profile" },
        destination: { type: "project_logs", project_name: "project-project" },
        flush_mode: "flush_on_turn_end",
        additional_metadata: { source: "global" },
      },
    });
  });

  it("merges nested project metadata and appends arrays", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: false,
      route: {
        destination: { type: "project_logs", project_name: "global" },
        additional_metadata: { nested: { a: 1, b: 2 }, list: [1, 2] },
      },
    });
    writeJson(join(cwd, ".braintrust.json"), {
      trace_to_braintrust: true,
      route: { additional_metadata: { nested: { b: 3 }, list: [4] } },
    });
    expect(loadConfig(cwd).route.additional_metadata).toEqual({
      nested: { a: 1, b: 3 },
      list: [1, 2, 4],
    });
    expect(loadConfig(cwd).enabled).toBe(true);
  });

  it("finds the shared repository file from a nested directory", () => {
    mkdirSync(join(cwd, ".git"));
    const nested = join(cwd, "src", "nested");
    mkdirSync(nested, { recursive: true });
    writeJson(join(cwd, ".braintrust.json"), { trace_to_braintrust: true, project: "repo" });
    expect(loadConfig(nested)).toMatchObject({ enabled: true, projectName: "repo" });
  });

  it("honors a legacy project opt-out without applying the legacy route", () => {
    mkdirSync(join(cwd, ".git"));
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: true,
      project: "global",
    });
    writeJson(join(cwd, ".pi", "braintrust.json"), {
      trace_to_braintrust: false,
      project: "legacy",
    });
    expect(loadConfig(cwd)).toMatchObject({ enabled: false, projectName: "global" });

    const nested = join(cwd, "src");
    mkdirSync(nested);
    writeJson(join(cwd, ".braintrust.json"), { trace_to_braintrust: true, project: "shared" });
    expect(loadConfig(nested)).toMatchObject({ enabled: false, projectName: "shared" });

    writeJson(join(cwd, ".pi", "braintrust.json"), {
      trace_to_braintrust: true,
      project: "legacy",
    });
    writeJson(join(cwd, ".braintrust.json"), { trace_to_braintrust: false, project: "shared" });
    expect(loadConfig(nested)).toMatchObject({ enabled: false, projectName: "shared" });
  });

  it("honors the host's legacy config directory and permits a managed run", () => {
    vi.mocked(runningPiPackage).mockReturnValue({ configDir: ".custom" });
    mkdirSync(join(cwd, ".git"));
    const nested = join(cwd, "src");
    writeJson(join(home, ".pi", "agent", "braintrust.json"), { trace_to_braintrust: true });
    writeJson(join(nested, ".custom", "braintrust.json"), { trace_to_braintrust: "off" });
    expect(loadConfig(nested).enabled).toBe(false);

    process.env.BT_TRACE_INVOCATION_SETTINGS = JSON.stringify({
      trace_to_braintrust: true,
      route: { destination: { type: "project_logs", project_name: "run" } },
    });
    expect(loadConfig(nested)).toMatchObject({ enabled: true });
  });

  it("appends repository plugins relative to the shared configuration and can replace user plugins", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: false,
      route: {
        destination: { type: "project_logs", project_name: "global" },
        span_plugins: ["user.mjs"],
      },
    });
    const path = join(cwd, ".braintrust.json");
    writeJson(path, {
      trace_to_braintrust: true,
      route: { span_plugins: ["scripts/project.mjs"] },
    });
    expect(loadConfig(cwd).route.span_plugins).toEqual([
      "user.mjs",
      join(cwd, "scripts/project.mjs"),
    ]);
    writeJson(path, {
      trace_to_braintrust: true,
      inherit_plugins: false,
      route: { span_plugins: ["scripts/project.mjs"] },
    });
    expect(loadConfig(cwd).route.span_plugins).toEqual([join(cwd, "scripts/project.mjs")]);
    writeJson(path, { trace_to_braintrust: true, inherit_user_plugins: false });
    expect(loadConfig(cwd).route.span_plugins).toEqual([]);
    writeJson(path, {
      trace_to_braintrust: true,
      inherit_user_plugins: true,
      inherit_plugins: false,
    });
    expect(loadConfig(cwd).route.span_plugins).toEqual(["user.mjs"]);
  });

  it("prefers a canonical route over stale top-level routing", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: true,
      profile: "stale-profile",
      org_name: "stale-org",
      project: "stale-project",
      route: {
        auth: { profile: "route-profile", org_name: "route-org" },
        destination: { type: "project_logs", project_name: "route-project" },
      },
    });

    expect(loadConfig(cwd)).toMatchObject({
      profile: "route-profile",
      orgName: "route-org",
      projectName: "route-project",
      route: {
        auth: { profile: "route-profile", org_name: "route-org" },
        destination: { type: "project_logs", project_name: "route-project" },
      },
    });
  });

  it("lets environment variables control only UI behavior, not routing or enablement", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: false,
      project: "global-project",
    });
    process.env.BRAINTRUST_PROFILE = "run";
    process.env.BRAINTRUST_ORG_NAME = "run-org";
    process.env.BRAINTRUST_PROJECT = "run-project";
    process.env.BRAINTRUST_ADDITIONAL_METADATA = '{"source":"run"}';
    process.env.TRACE_TO_BRAINTRUST = "true";
    process.env.BRAINTRUST_SHOW_UI = "0";
    process.env.BRAINTRUST_SHOW_TRACE_LINK = "no";

    expect(loadConfig(cwd)).toMatchObject({
      enabled: false,
      profile: undefined,
      orgName: undefined,
      projectName: "global-project",
      additionalMetadata: undefined,
      showUi: false,
      showTraceLink: false,
    });
  });

  it("ignores malformed files and values", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: "sometimes",
      project: [],
      additional_metadata: [],
    });

    expect(loadConfig(cwd)).toEqual(DEFAULT_CONFIG);
  });

  it("does not bypass a project opt-out when its plugin list is invalid", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), { trace_to_braintrust: true });
    writeJson(join(cwd, ".braintrust.json"), {
      trace_to_braintrust: false,
      route: { span_plugins: [null] },
    });
    expect(loadConfig(cwd).enabled).toBe(false);
    process.env.BT_TRACE_INVOCATION_SETTINGS = JSON.stringify({
      trace_to_braintrust: true,
      route: { destination: { type: "project_logs", project_name: "run" } },
    });
    expect(loadConfig(cwd).enabled).toBe(true);
  });

  it("lets project tracing override the user default, and managed runs override both", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), { trace_to_braintrust: false });
    writeJson(join(cwd, ".braintrust.json"), { trace_to_braintrust: true });
    expect(loadConfig(cwd).enabled).toBe(true);
    writeJson(join(home, ".pi", "agent", "braintrust.json"), { trace_to_braintrust: true });
    writeJson(join(cwd, ".braintrust.json"), { trace_to_braintrust: false });
    expect(loadConfig(cwd).enabled).toBe(false);
    process.env.BT_TRACE_INVOCATION_SETTINGS = JSON.stringify({
      trace_to_braintrust: true,
      route: { destination: { type: "project_logs", project_name: "run" } },
    });
    expect(loadConfig(cwd).enabled).toBe(true);
  });

  it("uses managed-run settings without replacing the agent's global file", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: true,
      profile: "global",
      project: "global-project",
    });
    process.env.BT_TRACE_INVOCATION_SETTINGS = JSON.stringify({
      trace_to_braintrust: true,
      route: {
        auth: { profile: "run", org_name: "run-org" },
        destination: { type: "project_logs", project_name: "run-project" },
      },
    });

    expect(loadConfig(cwd)).toMatchObject({
      enabled: true,
      route: {
        auth: { profile: "run", org_name: "run-org" },
        destination: { type: "project_logs", project_name: "run-project" },
      },
    });
    expect(
      JSON.parse(readFileSync(join(home, ".pi", "agent", "braintrust.json"), "utf8")).project,
    ).toBe("global-project");
  });

  it("preserves a structured persistent destination", () => {
    const destination = {
      type: "parent_span",
      components: { object_id: "object", row_id: "row", span_id: "span" },
    };
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: true,
      route: { destination, flush_mode: "flush_on_turn_end" },
    });

    expect(loadConfig(cwd).route).toMatchObject({ destination });
  });

  it("does not fall back to persistent settings for a malformed managed run", () => {
    writeJson(join(home, ".pi", "agent", "braintrust.json"), {
      trace_to_braintrust: true,
      route: { destination: { type: "project_logs", project_name: "global" } },
    });
    process.env.BT_TRACE_INVOCATION_SETTINGS = "{";

    expect(loadConfig(cwd).enabled).toBe(false);
  });
});
