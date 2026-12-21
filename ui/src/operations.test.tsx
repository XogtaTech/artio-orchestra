import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "./App";
import * as api from "./api";
import type { DashboardData, Job, Run } from "./types";
import { STALE_AFTER_MS } from "./useDashboard";

const job = (id: string, runtime = "PYTHON", environment = "prod"): Job => ({
  job_id: id, name: `${id} pipeline`, project_id: "finance", job_type: "batch", dependencies: [], priority: 50,
  retries: 1, extra_attributes_base64: "", enabled: true, version: 1,
  launch_spec: { runtime_type: runtime, target_environment_ref: environment, execution_mode: runtime === "PYTHON" ? "LOCAL_POD" : "REMOTE" },
});
const run = (id: string, jobId: string, status: Run["status"]): Run => ({
  run_id: id, job_id: jobId, status, project_id: "finance", correlation_id: `correlation-${id}`,
  metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [], updated_at: "2026-09-09T12:00:00Z",
});
function fixture(): DashboardData {
  return {
    calendars: [], resources: [], events: [], notifications: [], audit: [],
    environments: [{ environment_id: "prod", name: "Production cluster", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "identity-ref", serving_agents: [], endpoints: {}, version: 1 }],
    jobs: [job("ledger"), job("warehouse", "DATAFLOW", "analytics")],
    schedules: [{ project_id: "finance", job_id: "ledger", version: 1, tenant_id: "tenant", child_airflow_ref: "child-a", environment_name: "production", misfire_policy: "SKIP" }],
    runRequests: [{ request_id: "pending-1", project_id: "finance", job_id: "ledger", requested_by: "operator", requested_at: "2026-09-09T12:00:00Z", status: "PENDING" }, { request_id: "sent-1", project_id: "finance", job_id: "warehouse", requested_by: "operator", requested_at: "2026-09-09T12:00:00Z", status: "DISPATCHED" }],
    runs: [run("failed-1", "ledger", "FAILED"), run("success-1", "warehouse", "SUCCESS"), run("local-active", "ledger", "RUNNING"), run("remote-active", "warehouse", "RUNNING")],
    childHealth: { project_id: "finance", evaluated_at: "2026-09-09T12:00:00Z", stale_after_seconds: 90, healthy: 0, stale: 0, unreported: 1, children: [] },
  };
}
function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: Error) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
function project(value: string) {
  fireEvent.change(screen.getByLabelText("Project"), { target: { value } });
  fireEvent.click(screen.getByRole("button", { name: "Apply" }));
}
async function ready() {
  render(<App />);
  await screen.findByText("Connected to API");
}

beforeEach(() => {
  // Node 26 exposes an unavailable native localStorage global. Use a browser
  // Storage-shaped double, independent of Node's optional storage file flags.
  const values = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    get length() { return values.size; },
    clear: () => values.clear(), key: (index: number) => [...values.keys()][index] ?? null,
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => { values.set(key, value); },
    removeItem: (key: string) => { values.delete(key); },
  } satisfies Storage);
  vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible");
  vi.spyOn(api, "loadDashboard").mockResolvedValue(fixture());
  // All operational tests are isolated from networks, including mutations.
  vi.spyOn(globalThis, "fetch").mockRejectedValue(new Error("Unexpected network request"));
});
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });

describe("operational navigation", () => {
  it.each(["ctrlKey", "metaKey"])("opens with %s+K, traps focus, closes with Escape and restores the invoker", async (modifier) => {
    await ready();
    const trigger = screen.getByRole("button", { name: /Go to/ });
    trigger.focus();
    fireEvent.keyDown(document, { key: "k", [modifier]: true });
    const dialog = screen.getByRole("dialog", { name: "Go to page" });
    const search = within(dialog).getByRole("textbox", { name: "Search navigation" });
    expect(search).toHaveFocus();
    expect(document.querySelector(".app-shell")).toHaveAttribute("inert");
    expect(within(dialog).getAllByRole("button")).toHaveLength(12);
    fireEvent.keyDown(search, { key: "Tab", shiftKey: true });
    // Close is before the search field, so normal browser Tab takes it there;
    // the boundary trap wraps from the first control to the last result.
    const close = within(dialog).getByRole("button", { name: "Close navigation" });
    close.focus();
    fireEvent.keyDown(close, { key: "Tab", shiftKey: true });
    const audit = within(dialog).getByRole("button", { name: /Audit/ });
    expect(audit).toHaveFocus();
    fireEvent.keyDown(audit, { key: "Tab" });
    expect(close).toHaveFocus();
    fireEvent.keyDown(close, { key: "Escape" });
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(trigger).toHaveFocus();
    expect(document.querySelector(".app-shell")).not.toHaveAttribute("inert");
  });

  it("searches by label and group, supports arrows/Enter and handles no matches", async () => {
    await ready();
    fireEvent.click(screen.getByRole("button", { name: /Go to/ }));
    const search = screen.getByRole("textbox", { name: "Search navigation" });
    fireEvent.change(search, { target: { value: "nothing here" } });
    expect(screen.getByText(/No matching pages/)).toBeInTheDocument();
    fireEvent.change(search, { target: { value: " PLATFORM " } });
    expect(screen.getAllByRole("button")).toHaveLength(6);
    fireEvent.keyDown(search, { key: "ArrowDown" });
    expect(screen.getByRole("button", { name: /Airflow/ })).toHaveFocus();
    fireEvent.keyDown(document.activeElement!, { key: "ArrowUp" });
    expect(screen.getByRole("button", { name: /Audit/ })).toHaveFocus();
    search.focus();
    fireEvent.change(search, { target: { value: "audit" } });
    fireEvent.keyDown(search, { key: "Enter" });
    expect(screen.getByRole("heading", { level: 1, name: "Audit" })).toBeInTheDocument();
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });

  it("exposes all eleven pages, skip target and mobile menu/context controls", async () => {
    await ready();
    expect(screen.getByRole("link", { name: "Skip to main content" })).toHaveAttribute("href", "#main");
    expect(screen.getByRole("main")).toHaveAttribute("tabindex", "-1");
    const menu = screen.getByRole("button", { name: /Menu/ });
    fireEvent.click(menu);
    expect(menu).toHaveAttribute("aria-expanded", "true");
    const nav = screen.getByRole("navigation", { name: "Primary navigation" });
    const labels = within(nav).getAllByRole("button").map((button) => button.textContent);
    expect(labels).toHaveLength(11);
    for (const button of within(nav).getAllByRole("button")) {
      fireEvent.click(button);
      expect(button).toHaveAttribute("aria-current", "page");
    }
    expect(menu).toHaveAttribute("aria-expanded", "false");
    expect(screen.getByLabelText("Project")).toBeInTheDocument();
    expect(screen.getByLabelText("Operator")).toBeInTheDocument();
  });
});

describe("system theme only", () => {
  function expectTheme(theme: "dark" | "light") {
    expect(document.documentElement).toHaveAttribute("data-theme", theme);
    const indicator = screen.getByText(`System theme: ${theme}`);
    expect(indicator).toHaveAttribute("role", "status");
    expect(indicator).toHaveAttribute("aria-live", "polite");
    expect(indicator).toHaveAttribute("aria-atomic", "true");
    expect(indicator.tagName).toBe("SPAN");
    expect(indicator).not.toHaveAttribute("tabindex");
    expect(screen.queryByRole("button", { name: /theme/i })).not.toBeInTheDocument();
  }

  function mediaPreference(mode: "modern" | "legacy" | "throwing-modern" | "unpaired-modern") {
    type Listener = (event: MediaQueryListEvent) => void;
    const listeners = new Set<Listener>();
    const add = vi.fn((listener: Listener) => { listeners.add(listener); });
    const remove = vi.fn((listener: Listener) => { listeners.delete(listener); });
    const modernAdd = vi.fn((_type: string, listener: Listener) => {
      if (mode === "throwing-modern") throw new Error("unsupported");
      add(listener);
    });
    const modernRemove = vi.fn((_type: string, listener: Listener) => { remove(listener); });
    const media = {
      matches: false,
      addEventListener: mode === "legacy" ? undefined : modernAdd,
      removeEventListener: mode === "legacy" || mode === "unpaired-modern" ? undefined : modernRemove,
      addListener: add,
      removeListener: remove,
    };
    vi.stubGlobal("matchMedia", vi.fn(() => media));
    return {
      media, listeners, add, remove, modernAdd, modernRemove,
      change(matches: boolean) {
        media.matches = matches;
        act(() => { for (const listener of listeners) listener({ matches } as MediaQueryListEvent); });
      },
    };
  }

  it.each([
    ["dark", true, "dark"],
    ["light", false, "light"],
    ["no preference", false, "light"],
    ["unsupported color-scheme query", false, "light"],
  ] as const)("uses %s at startup", async (_setting, matches, expected) => {
    const matchMedia = vi.fn(() => ({ matches }));
    vi.stubGlobal("matchMedia", matchMedia);
    render(<App />);
    expectTheme(expected);
    expect(matchMedia).toHaveBeenCalledWith("(prefers-color-scheme: dark)");
    await screen.findByText("Connected to API");
  });

  it.each(["missing", "throws"])("defaults to light when matchMedia %s", async (mode) => {
    vi.stubGlobal("matchMedia", mode === "missing" ? undefined : vi.fn(() => { throw new Error("unavailable"); }));
    // A previous mount's dark attribute must not defeat the light fallback.
    document.documentElement.dataset.theme = "dark";
    await ready();
    expectTheme("light");
  });

  it.each([
    ["light", true, "dark"],
    ["dark", false, "light"],
    ["not-a-theme", false, "light"],
  ] as const)("ignores saved %s without reading or writing storage", async (saved, matches, expected) => {
    localStorage.setItem("artio-orchestra.theme", saved);
    const read = vi.spyOn(localStorage, "getItem");
    const write = vi.spyOn(localStorage, "setItem");
    const remove = vi.spyOn(localStorage, "removeItem");
    const clear = vi.spyOn(localStorage, "clear");
    vi.stubGlobal("matchMedia", vi.fn(() => ({ matches })));
    await ready();
    expectTheme(expected);
    cleanup();
    await ready();
    expectTheme(expected);
    expect(read).not.toHaveBeenCalled();
    expect(write).not.toHaveBeenCalled();
    expect(remove).not.toHaveBeenCalled();
    expect(clear).not.toHaveBeenCalled();
  });

  it("never accesses blocked storage during startup, system changes or context changes", async () => {
    const preference = mediaPreference("modern");
    const read = vi.spyOn(localStorage, "getItem").mockImplementation(() => { throw new Error("blocked"); });
    const write = vi.spyOn(localStorage, "setItem").mockImplementation(() => { throw new Error("blocked"); });
    await ready();
    expectTheme("light");
    preference.change(true);
    expectTheme("dark");
    await act(async () => {
      project("another-project");
      fireEvent.change(screen.getByLabelText("Operator"), { target: { value: "another-operator" } });
    });
    expectTheme("dark");
    expect(read).not.toHaveBeenCalled();
    expect(write).not.toHaveBeenCalled();
  });

  it.each(["modern", "legacy", "throwing-modern", "unpaired-modern"] as const)("reacts to changes and cleans up %s listeners on unmount/remount", async (mode) => {
    const preference = mediaPreference(mode);
    await ready();
    expectTheme("light");
    expect(preference.listeners.size).toBe(1);
    expect(preference.add).toHaveBeenCalledTimes(1);
    const listener = preference.add.mock.calls[0][0];
    if (mode === "modern") expect(preference.modernAdd).toHaveBeenCalledWith("change", listener);
    if (mode === "legacy" || mode === "unpaired-modern") expect(preference.modernAdd).not.toHaveBeenCalled();
    preference.change(true);
    expectTheme("dark");
    preference.change(false);
    expectTheme("light");
    cleanup();
    expect(preference.remove).toHaveBeenCalledTimes(1);
    expect(preference.remove).toHaveBeenCalledWith(listener);
    if (mode === "modern") {
      expect(preference.modernRemove).toHaveBeenCalledTimes(1);
      expect(preference.modernRemove).toHaveBeenCalledWith("change", listener);
    } else expect(preference.modernRemove).not.toHaveBeenCalled();
    expect(preference.listeners.size).toBe(0);
    preference.change(true);
    expect(document.documentElement).toHaveAttribute("data-theme", "light");
    await ready();
    expectTheme("dark");
    expect(preference.listeners.size).toBe(1);
    // Even an already queued callback from the old mount must be inert.
    act(() => { listener({ matches: false } as MediaQueryListEvent); });
    expectTheme("dark");
    cleanup();
    expect(preference.listeners.size).toBe(0);
    expect(preference.remove).toHaveBeenCalledTimes(2);
  });

  it("keeps the system preference when both listener APIs throw", async () => {
    const preference = mediaPreference("throwing-modern");
    preference.media.matches = true;
    preference.add.mockImplementation(() => { throw new Error("unsupported"); });
    await ready();
    expectTheme("dark");
    expect(preference.add).toHaveBeenCalledTimes(1);
    expect(preference.listeners.size).toBe(0);
    expect(() => cleanup()).not.toThrow();
  });

  it.each(["modern", "legacy"] as const)("tolerates throwing %s cleanup and ignores late events", async (mode) => {
    const preference = mediaPreference(mode);
    preference.remove.mockImplementation(() => { throw new Error("unavailable"); });
    await ready();
    const listener = preference.add.mock.calls[0][0];
    expect(() => cleanup()).not.toThrow();
    expect(preference.remove).toHaveBeenCalledTimes(1);
    expect(preference.remove).toHaveBeenCalledWith(listener);
    preference.change(true);
    expect(document.documentElement).toHaveAttribute("data-theme", "light");
  });
});

describe("attention and filters", () => {
  it("uses real counts and navigates to failed runs, pending requests and child reports", async () => {
    await ready();
    expect(screen.getByRole("button", { name: /Failed runs\s*1/ })).toBeInTheDocument();
    expect(screen.getByText(/Counts are not an SLA/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /Failed runs\s*1/ }));
    expect(screen.getByLabelText("Filter by status")).toHaveValue("FAILED");
    expect(screen.getByText("failed-1")).toBeInTheDocument();
    expect(screen.queryByText("success-1")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Overview" }));
    fireEvent.click(screen.getByRole("button", { name: /Pending requests\s*1/ }));
    expect(screen.getByText("pending-1")).toBeInTheDocument();
    expect(screen.queryByText("sent-1")).not.toBeInTheDocument();
    expect(screen.getByLabelText("Filter by status")).toHaveValue("PENDING");
    fireEvent.click(screen.getByRole("button", { name: "Overview" }));
    fireEvent.click(screen.getByRole("button", { name: /Unreported children\s*1/ }));
    expect(screen.getByRole("heading", { name: "Child Airflow topology" })).toBeInTheDocument();
  });

  it("shows actual zero counts without asserting healthy service", async () => {
    const data = fixture(); data.runs = []; data.runRequests = []; data.childHealth.unreported = 0;
    vi.mocked(api.loadDashboard).mockResolvedValue(data);
    await ready();
    expect(screen.getByRole("button", { name: /Failed runs\s*0/ })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Pending requests\s*0/ })).toBeInTheDocument();
    expect(screen.queryByText("Registry available")).not.toBeInTheDocument();
  });

  it.each(["LEDGER", "ledger pipeline", "python", "prod", "Production cluster"])("searches jobs by %s", async (query) => {
    await ready(); fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    fireEvent.change(screen.getByLabelText("Search jobs"), { target: { value: ` ${query} ` } });
    expect(screen.getByText("ledger pipeline")).toBeInTheDocument();
    expect(screen.queryByText("warehouse pipeline")).not.toBeInTheDocument();
    expect(screen.getByText("1 of 2 jobs")).toBeInTheDocument();
  });

  it("offers a distinct job no-match state and clear action without changing run eligibility", async () => {
    await ready(); fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    expect(screen.getAllByRole("button", { name: "Run now" })).toHaveLength(1);
    fireEvent.change(screen.getByLabelText("Search jobs"), { target: { value: "nonexistent" } });
    expect(screen.getByText(/No jobs match your search/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Clear search" }));
    expect(screen.getByText("2 of 2 jobs")).toBeInTheDocument();
  });

  it("combines run filters, clears no matches, and preserves cancellation eligibility", async () => {
    await ready(); fireEvent.click(screen.getByRole("button", { name: "Runs" }));
    expect(screen.getAllByRole("button", { name: "Cancel run" })).toHaveLength(1);
    expect(screen.getAllByRole("button", { name: "Cancel request" })).toHaveLength(1);
    fireEvent.change(screen.getByLabelText("Filter by status"), { target: { value: "FAILED" } });
    fireEvent.change(screen.getByLabelText("Filter by job"), { target: { value: "warehouse" } });
    fireEvent.change(screen.getByLabelText("Search runs"), { target: { value: "correlation-failed" } });
    expect(screen.getByText(/No runs match these filters/)).toBeInTheDocument();
    expect(screen.getByText("No requests match these filters.")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Clear filters" }));
    expect(screen.getByText("4 of 4 runs · 2 of 2 requests")).toBeInTheDocument();
    expect(screen.getByLabelText("Filter by status")).toHaveValue("");
    expect(screen.getByLabelText("Filter by job")).toHaveValue("");
    expect(screen.getByLabelText("Search runs")).toHaveValue("");
  });

  it("retains two-step mutation confirmation and releases busy controls after snapshot refresh", async () => {
    const cancel = vi.spyOn(api, "cancelRunRequest").mockResolvedValue(undefined);
    await ready(); fireEvent.click(screen.getByRole("button", { name: "Runs" }));
    fireEvent.click(screen.getByRole("button", { name: "Cancel request" }));
    expect(cancel).not.toHaveBeenCalled();
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Confirm cancel" })); });
    expect(cancel).toHaveBeenCalledWith("finance", "artio-orchestra-ui", "pending-1");
    // A read may still report pending; the control must not stay busy forever.
    expect(screen.getByRole("button", { name: "Cancel request" })).toBeEnabled();
    const enable = vi.spyOn(api, "setJobEnabled").mockResolvedValue({ ...fixture().jobs[0], enabled: false });
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    fireEvent.click(screen.getAllByRole("button", { name: "Disable" })[0]);
    expect(enable).not.toHaveBeenCalled();
    const next = fixture(); next.jobs[0].enabled = false;
    vi.mocked(api.loadDashboard).mockResolvedValue(next);
    await act(async () => { fireEvent.click(screen.getByRole("button", { name: "Confirm disable" })); });
    expect(screen.getByRole("button", { name: "Enable" })).toBeEnabled();
  });
});

describe("request freshness and isolation", () => {
  it("reports checking, unavailable and recovery based on requests without leaking errors", async () => {
    const request = deferred<DashboardData>();
    vi.mocked(api.loadDashboard).mockReturnValueOnce(request.promise);
    render(<App />);
    expect(screen.getByText("Checking API…")).toBeInTheDocument();
    await act(async () => request.reject(new Error("secret provider account")));
    expect(screen.getByText("API unavailable")).toBeInTheDocument();
    expect(screen.queryByText(/secret provider/)).not.toBeInTheDocument();
    expect(screen.getByText("No successful update yet")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await screen.findByText("Connected to API");
    expect(screen.getByText(/Last updated/)).toBeInTheDocument();
  });

  it("retains data with an explicit stale warning after background failure and recovers", async () => {
    vi.useFakeTimers();
    render(<App />);
    await act(async () => {});
    vi.mocked(api.loadDashboard).mockRejectedValueOnce(new Error("offline"));
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(screen.getByText("Stale data")).toBeInTheDocument();
    expect(screen.getByText(/Showing the last successful snapshot/)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Needs attention" })).toBeInTheDocument();
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(screen.getByText("Connected to API")).toBeInTheDocument();
    expect(screen.queryByText(/Showing the last successful snapshot/)).not.toBeInTheDocument();
  });

  it("marks an old snapshot stale during a stalled request, and does not stack polls", async () => {
    vi.useFakeTimers(); render(<App />); await act(async () => {});
    vi.mocked(api.loadDashboard).mockReturnValue(new Promise(() => {}));
    await act(async () => { await vi.advanceTimersByTimeAsync(STALE_AFTER_MS); });
    expect(screen.getByText("Stale data")).toBeInTheDocument();
    expect(api.loadDashboard).toHaveBeenCalledTimes(2);
  });

  it("does no requests while hidden, including initial/manual refresh, then resumes polling", async () => {
    vi.useFakeTimers();
    const visibility = vi.spyOn(document, "visibilityState", "get").mockReturnValue("hidden");
    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(api.loadDashboard).not.toHaveBeenCalled();
    visibility.mockReturnValue("visible");
    await act(async () => { fireEvent(document, new Event("visibilitychange")); });
    expect(api.loadDashboard).toHaveBeenCalledTimes(1);
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(api.loadDashboard).toHaveBeenCalledTimes(2);
    visibility.mockReturnValue("hidden");
    fireEvent(document, new Event("visibilitychange"));
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(api.loadDashboard).toHaveBeenCalledTimes(2);
  });

  it.each(["resolve", "reject"] as const)("ignores a superseded project request that later %ss", async (settle) => {
    await ready();
    const old = deferred<DashboardData>(); const latest = deferred<DashboardData>();
    vi.mocked(api.loadDashboard).mockReturnValueOnce(old.promise).mockReturnValueOnce(latest.promise);
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    project("new-project");
    expect(screen.queryByRole("heading", { name: "Needs attention" })).not.toBeInTheDocument();
    expect(screen.getByText("No successful update yet")).toBeInTheDocument();
    await act(async () => { if (settle === "resolve") old.resolve(fixture()); else old.reject(new Error("old failure")); });
    expect(screen.getByText("Checking API…")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Needs attention" })).not.toBeInTheDocument();
    const next = fixture(); next.jobs = [job("new-only")];
    await act(async () => latest.resolve(next));
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    expect(screen.getByText("new-only pipeline")).toBeInTheDocument();
    expect(screen.queryByText("ledger pipeline")).not.toBeInTheDocument();
  });

  it("ignores an old failure after a newer success in the same project", async () => {
    await ready();
    const old = deferred<DashboardData>();
    vi.mocked(api.loadDashboard).mockReturnValueOnce(old.promise).mockResolvedValueOnce(fixture());
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await screen.findByText("Connected to API");
    await act(async () => old.reject(new Error("superseded")));
    expect(screen.getByText("Connected to API")).toBeInTheDocument();
    expect(screen.queryByText("Stale data")).not.toBeInTheDocument();
  });

  it("ignores an older successful snapshot after a newer success", async () => {
    await ready();
    const old = deferred<DashboardData>(); const latest = fixture(); latest.jobs = [job("latest")];
    vi.mocked(api.loadDashboard).mockReturnValueOnce(old.promise).mockResolvedValueOnce(latest);
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    await screen.findByText("Connected to API");
    await act(async () => old.resolve(fixture()));
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    expect(screen.getByText("latest pipeline")).toBeInTheDocument();
    expect(screen.queryByText("ledger pipeline")).not.toBeInTheDocument();
  });

  it("clears old operator data immediately and does not retain it on new-context failure", async () => {
    await ready(); fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    vi.mocked(api.loadDashboard).mockRejectedValueOnce(new Error("unauthorized"));
    fireEvent.change(screen.getByLabelText("Operator"), { target: { value: "different" } });
    expect(screen.queryByText("ledger pipeline")).not.toBeInTheDocument();
    await screen.findByText("API unavailable");
    expect(screen.queryByText("ledger pipeline")).not.toBeInTheDocument();
    expect(screen.queryByText("Stale data")).not.toBeInTheDocument();
  });

  it("retains filter state across successful polling and cleans polling up on unmount", async () => {
    vi.useFakeTimers(); const view = render(<App />); await act(async () => {});
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    fireEvent.change(screen.getByLabelText("Search jobs"), { target: { value: "ledger" } });
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000); });
    expect(screen.getByLabelText("Search jobs")).toHaveValue("ledger");
    view.unmount();
    await act(async () => { await vi.advanceTimersByTimeAsync(60_000); });
    expect(api.loadDashboard).toHaveBeenCalledTimes(2);
  });
});