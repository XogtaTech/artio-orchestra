import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App, buildDependency, buildEventTriggers, repeatable } from "./App";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("Artio Orchestra dashboard", () => {
  it("loads project registry and persisted run data", async () => {
    const responses = [
      [],
      [],
      [],
      [{ environment_id: "finance-prod", name: "Finance", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: { airflow_ui: "https://airflow.finance.example" }, version: 1 }],
      [{ job_id: "daily-ledger", name: "Daily ledger", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 50, extra_attributes_base64: "", enabled: true, version: 1 }],
      [{ project_id: "finance", job_id: "daily-ledger", version: 1, tenant_id: "xogta", child_airflow_ref: "finance-child", environment_name: "production", time_trigger: { time_zone: "UTC", cron: "0 9 * * 1-5", run_times: [] }, dependencies: [], dependency_logic: "ALL", local_trigger_details: {}, actions: [], misfire_policy: "SKIP" }],
      [{ request_id: "request-1", project_id: "finance", job_id: "daily-ledger", requested_by: "operator@example.com", requested_at: "2026-07-31T12:59:00Z", status: "PENDING" }],
      [{ project_id: "finance", job_id: "daily-ledger", run_id: "run-1", correlation_id: "dispatch-1", status: "SUCCESS", started_at: "2026-07-31T13:00:00Z", ended_at: "2026-07-31T13:00:01Z", duration_ms: 1000, exit_code: 0, metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [], updated_at: "2026-07-31T13:00:01Z" }],
      [],
      [],
      { project_id: "finance", evaluated_at: new Date().toISOString(), stale_after_seconds: 90, healthy: 1, stale: 0, unreported: 0, children: [{ project_id: "finance", child_airflow_ref: "finance-child", status: "HEALTHY", agent_id: "heartbeat-agent", reported_at: "2000-01-01T00:00:00Z", airflow_version: "3.2.2", executor: "KubernetesExecutor", triggerer_enabled: true, generic_dag_version: "1.0.0" }] },
    ];
    vi.spyOn(globalThis, "fetch").mockImplementation(async () => new Response(JSON.stringify(responses.shift()), { status: 200, headers: { "Content-Type": "application/json" } }));

    render(<App />);

    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByText("Daily ledger")).toBeInTheDocument());
    expect(document.title).toBe("Jobs · Artio Orchestra Orchestration");
    fireEvent.click(screen.getByRole("link", { name: "Artio Orchestra home" }));
    expect(document.title).toBe("Overview · Artio Orchestra Orchestration");
    expect(screen.getByText("✓ Success")).toBeInTheDocument();
    expect(screen.getByText("1 enabled")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Airflow" }));
    expect(document.title).toBe("Airflow · Artio Orchestra Orchestration");
    expect(screen.getByRole("heading", { name: "finance-child" })).toBeInTheDocument();
    expect(screen.getByText("artio_orchestra_generic · v1.0.0")).toBeInTheDocument();
    expect(screen.getByText("agent-a")).toBeInTheDocument();
    expect(screen.getByText("heartbeat-agent")).toBeInTheDocument();
    expect(screen.getByText("● Healthy")).toBeInTheDocument();
    expect(screen.getByText("3.2.2")).toBeInTheDocument();
    expect(screen.getByText("Python")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Open Airflow UI" })).toHaveAttribute("href", "https://airflow.finance.example");
    fireEvent.click(screen.getByRole("button", { name: "Runs" }));
    expect(screen.getByText("request-1")).toBeInTheDocument();
    expect(screen.getByText("Pending", { selector: "span" })).toBeInTheDocument();
  });

  it("authors managed runtimes with provider target fields", async () => {
    const environments = [
      { environment_id: "finance-k8s", name: "Finance Kubernetes", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
      { environment_id: "finance-gcp", name: "Finance GCP", kind: "CLOUD_PROJECT", project_id: "finance", region: "us-central1", runtime_identity_ref: "gke-wi:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ ...created, project_id: "finance", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      const path = String(input);
      const body = path.includes("/environments") ? environments : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New job" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New job" }));

    const runtime = screen.getByLabelText("Runtime") as HTMLSelectElement;
    expect(runtime.options).toHaveLength(15);
    expect(Array.from(runtime.options).map((option) => option.value)).toEqual(expect.arrayContaining(["DATABRICKS", "EMR", "DATAPROC", "AZURE_SYNAPSE", "LAMBDA", "GLUE", "DATAFLOW", "CLOUD_FUNCTION", "AZURE_FUNCTIONS"]));
    fireEvent.change(runtime, { target: { value: "DATAFLOW" } });

    expect(screen.queryByLabelText("Container image")).not.toBeInTheDocument();
    const target = screen.getByLabelText("Target environment") as HTMLSelectElement;
    expect(Array.from(target.options).map((option) => option.value)).toEqual(["", "finance-gcp"]);
    fireEvent.change(target, { target: { value: "finance-gcp" } });
    fireEvent.change(screen.getByLabelText("Job ID"), { target: { value: "daily-dataflow" } });
    fireEvent.change(screen.getByLabelText("Display name"), { target: { value: "Daily Dataflow" } });
    fireEvent.change(screen.getByLabelText("GCP project ID"), { target: { value: "finance-prod" } });
    fireEvent.change(screen.getByLabelText("Location"), { target: { value: "us-central1" } });
    fireEvent.change(screen.getByLabelText("Flex Template launch body"), { target: { value: '{"launchParameter":{"jobName":"daily-dataflow","containerSpecGcsPath":"gs://templates/ledger.json"}}' } });
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(created).toBeDefined());
    expect(created).toMatchObject({
      job_id: "daily-dataflow",
      name: "Daily Dataflow",
      launch_spec: {
        runtime_type: "DATAFLOW",
        target_environment_ref: "finance-gcp",
        execution_mode: "REMOTE",
        command: [],
        target_ref: {
          project_id: "finance-prod",
          location: "us-central1",
          body: '{"launchParameter":{"jobName":"daily-dataflow","containerSpecGcsPath":"gs://templates/ledger.json"}}',
        },
      },
    });
  });

  it("groups run history by target environment", async () => {
    const environments = [
      { environment_id: "finance-prod", name: "Finance production", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
      { environment_id: "finance-gcp", name: "Finance analytics", kind: "CLOUD_PROJECT", project_id: "finance", region: "us-central1", runtime_identity_ref: "gke-wi:finance", serving_agents: ["agent-b"], endpoints: {}, version: 1 },
    ];
    const jobs = [
      { job_id: "daily-ledger", name: "Daily ledger", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 50, extra_attributes_base64: "", enabled: true, version: 1 },
      { job_id: "ledger-rollup", name: "Ledger rollup", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "DATAFLOW", target_environment_ref: "finance-gcp", execution_mode: "REMOTE" }, dependencies: [], priority: 10, extra_attributes_base64: "", enabled: true, version: 1 },
    ];
    const run = (runId: string, jobId: string, status: string) => ({ project_id: "finance", job_id: jobId, run_id: runId, correlation_id: `dispatch-${runId}`, status, started_at: "2026-07-31T13:00:00Z", ended_at: "2026-07-31T13:00:02Z", duration_ms: 2000, exit_code: status === "FAILED" ? 1 : 0, metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [], updated_at: "2026-07-31T13:00:02Z" });
    const runs = [run("run-1", "daily-ledger", "SUCCESS"), run("run-2", "daily-ledger", "FAILED"), run("run-3", "ledger-rollup", "RUNNING"), run("run-4", "retired-job", "SUCCESS"), run("run-5", "daily-ledger", "RUNNING")];
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const path = String(input);
      const body = path.includes("/environments") ? environments : path.includes("/jobs") ? jobs : path.includes("/runs?") ? runs : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Runs" }));
    await waitFor(() => expect(screen.getByRole("heading", { name: "Finance production" })).toBeInTheDocument());

    const production = screen.getByRole("heading", { name: "Finance production" }).closest("section") as HTMLElement;
    expect(within(production).getByText("K8s Cluster · us-east-1")).toBeInTheDocument();
    expect(within(production).getByText("✓ 1")).toBeInTheDocument();
    expect(within(production).getByText("× 1")).toBeInTheDocument();
    expect(within(production).getByText("3 total")).toBeInTheDocument();
    expect(within(production).getByText("run-1")).toBeInTheDocument();
    expect(within(production).queryByText("run-3")).not.toBeInTheDocument();
    expect(within(production).queryByRole("button", { name: "Cancel run" })).not.toBeInTheDocument();

    const analytics = screen.getByRole("heading", { name: "Finance analytics" }).closest("section") as HTMLElement;
    expect(within(analytics).getByText("Cloud Project · us-central1")).toBeInTheDocument();
    expect(within(analytics).getByText("run-3")).toBeInTheDocument();
    fireEvent.click(within(analytics).getByRole("button", { name: "Cancel run" }));
    fireEvent.click(within(analytics).getByRole("button", { name: "Confirm cancel" }));
    await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
      "/api/projects/finance/runs/run-3/cancel",
      expect.objectContaining({ method: "POST" }),
    ));

    const unplaced = screen.getByRole("heading", { name: "Unplaced" }).closest("section") as HTMLElement;
    expect(within(unplaced).getByText("No job definition holds these runs")).toBeInTheDocument();
    expect(within(unplaced).getByText("run-4")).toBeInTheDocument();

    const headings = screen.getAllByRole("heading", { level: 3 }).map((heading) => heading.textContent);
    expect(headings).toEqual(["Run requests", "Finance analytics", "Finance production", "Unplaced"]);
  });

  it("shows a committed-pending run's pending evidence and a delivered bundle's DQ verdicts", async () => {
    const environments = [
      { environment_id: "finance-prod", name: "Finance production", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    const jobs = [
      { job_id: "daily-ledger", name: "Daily ledger", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "SHELL", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 50, extra_attributes_base64: "", enabled: true, version: 1 },
    ];
    const base = { project_id: "finance", job_id: "daily-ledger", started_at: "2026-12-20T09:00:00Z", ended_at: "2026-12-20T09:30:00Z", duration_ms: 1800000, exit_code: 3, metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [], updated_at: "2026-12-20T09:30:00Z" };
    const runs = [
      { ...base, run_id: "run-pending", correlation_id: "dispatch-1", status: "COMMITTED_PENDING", evidence: {
        evidence: "PENDING", agent_id: "agent-a", native_run_id: "r-41", pending: ["evidence"], dq: [], delivery: null,
        run_state: { native_run_id: "r-41", data: "committed", checkpoint: "published", evidence: "failed", rows_must_not_be_resent: true, guidance: "The rows of this run are in the destination. Do not run this window again or resend its rows.", pending: ["evidence"] },
      } },
      { ...base, run_id: "run-signals", correlation_id: "dispatch-5", status: "COMMITTED_PENDING", exit_code: 0, evidence: {
        evidence: "NOT_REQUESTED", agent_id: "agent-a", native_run_id: null, pending: [], dq: [], delivery: null,
        run_state: { guidance: "The rows are in the destination. 9 signals (a, b, c, ...) were not sent.", pending: [] },
      } },
      { ...base, run_id: "run-refused", correlation_id: "dispatch-3", status: "FAILED", exit_code: 1, evidence: {
        evidence: "REJECTED", agent_id: "agent-a", native_run_id: null, pending: [], dq: [], delivery: null,
        run_state: { evidence: "rejected", evidence_error: "unknown dataset: finance/ledger", pending: [] },
      } },
      { ...base, run_id: "run-second-attempt", correlation_id: "dispatch-4", status: "FAILED", exit_code: 1, evidence: {
        evidence: "DELIVERED", agent_id: "agent-a", native_run_id: "r-43", pending: [], dq: [],
        delivery: { data: "not_committed", checkpoint: "not_applicable", rows_must_not_be_resent: false },
        run_state: { rows_must_not_be_resent: true, repeatable: false, guidance: "An earlier attempt at this run was started, and how it ended is not known.", pending: [] },
      } },
      { ...base, run_id: "run-delivered", correlation_id: "dispatch-2", status: "SUCCESS", evidence: {
        evidence: "DELIVERED", agent_id: "agent-a", native_run_id: "r-42", pending: [], run_state: null,
        delivery: { data: "committed", checkpoint: "published", rows_must_not_be_resent: true },
        dq: [
          { check: "row_count", verdict: "pass", detail: "2400 rows" },
          { check: "volume_vs_previous", verdict: "indeterminate", reason: "the previous run's manifest cannot be read" },
          { check: "schema_drift", verdict: "not_applicable", reason: "first run" },
        ],
      } },
    ];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const path = String(input);
      const body = path.includes("/environments") ? environments : path.includes("/jobs") ? jobs : path.includes("/runs?") ? runs : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    await waitFor(() => expect(screen.getByText("Committed, evidence pending")).toBeInTheDocument());
    fireEvent.click(screen.getByText("Committed, evidence pending"));
    await waitFor(() => expect(screen.getByText("run-pending")).toBeInTheDocument());
    expect(screen.queryByText("run-delivered")).not.toBeInTheDocument();
    expect(screen.getAllByText("◐ Committed Pending").length).toBeGreaterThan(0);
    expect(screen.getByText(/Rows committed · pending: evidence.*submit the bundle/)).toBeInTheDocument();
    expect(screen.getByText("Rows committed. Do not rerun this window.")).toBeInTheDocument();
    expect(screen.getByText(/9 signals \(a, b, c, \.\.\.\) were not sent/)).toBeInTheDocument();
    expect(screen.getByText(/Do not run this window again or resend its rows/)).toBeInTheDocument();
    expect(screen.getByText("Rows must not be resent")).toBeInTheDocument();

    fireEvent.change(screen.getByLabelText("Filter by status"), { target: { value: "FAILED" } });
    await waitFor(() => expect(screen.getByText("run-refused")).toBeInTheDocument());
    expect(screen.getByText("Evidence refused: unknown dataset: finance/ledger")).toBeInTheDocument();
    // This attempt's bundle speaks for this attempt; the one before it may have committed.
    expect(screen.getByText("run-second-attempt")).toBeInTheDocument();
    expect(screen.getByText("Rows must not be resent")).toBeInTheDocument();
    expect(screen.getByText(/An earlier attempt at this run was started/)).toBeInTheDocument();

    fireEvent.change(screen.getByLabelText("Filter by status"), { target: { value: "SUCCESS" } });
    await waitFor(() => expect(screen.getByText("run-delivered")).toBeInTheDocument());
    const dq = screen.getByRole("list", { name: "Data quality" });
    expect(within(dq).getByText("Pass")).toBeInTheDocument();
    expect(within(dq).getByText("Indeterminate")).toBeInTheDocument();
    expect(within(dq).getByText(/the previous run's manifest cannot be read/)).toBeInTheDocument();
    expect(within(dq).getByText("Not Applicable")).toBeInTheDocument();
    expect(within(dq).getByText(/first run/)).toBeInTheDocument();
    expect(screen.getByText("Delivered")).toBeInTheDocument();
    expect(screen.getByText("Data Committed")).toBeInTheDocument();
  });

  it("shows since when and why an Agent takes no work", async () => {
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const path = String(input);
      const body = path.includes("/child-airflows/health") ? {
        project_id: "finance", evaluated_at: new Date().toISOString(), stale_after_seconds: 90, healthy: 0, paused: 1, stale: 0, unreported: 0,
        children: [{ project_id: "finance", child_airflow_ref: "finance-child", status: "PAUSED", agent_id: "agent-a", reported_at: "2026-12-27T12:00:00Z", airflow_version: "3.2.2", executor: "KubernetesExecutor", triggerer_enabled: true, generic_dag_version: "1.0.0", paused_since: "2026-12-27T11:50:00Z", paused_reason: "the database does not answer (OperationalError)" }],
      } : path.includes("/schedules") ? [{ project_id: "finance", job_id: "daily-ledger", version: 1, tenant_id: "xogta", child_airflow_ref: "finance-child", environment_name: "production", dependencies: [], dependency_logic: "ALL", local_trigger_details: {}, actions: [], misfire_policy: "SKIP" }] : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });
    render(<App />);
    await waitFor(() => expect(screen.getByRole("button", { name: "Airflow" })).toBeInTheDocument());
    fireEvent.click(screen.getByRole("button", { name: "Airflow" }));
    await waitFor(() => expect(screen.getByText("● Paused")).toBeInTheDocument());
    expect(screen.getByText(/Takes no work since .*: the database does not answer \(OperationalError\)/)).toBeInTheDocument();
  });

  it("says which governed jobs are declared repeatable", () => {
    const job = (value: unknown) => ({ extra_attributes_base64: btoa(JSON.stringify(value)) });
    expect(repeatable(job({ artio_orchestra_governance: { repeatable: true } }))).toBe(true);
    expect(repeatable(job({ artio_orchestra_governance: {} }))).toBe(false);
    expect(repeatable(job({ artio_orchestra_governance: { repeatable: "true" } }))).toBe(false);
    expect(repeatable(job({ dataset: "ledger" }))).toBeUndefined();
    expect(repeatable({ extra_attributes_base64: "" })).toBeUndefined();
  });

  it("carries opaque extra attributes from the job editor", async () => {
    const environments = [
      { environment_id: "finance-k8s", name: "Finance Kubernetes", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ ...created, project_id: "finance", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      const body = String(input).includes("/environments") ? environments : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New job" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New job" }));
    fireEvent.change(screen.getByLabelText("Job ID"), { target: { value: "daily-ledger" } });
    fireEvent.change(screen.getByLabelText("Display name"), { target: { value: "Daily ledger" } });
    fireEvent.change(screen.getByLabelText("Target environment"), { target: { value: "finance-k8s" } });
    fireEvent.change(screen.getByLabelText("Container image"), { target: { value: "registry.example/jobs:latest" } });
    fireEvent.change(screen.getByLabelText("Command"), { target: { value: "python -m jobs.daily_ledger" } });

    fireEvent.change(screen.getByLabelText("Extra attributes JSON"), { target: { value: "{oops" } });
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("Extra attributes must be valid JSON"));
    expect(created).toBeUndefined();

    fireEvent.change(screen.getByLabelText("Extra attributes JSON"), { target: { value: '["not", "an", "object"]' } });
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("Extra attributes must be a JSON object"));
    expect(created).toBeUndefined();

    fireEvent.change(screen.getByLabelText("Extra attributes JSON"), { target: { value: '{"dataset":"ledger","region":"emea"}' } });
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));
    await waitFor(() => expect(created).toBeDefined());
    expect(created?.extra_attributes_base64).toBe(btoa('{"dataset":"ledger","region":"emea"}'));
    expect(JSON.parse(atob(String(created?.extra_attributes_base64)))).toEqual({ dataset: "ledger", region: "emea" });
  });

  it("omits extra attributes when the disclosure is left empty", async () => {
    const environments = [
      { environment_id: "finance-k8s", name: "Finance Kubernetes", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ ...created, project_id: "finance", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      const body = String(input).includes("/environments") ? environments : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New job" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New job" }));
    fireEvent.change(screen.getByLabelText("Job ID"), { target: { value: "daily-ledger" } });
    fireEvent.change(screen.getByLabelText("Display name"), { target: { value: "Daily ledger" } });
    fireEvent.change(screen.getByLabelText("Target environment"), { target: { value: "finance-k8s" } });
    fireEvent.change(screen.getByLabelText("Container image"), { target: { value: "registry.example/jobs:latest" } });
    fireEvent.change(screen.getByLabelText("Command"), { target: { value: "python -m jobs.daily_ledger" } });
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(created).toBeDefined());
    expect(created?.extra_attributes_base64).toBe("");
  });

  it("builds job, signal, and group conditions from dependency rows", () => {
    const row = (patch: Partial<Parameters<typeof buildDependency>[0]>) => ({
      kind: "JOB" as const, job_id: "", named_token: "", group_id: "",
      condition: "SUCCESS" as const, exit_codes: "", lookback_seconds: "", ...patch,
    });

    expect(buildDependency(row({ job_id: "daily-ledger", condition: "DONE", exit_codes: "0, 2", lookback_seconds: "3600" }))).toEqual({
      condition: "DONE",
      job_id: "daily-ledger",
      cross_project: false,
      exit_codes: [0, 2],
      lookback_seconds: 3600,
    });
    expect(buildDependency(row({ kind: "SIGNAL", named_token: "finance.ledger.ready" }))).toEqual({
      condition: "SUCCESS",
      named_token: "finance.ledger.ready",
      cross_project: false,
      exit_codes: [],
    });
    // A group condition keeps the run predicates; they apply to every member.
    expect(buildDependency(row({ kind: "GROUP", group_id: "nightly-extracts", condition: "DONE", exit_codes: "0", lookback_seconds: "900" }))).toEqual({
      condition: "DONE",
      group_id: "nightly-extracts",
      cross_project: false,
      exit_codes: [0],
      lookback_seconds: 900,
    });
    expect(() => buildDependency(row({ kind: "SIGNAL", named_token: "  " }))).toThrow("token");
    expect(() => buildDependency(row({ kind: "GROUP", group_id: " " }))).toThrow("group name");
    expect(() => buildDependency(row({ job_id: "daily-ledger", exit_codes: "zero" }))).toThrow("integers");
  });

  it("builds a distinct event trigger list", () => {
    expect(buildEventTriggers([" ledger.ready ", "fx.published"])).toEqual([
      { event_key: "ledger.ready" },
      { event_key: "fx.published" },
    ]);
    expect(() => buildEventTriggers(["", "  "])).toThrow("at least one");
    expect(() => buildEventTriggers(["a.ready", "a.ready"])).toThrow("distinct");
  });

  it("schedules a job against several upstream jobs and signals", async () => {
    const environments = [
      { environment_id: "finance-prod", name: "Finance", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    const job = (jobId: string, name: string) => ({ job_id: jobId, name, project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 0, extra_attributes_base64: "", enabled: true, version: 1 });
    const jobs = [job("daily-ledger", "Daily ledger"), job("fx-rates", "FX rates"), job("rollup", "Rollup")];
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ ...created, project_id: "finance", job_id: "rollup", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      const path = String(input);
      const body = path.includes("/environments") ? environments : path.includes("/jobs") ? jobs : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New schedule" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New schedule" }));

    fireEvent.change(screen.getByLabelText("Job"), { target: { value: "rollup" } });
    fireEvent.change(screen.getByLabelText("Tenant ID"), { target: { value: "xogta" } });
    fireEvent.change(screen.getByLabelText("Airflow child"), { target: { value: "finance-child" } });

    // Two upstream jobs and one named signal on the same schedule.
    fireEvent.click(screen.getByRole("button", { name: "Add job" }));
    fireEvent.click(screen.getByRole("button", { name: "Add job" }));
    fireEvent.click(screen.getByRole("button", { name: "Add signal" }));

    const upstream = screen.getAllByLabelText("Upstream job") as HTMLSelectElement[];
    expect(upstream).toHaveLength(2);
    fireEvent.change(upstream[0], { target: { value: "daily-ledger" } });
    fireEvent.change(upstream[1], { target: { value: "fx-rates" } });
    fireEvent.change(screen.getAllByLabelText("Condition")[1], { target: { value: "DONE" } });
    fireEvent.change(screen.getByLabelText("Signal token"), { target: { value: "finance.fx.published" } });
    fireEvent.change(screen.getByLabelText("Dependency grouping"), { target: { value: "ANY" } });

    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));

    await waitFor(() => expect(created).toBeDefined());
    expect(created?.dependency_logic).toBe("ANY");
    expect(created?.dependencies).toEqual([
      { condition: "SUCCESS", job_id: "daily-ledger", cross_project: false, exit_codes: [] },
      { condition: "DONE", job_id: "fx-rates", cross_project: false, exit_codes: [] },
      { condition: "SUCCESS", named_token: "finance.fx.published", cross_project: false, exit_codes: [] },
    ]);
  });

  it("schedules on several events with a group condition", async () => {
    const environments = [
      { environment_id: "finance-prod", name: "Finance", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    const jobs = [{ job_id: "rollup", name: "Rollup", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 0, extra_attributes_base64: "", enabled: true, version: 1 }];
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ project_id: "finance", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      const path = String(input);
      const body = path.includes("/environments") ? environments : path.includes("/jobs") ? jobs : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New schedule" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New schedule" }));
    fireEvent.change(screen.getByLabelText("Tenant ID"), { target: { value: "xogta" } });
    fireEvent.change(screen.getByLabelText("Airflow child"), { target: { value: "finance-child" } });
    fireEvent.change(screen.getByLabelText("Schedule group"), { target: { value: "rollups" } });

    fireEvent.change(screen.getByLabelText("Trigger type"), { target: { value: "event" } });
    fireEvent.click(screen.getByRole("button", { name: "Add event" }));
    const events = screen.getAllByLabelText("Event key") as HTMLInputElement[];
    expect(events).toHaveLength(2);
    fireEvent.change(events[0], { target: { value: "ledger.ready" } });
    fireEvent.change(events[1], { target: { value: "fx.published" } });

    fireEvent.click(screen.getByRole("button", { name: "Add group" }));
    fireEvent.change(screen.getByLabelText("Group name"), { target: { value: "nightly-extracts" } });

    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));

    await waitFor(() => expect(created).toBeDefined());
    expect(created?.event_triggers).toEqual([{ event_key: "ledger.ready" }, { event_key: "fx.published" }]);
    expect(created?.group_id).toBe("rollups");
    expect(created?.dependencies).toEqual([
      { condition: "SUCCESS", group_id: "nightly-extracts", cross_project: false, exit_codes: [] },
    ]);
  });

  it("removes a dependency row without disturbing the others", async () => {
    const environments = [
      { environment_id: "finance-prod", name: "Finance", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
    ];
    const job = (jobId: string, name: string) => ({ job_id: jobId, name, project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 0, extra_attributes_base64: "", enabled: true, version: 1 });
    const jobs = [job("daily-ledger", "Daily ledger"), job("fx-rates", "FX rates")];
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ project_id: "finance", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      const path = String(input);
      const body = path.includes("/environments") ? environments : path.includes("/jobs") ? jobs : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New schedule" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New schedule" }));
    fireEvent.change(screen.getByLabelText("Tenant ID"), { target: { value: "xogta" } });
    fireEvent.change(screen.getByLabelText("Airflow child"), { target: { value: "finance-child" } });

    fireEvent.click(screen.getByRole("button", { name: "Add signal" }));
    fireEvent.click(screen.getByRole("button", { name: "Add signal" }));
    const tokens = screen.getAllByLabelText("Signal token") as HTMLInputElement[];
    fireEvent.change(tokens[0], { target: { value: "first.signal" } });
    fireEvent.change(tokens[1], { target: { value: "second.signal" } });
    fireEvent.click(screen.getByRole("button", { name: "Remove condition 1" }));

    expect(screen.getAllByLabelText("Signal token")).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Create schedule" }));

    await waitFor(() => expect(created).toBeDefined());
    expect(created?.dependencies).toEqual([
      { condition: "SUCCESS", named_token: "second.signal", cross_project: false, exit_codes: [] },
    ]);
  });

  it("renders two levels of lineage around the selected job", async () => {
    const job = (jobId: string, name: string) => ({ job_id: jobId, name, project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 0, extra_attributes_base64: "", enabled: true, version: 1 });
    const jobs = [job("extract", "Extract"), job("stage", "Stage"), job("rollup", "Rollup"), job("publish", "Publish"), job("archive", "Archive")];
    const dep = (jobId: string, upstream: string) => ({ project_id: "finance", job_id: jobId, version: 1, tenant_id: "xogta", child_airflow_ref: "finance-child", environment_name: "production", misfire_policy: "SKIP", dependencies: [{ condition: "SUCCESS", job_id: upstream, cross_project: false, exit_codes: [] }] });
    const schedules = [dep("stage", "extract"), dep("rollup", "stage"), dep("publish", "rollup"), dep("archive", "publish")];
    const runs = [{ project_id: "finance", job_id: "stage", run_id: "run-1", correlation_id: "c1", status: "FAILED", exit_code: 3, duration_ms: 4000, metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [], updated_at: "2026-07-31T13:00:00Z" }];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const path = String(input);
      const body = path.includes("/jobs") ? jobs : path.includes("/schedules") ? schedules : path.includes("/runs?") ? runs : [];
      return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Lineage" }));
    await waitFor(() => expect(screen.getByRole("heading", { name: "Dependency lineage" })).toBeInTheDocument());

    fireEvent.change(screen.getByLabelText("Job"), { target: { value: "rollup" } });

    const lane = (name: string) => screen.getByRole("region", { name }) as HTMLElement;
    expect(within(lane("Upstream · 1")).getByText("Stage")).toBeInTheDocument();
    expect(within(lane("Upstream · 2")).getByText("Extract")).toBeInTheDocument();
    expect(within(lane("Selected job")).getByText("Rollup")).toBeInTheDocument();
    expect(within(lane("Downstream · 1")).getByText("Publish")).toBeInTheDocument();
    expect(within(lane("Downstream · 2")).getByText("Archive")).toBeInTheDocument();

    // Details are present for the hover/focus layer, including the last run.
    const stage = within(lane("Upstream · 1")).getByRole("tooltip");
    expect(within(stage).getByText("Failed · 4.0 s")).toBeInTheDocument();
    expect(within(lane("Upstream · 1")).getByText("× Failed")).toBeInTheDocument();
  });

  it("registers an Airflow UI endpoint with an environment", async () => {
    let created: Record<string, unknown> | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation(async (_input, init) => {
      if (init?.method === "POST") {
        created = JSON.parse(String(init.body));
        return new Response(JSON.stringify({ ...created, project_id: "finance", version: 1 }), { status: 201, headers: { "Content-Type": "application/json" } });
      }
      return new Response("[]", { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Environments" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "New environment" })).toBeEnabled());
    fireEvent.click(screen.getByRole("button", { name: "New environment" }));
    fireEvent.change(screen.getByLabelText("Environment ID"), { target: { value: "finance-prod" } });
    fireEvent.change(screen.getByLabelText("Display name"), { target: { value: "Finance production" } });
    fireEvent.change(screen.getByLabelText("Region"), { target: { value: "us-east-1" } });
    fireEvent.change(screen.getByLabelText("Runtime identity"), { target: { value: "irsa:finance" } });
    fireEvent.change(screen.getByLabelText("Serving agents"), { target: { value: "agent-a, agent-b" } });
    fireEvent.change(screen.getByLabelText("Airflow UI URL"), { target: { value: "https://airflow.finance.example" } });
    fireEvent.click(screen.getByRole("button", { name: "Create environment" }));

    await waitFor(() => expect(created).toBeDefined());
    expect(created).toMatchObject({
      environment_id: "finance-prod",
      serving_agents: ["agent-a", "agent-b"],
      endpoints: { airflow_ui: "https://airflow.finance.example" },
    });
  });
});
describe("runs filtering", () => {
  it("narrows run history by job and search text", async () => {
    const jobs = [
      { job_id: "daily-ledger", name: "Daily ledger", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" }, dependencies: [], priority: 50, extra_attributes_base64: "", enabled: true, version: 1 },
      { job_id: "ledger-rollup", name: "Ledger rollup", project_id: "finance", job_type: "batch", launch_spec: { runtime_type: "DATAFLOW", target_environment_ref: "finance-prod", execution_mode: "REMOTE" }, dependencies: [], priority: 10, extra_attributes_base64: "", enabled: true, version: 1 },
    ];
    const run = (runId: string, jobId: string) => ({ project_id: "finance", job_id: jobId, run_id: runId, correlation_id: `dispatch-${runId}`, status: "SUCCESS", started_at: "2026-07-31T13:00:00Z", ended_at: "2026-07-31T13:00:02Z", duration_ms: 2000, exit_code: 0, metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [], updated_at: "2026-07-31T13:00:02Z" });
    const runs = [run("run-ledger-1", "daily-ledger"), run("run-rollup-1", "ledger-rollup"), run("run-ledger-2", "daily-ledger")];
    vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
      const path = String(input);
      if (path.includes("/runs?")) return new Response(JSON.stringify(runs), { status: 200, headers: { "Content-Type": "application/json" } });
      return new Response(JSON.stringify(path.includes("/jobs") ? jobs : []), { status: 200, headers: { "Content-Type": "application/json" } });
    });

    render(<App />);
    fireEvent.click(screen.getByRole("button", { name: "Runs" }));
    await waitFor(() => expect(screen.getByText("run-ledger-1")).toBeInTheDocument());

    // Job filter narrows to the selected job's runs only.
    fireEvent.change(screen.getByLabelText("Filter by job"), { target: { value: "ledger-rollup" } });
    expect(screen.getByText("run-rollup-1")).toBeInTheDocument();
    expect(screen.queryByText("run-ledger-1")).not.toBeInTheDocument();

    // Search matches correlation IDs regardless of job filter reset.
    fireEvent.change(screen.getByLabelText("Filter by job"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("Search runs"), { target: { value: "dispatch-run-rollup" } });
    expect(screen.getByText("run-rollup-1")).toBeInTheDocument();
    expect(screen.queryByText("run-ledger-2")).not.toBeInTheDocument();
  });
});
