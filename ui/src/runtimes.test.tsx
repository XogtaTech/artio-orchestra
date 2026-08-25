/**
 * Every runtime the job form offers, authored through the form itself.
 *
 * Fifteen runtimes in two families: six that run in a pod the Agent controls,
 * and nine managed services the Agent calls out to. They differ in execution
 * mode, in the environment kind they may target, and in the target fields the
 * operator must supply. A wrong launch spec is not rejected in the browser —
 * it fails at dispatch, long after the operator has moved on — so each runtime
 * is driven through the form and the submitted payload is asserted.
 */

import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { App } from "./App";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const ENVIRONMENTS = [
  { environment_id: "finance-k8s", name: "Finance Kubernetes", kind: "K8S_CLUSTER", project_id: "finance", region: "us-east-1", runtime_identity_ref: "irsa:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
  { environment_id: "finance-gcp", name: "Finance GCP", kind: "CLOUD_PROJECT", project_id: "finance", region: "us-central1", runtime_identity_ref: "gke-wi:finance", serving_agents: ["agent-a"], endpoints: {}, version: 1 },
];

/** Routes by path rather than call order, so the harness survives reordering. */
function mountWithCapture() {
  const captured: { created?: Record<string, unknown> } = {};
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
    if (init?.method === "POST") {
      captured.created = JSON.parse(String(init.body));
      return new Response(JSON.stringify({ ...captured.created, project_id: "finance", version: 1 }),
        { status: 201, headers: { "Content-Type": "application/json" } });
    }
    const body = String(input).includes("/environments") ? ENVIRONMENTS : [];
    return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
  });
  render(<App />);
  return captured;
}

async function openJobForm() {
  fireEvent.click(screen.getByRole("button", { name: "Jobs" }));
  await waitFor(() => expect(screen.getByRole("button", { name: "New job" })).toBeEnabled());
  fireEvent.click(screen.getByRole("button", { name: "New job" }));
}

function fill(label: string, value: string) {
  fireEvent.change(screen.getByLabelText(label), { target: { value } });
}

const LOCAL_RUNTIMES = ["PYTHON", "JAR", "SHELL", "SPARK", "SQL", "CONTAINER"] as const;

/** runtime -> the labelled fields required before the form will submit. */
const MANAGED: Array<[string, Record<string, string>]> = [
  ["DATABRICKS", { "Run configuration": '{"spark_python_task":{"python_file":"dbfs:/x.py"}}' }],
  ["LAMBDA", { "Function name": "daily-ledger" }],
  ["DATAFLOW", { Location: "us-central1", "Flex Template launch body": '{"launchParameter":{"jobName":"x"}}' }],
  ["CLOUD_FUNCTION", { Location: "us-central1", "Function ID": "daily-ledger" }],
  ["EMR", { "Cluster ID": "j-2AXXXXXXGAPLF", Steps: '[{"Name":"x"}]' }],
  ["DATAPROC", { Region: "us-central1", Job: '{"placement":{"clusterName":"c"}}' }],
  ["GLUE", { "Glue job name": "daily-ledger" }],
  ["AZURE_SYNAPSE", { "Spark pool": "finance-spark", "Batch payload": '{"name":"x"}' }],
  ["AZURE_FUNCTIONS", { "Airflow HTTP connection": "azure_fn", "Function endpoint": "api/daily-ledger" }],
];

describe("local runtimes run in a pod the Agent controls", () => {
  it.each(LOCAL_RUNTIMES)("%s submits LOCAL_POD against the Kubernetes environment", async (runtime) => {
    const captured = mountWithCapture();
    await openJobForm();

    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: runtime } });
    fill("Target environment", "finance-k8s");
    fill("Job ID", `job-${runtime.toLowerCase()}`);
    fill("Display name", `Job ${runtime}`);
    fill("Container image", "registry.example/jobs:latest");
    fill("Command", "python -m jobs.daily_ledger");
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(captured.created).toBeDefined());
    expect(captured.created).toMatchObject({
      launch_spec: {
        runtime_type: runtime,
        execution_mode: "LOCAL_POD",
        target_environment_ref: "finance-k8s",
        image: "registry.example/jobs:latest",
        command: ["python", "-m", "jobs.daily_ledger"],
      },
    });
  });

  it("a local runtime offers only Kubernetes environments", async () => {
    mountWithCapture();
    await openJobForm();
    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: "PYTHON" } });
    const target = screen.getByLabelText("Target environment") as HTMLSelectElement;
    expect(Array.from(target.options).map((option) => option.value)).toEqual(["", "finance-k8s"]);
  });
});

describe("managed runtimes are called out to, not run in a pod", () => {
  it.each(MANAGED)("%s submits REMOTE against the cloud project", async (runtime, fields) => {
    const captured = mountWithCapture();
    await openJobForm();

    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: runtime } });
    fill("Target environment", "finance-gcp");
    fill("Job ID", `job-${runtime.toLowerCase().replace(/_/g, "-")}`);
    fill("Display name", `Job ${runtime}`);
    for (const [label, value] of Object.entries(fields)) fill(label, value);
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(captured.created).toBeDefined());
    const launch = (captured.created as { launch_spec: Record<string, unknown> }).launch_spec;
    expect(launch.runtime_type).toBe(runtime);
    expect(launch.execution_mode).toBe("REMOTE");
    expect(launch.target_environment_ref).toBe("finance-gcp");
    // A managed runtime carries no pod command; what it needs is in target_ref.
    expect(launch.command).toEqual([]);
    expect(Object.keys(launch.target_ref as object).length).toBeGreaterThan(0);
  });

  it.each(MANAGED)("%s hides the pod-only fields", async (runtime) => {
    mountWithCapture();
    await openJobForm();
    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: runtime } });
    expect(screen.queryByLabelText("Container image")).not.toBeInTheDocument();
  });

  it("a managed runtime offers only cloud project environments", async () => {
    mountWithCapture();
    await openJobForm();
    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: "GLUE" } });
    const target = screen.getByLabelText("Target environment") as HTMLSelectElement;
    expect(Array.from(target.options).map((option) => option.value)).toEqual(["", "finance-gcp"]);
  });
});

describe("provider rules the form enforces before dispatch", () => {
  it("EMR needs a cluster id or a cluster name, not neither", async () => {
    mountWithCapture();
    await openJobForm();
    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: "EMR" } });
    fill("Target environment", "finance-gcp");
    fill("Job ID", "job-emr");
    fill("Display name", "Job EMR");
    fill("Steps", '[{"Name":"x"}]');
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent(/cluster ID or cluster name/i));
  });

  it("EMR accepts a cluster name alone", async () => {
    const captured = mountWithCapture();
    await openJobForm();
    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: "EMR" } });
    fill("Target environment", "finance-gcp");
    fill("Job ID", "job-emr-named");
    fill("Display name", "Job EMR named");
    fill("Cluster name", "finance-spark");
    fill("Steps", '[{"Name":"x"}]');
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(captured.created).toBeDefined());
    const launch = (captured.created as { launch_spec: { target_ref: Record<string, string> } }).launch_spec;
    expect(launch.target_ref.job_flow_name).toBe("finance-spark");
  });

  it("offers exactly the fifteen runtimes, split into two groups", async () => {
    mountWithCapture();
    await openJobForm();
    const runtime = screen.getByLabelText("Runtime") as HTMLSelectElement;
    expect(runtime.options).toHaveLength(15);
    expect(runtime.querySelectorAll("optgroup")).toHaveLength(2);
  });

  it("an optional field left blank is omitted from target_ref, not sent empty", async () => {
    const captured = mountWithCapture();
    await openJobForm();
    fireEvent.change(screen.getByLabelText("Runtime"), { target: { value: "LAMBDA" } });
    fill("Target environment", "finance-gcp");
    fill("Job ID", "job-lambda");
    fill("Display name", "Job Lambda");
    fill("Function name", "daily-ledger");
    // Payload is optional and deliberately left empty.
    fireEvent.click(screen.getByRole("button", { name: "Create job" }));

    await waitFor(() => expect(captured.created).toBeDefined());
    const launch = (captured.created as { launch_spec: { target_ref: Record<string, string> } }).launch_spec;
    expect(launch.target_ref).toEqual({ function_name: "daily-ledger" });
  });
});
