import { describe, expect, it } from "vitest";
import { buildLineage, dependencyEdges } from "./lineage";
import type { Job, Run, Schedule } from "./types";

function job(jobId: string, name = jobId): Job {
  return {
    job_id: jobId,
    name,
    project_id: "finance",
    job_type: "batch",
    launch_spec: {
      runtime_type: "PYTHON",
      target_environment_ref: "finance-prod",
      execution_mode: "LOCAL_POD",
    },
    dependencies: [],
    priority: 0,
    retries: 0,
    extra_attributes_base64: "",
    enabled: true,
    version: 1,
  };
}

function schedule(jobId: string, patch: Partial<Schedule> = {}): Schedule {
  return {
    project_id: "finance",
    job_id: jobId,
    version: 1,
    tenant_id: "xogta",
    child_airflow_ref: "finance-child",
    environment_name: "production",
    dependencies: [],
    misfire_policy: "SKIP",
    ...patch,
  } as Schedule;
}

function dependsOn(jobId: string, upstream: string, condition = "SUCCESS"): Schedule {
  return schedule(jobId, {
    dependencies: [{ condition, job_id: upstream, cross_project: false, exit_codes: [] }],
  } as Partial<Schedule>);
}

describe("lineage", () => {
  it("walks two levels of parents and children", () => {
    const jobs = ["a", "b", "c", "d", "e"].map((id) => job(id));
    const schedules = [
      dependsOn("b", "a"),
      dependsOn("c", "b"),
      dependsOn("d", "c"),
      dependsOn("e", "d"),
    ];

    const lineage = buildLineage("c", jobs, schedules);

    expect(lineage.focus?.job_id).toBe("c");
    expect(lineage.parents.map((level) => level.map((n) => n.job_id))).toEqual([["b"], ["a"]]);
    expect(lineage.children.map((level) => level.map((n) => n.job_id))).toEqual([["d"], ["e"]]);
  });

  it("stops at two levels in each direction", () => {
    const jobs = ["a", "b", "c", "d", "e"].map((id) => job(id));
    const schedules = [dependsOn("b", "a"), dependsOn("c", "b"), dependsOn("d", "c"), dependsOn("e", "d")];

    const lineage = buildLineage("c", jobs, schedules);

    // "e" is three hops downstream of "a"; neither should appear beyond depth 2.
    expect(lineage.parents).toHaveLength(2);
    expect(lineage.children).toHaveLength(2);
  });

  it("expands a group condition into one edge per member", () => {
    const jobs = ["extract-a", "extract-b", "rollup"].map((id) => job(id));
    const schedules = [
      schedule("extract-a", { group_id: "nightly" } as Partial<Schedule>),
      schedule("extract-b", { group_id: "nightly" } as Partial<Schedule>),
      schedule("rollup", {
        dependencies: [{ condition: "SUCCESS", group_id: "nightly", cross_project: false, exit_codes: [] }],
      } as Partial<Schedule>),
    ];

    const lineage = buildLineage("rollup", jobs, schedules);

    expect(lineage.parents[0].map((node) => node.job_id)).toEqual(["extract-a", "extract-b"]);
    expect(lineage.parents[0][0].edges[0].via_group).toBe("nightly");
  });

  it("does not let a group member depend on itself", () => {
    const jobs = [job("member")];
    const schedules = [
      schedule("member", {
        group_id: "nightly",
        dependencies: [{ condition: "SUCCESS", group_id: "nightly", cross_project: false, exit_codes: [] }],
      } as Partial<Schedule>),
    ];

    expect(dependencyEdges(schedules)).toEqual([]);
    expect(buildLineage("member", jobs, schedules).parents).toEqual([]);
  });

  it("shows named signals as upstream blocks", () => {
    const jobs = [job("rollup")];
    const schedules = [
      schedule("rollup", {
        dependencies: [{ condition: "SUCCESS", named_token: "fx.published", cross_project: false, exit_codes: [] }],
      } as Partial<Schedule>),
    ];

    const lineage = buildLineage("rollup", jobs, schedules);

    expect(lineage.parents[0]).toHaveLength(1);
    expect(lineage.parents[0][0].kind).toBe("SIGNAL");
    expect(lineage.parents[0][0].name).toBe("fx.published");
  });

  it("keeps a job at its nearest level and never repeats it", () => {
    const jobs = ["a", "b", "c"].map((id) => job(id));
    // "c" depends on both "a" (direct) and "b", which also depends on "a".
    const schedules = [
      dependsOn("b", "a"),
      schedule("c", {
        dependencies: [
          { condition: "SUCCESS", job_id: "a", cross_project: false, exit_codes: [] },
          { condition: "SUCCESS", job_id: "b", cross_project: false, exit_codes: [] },
        ],
      } as Partial<Schedule>),
    ];

    const lineage = buildLineage("c", jobs, schedules);

    expect(lineage.parents[0].map((node) => node.job_id)).toEqual(["a", "b"]);
    expect(lineage.parents[1] ?? []).toEqual([]);
  });

  it("attaches the latest run and schedule to each block", () => {
    const jobs = [job("a"), job("b")];
    const schedules = [dependsOn("b", "a")];
    const runs: Run[] = [
      {
        project_id: "finance", job_id: "a", run_id: "run-2", correlation_id: "c2", status: "SUCCESS",
        metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [],
        updated_at: "2026-07-31T13:00:00Z",
      },
      {
        project_id: "finance", job_id: "a", run_id: "run-1", correlation_id: "c1", status: "FAILED",
        metrics: {}, outputs: {}, artifact_refs: [], produced_datasets: [], downstream_signals: [],
        updated_at: "2026-07-30T13:00:00Z",
      },
    ];

    const lineage = buildLineage("b", jobs, schedules, runs);

    // Runs arrive newest first, so the first match is the latest.
    expect(lineage.parents[0][0].run?.run_id).toBe("run-2");
    expect(lineage.parents[0][0].schedule).toBeUndefined();
    expect(lineage.focus?.schedule?.job_id).toBe("b");
  });

  it("returns an empty lineage for an unknown job", () => {
    expect(buildLineage("missing", [job("a")], [])).toEqual({ parents: [], children: [] });
  });
});
