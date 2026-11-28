import { afterEach, describe, expect, it, vi } from "vitest";
import { cancelRun, cancelRunRequest, createCalendar, createEnvironment, createJob, createSchedule, deleteSchedule, loadDashboard, publishEvent, requestJobRun, setJobEnabled, setResourceCapacity } from "./api";

afterEach(() => vi.restoreAllMocks());

describe("Artio Orchestra API client", () => {
  it("sends audited project-scoped environment mutations", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000001");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ environment_id: "finance-prod" }), {
        status: 201,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const value = {
      environment_id: "finance-prod",
      name: "Finance production",
      kind: "K8S_CLUSTER" as const,
      region: "us-east-1",
      runtime_identity_ref: "irsa:finance",
      serving_agents: ["agent-a"],
      endpoints: {},
    };

    await createEnvironment("finance", "operator@example.com", value);

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/environments", expect.objectContaining({
      method: "POST",
      headers: expect.objectContaining({
        "X-Artio-Orchestra-Project-ID": "finance",
        "X-Artio-Orchestra-Operator-ID": "operator@example.com",
        "X-Request-ID": "00000000-0000-4000-8000-000000000001",
      }),
      body: JSON.stringify(value),
    }));
  });

  it("sends typed calendar rules with audit identity", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000004");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ calendar_id: "us-business-days" }), {
        status: 201,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const value = {
      calendar_id: "us-business-days",
      time_zone: "America/New_York",
      working_weekdays: [0, 1, 2, 3, 4],
      holidays: ["2026-07-03"],
      additional_business_days: ["2026-07-04"],
    };

    await createCalendar("finance", "operator@example.com", value);

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/calendars", expect.objectContaining({
      method: "POST",
      body: JSON.stringify(value),
      headers: expect.objectContaining({
        "X-Artio-Orchestra-Operator-ID": "operator@example.com",
        "X-Request-ID": "00000000-0000-4000-8000-000000000004",
      }),
    }));
  });

  it("sets project resource capacity through an audited PUT", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000005");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ resource: "oracle-licenses", capacity: 4, available: 4 }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await setResourceCapacity("finance", "operator@example.com", "oracle-licenses", 4);

    expect(fetchMock).toHaveBeenCalledWith(
      "/api/projects/finance/resources/oracle-licenses",
      expect.objectContaining({
        method: "PUT",
        body: JSON.stringify({ capacity: 4 }),
        headers: expect.objectContaining({
          "X-Artio-Orchestra-Operator-ID": "operator@example.com",
          "X-Request-ID": "00000000-0000-4000-8000-000000000005",
        }),
      }),
    );
  });

  it("publishes an idempotent scheduler event with audit identity", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000006");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ event_key: "ledger.ready", occurrence_id: "ledger-1" }), {
        status: 202,
        headers: { "Content-Type": "application/json" },
      }),
    );

    await publishEvent("finance", "operator@example.com", "ledger.ready", "ledger-1");

    expect(fetchMock).toHaveBeenCalledWith(
      "/api/projects/finance/events/ledger.ready",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ occurrence_id: "ledger-1" }),
        headers: expect.objectContaining({
          "X-Artio-Orchestra-Operator-ID": "operator@example.com",
          "X-Request-ID": "00000000-0000-4000-8000-000000000006",
        }),
      }),
    );
  });

  it("sends standard local-pod Job Definition fields", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000002");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ job_id: "daily-ledger" }), {
        status: 201,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const value = {
      job_id: "daily-ledger",
      name: "Daily ledger",
      job_type: "batch",
      launch_spec: {
        runtime_type: "PYTHON",
        target_environment_ref: "finance-prod",
        execution_mode: "LOCAL_POD" as const,
        image: "registry.example/ledger:latest",
        command: ["python", "-m", "ledger"],
      },
      dependencies: [],
      priority: 50,
      timeout_seconds: 900,
      retries: 2,
      extra_attributes_base64: "",
      enabled: true,
    };

    await createJob("finance", "operator@example.com", value);

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/jobs", expect.objectContaining({
      method: "POST",
      body: JSON.stringify(value),
      headers: expect.objectContaining({
        "X-Artio-Orchestra-Operator-ID": "operator@example.com",
        "X-Request-ID": "00000000-0000-4000-8000-000000000002",
      }),
    }));
  });

  it("sends explicit time and misfire scheduling policy", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000003");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ job_id: "daily-ledger" }), {
        status: 201,
        headers: { "Content-Type": "application/json" },
      }),
    );
    const value = {
      tenant_id: "xogta",
      child_airflow_ref: "finance-child",
      environment_name: "production",
      time_trigger: {
        time_zone: "America/New_York",
        cron: "0 9 * * 1-5",
        run_times: [],
        days_of_week: [],
        months: [],
        business_calendar_id: "us-business-days",
        nth_business_day: -1,
      },
      dependencies: [{
        condition: "SUCCESS" as const,
        job_id: "extract-ledger",
        cross_project: false as const,
        exit_codes: [0],
        lookback_seconds: 3600,
      }],
      dependency_logic: "ALL" as const,
      local_trigger_details: {},
      actions: [{
        on: "SUCCESS" as const,
        action_type: "SET_SIGNAL" as const,
        parameters: { signal: "finance.ledger.complete" },
      }],
      earliest_start: "2026-07-31T12:30:00.000Z",
      latest_start: "2026-07-31T13:00:00.000Z",
      must_complete_by: "2026-07-31T14:00:00.000Z",
      misfire_policy: "RUN_ONCE" as const,
    };

    await createSchedule("finance", "operator@example.com", "daily-ledger", value);

    expect(fetchMock).toHaveBeenCalledWith(
      "/api/projects/finance/jobs/daily-ledger/schedule",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify(value),
        headers: expect.objectContaining({
          "X-Artio-Orchestra-Operator-ID": "operator@example.com",
          "X-Request-ID": "00000000-0000-4000-8000-000000000003",
        }),
      }),
    );
  });

  it("deletes the expected schedule version with audit identity", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000007");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 204 }));

    await deleteSchedule("finance", "operator@example.com", "daily-ledger", 3);

    expect(fetchMock).toHaveBeenCalledWith(
      "/api/projects/finance/jobs/daily-ledger/schedule?expected_version=3",
      expect.objectContaining({
        method: "DELETE",
        body: undefined,
        headers: expect.objectContaining({
          "X-Artio-Orchestra-Operator-ID": "operator@example.com",
          "X-Request-ID": "00000000-0000-4000-8000-000000000007",
        }),
      }),
    );
  });

  it("updates only job activation with the current definition and version", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000008");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 200 }));
    const job = {
      job_id: "daily-ledger", name: "Daily ledger", project_id: "finance", job_type: "batch",
      launch_spec: { runtime_type: "PYTHON", target_environment_ref: "finance-prod", execution_mode: "LOCAL_POD" as const, image: "ledger:1", command: ["python", "main.py"] },
      dependencies: [], priority: 3, retries: 1, extra_attributes_base64: "", enabled: true, version: 4,
    };

    await setJobEnabled("finance", "operator@example.com", job, false);

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/jobs/daily-ledger?expected_version=4", expect.objectContaining({
      method: "PUT",
      body: JSON.stringify({ ...job, project_id: undefined, version: undefined, enabled: false }),
      headers: expect.objectContaining({ "X-Artio-Orchestra-Operator-ID": "operator@example.com" }),
    }));
  });

  it("queues an audited manual job run", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000009");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 202 }));

    await requestJobRun("finance", "operator@example.com", "daily-ledger");

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/jobs/daily-ledger/runs", expect.objectContaining({
      method: "POST",
      body: undefined,
      headers: expect.objectContaining({
        "X-Artio-Orchestra-Operator-ID": "operator@example.com",
        "X-Request-ID": "00000000-0000-4000-8000-000000000009",
      }),
    }));
  });

  it("cancels an audited pending run request", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000010");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(null, { status: 204 }));

    await cancelRunRequest("finance", "operator@example.com", "request-1");

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/run-requests/request-1", expect.objectContaining({
      method: "DELETE",
      body: undefined,
      headers: expect.objectContaining({
        "X-Artio-Orchestra-Operator-ID": "operator@example.com",
        "X-Request-ID": "00000000-0000-4000-8000-000000000010",
      }),
    }));
  });

  it("queues an audited active-run cancellation", async () => {
    vi.spyOn(crypto, "randomUUID").mockReturnValue("00000000-0000-4000-8000-000000000011");
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}", { status: 202 }));

    await cancelRun("finance", "operator@example.com", "run-1", "cost threshold exceeded");

    expect(fetchMock).toHaveBeenCalledWith("/api/projects/finance/runs/run-1/cancel", expect.objectContaining({
      method: "POST",
      body: JSON.stringify({ reason: "cost threshold exceeded" }),
      headers: expect.objectContaining({
        "X-Artio-Orchestra-Operator-ID": "operator@example.com",
        "X-Request-ID": "00000000-0000-4000-8000-000000000011",
      }),
    }));
  });
});
describe("production authentication", () => {
  it("carries the injected bearer token for jwks-mode masters", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(async () =>
      new Response(JSON.stringify([]), { status: 200, headers: { "Content-Type": "application/json" } }),
    );
    (globalThis as unknown as Record<string, unknown>).__ARTIO_ORCHESTRA_API_TOKEN__ = "live-operator-token";
    try {
      await loadDashboard("finance", "operator@example.com");
    } finally {
      delete (globalThis as unknown as Record<string, unknown>).__ARTIO_ORCHESTRA_API_TOKEN__;
    }

    const [path, options] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect((options.headers as Record<string, string>)["Authorization"]).toBe(
      "Bearer live-operator-token",
    );
    expect((options.headers as Record<string, string>)["X-Artio-Orchestra-Project-ID"]).toBe("finance");
    expect(path).toContain("/projects/finance/calendars");
  });

  it("still authenticates mutations without a token in header-compat mode", async () => {
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({}), { status: 201 }),
    );

    await requestJobRun("finance", "operator@example.com", "daily-ledger");

    const [, options] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect((options.headers as Record<string, string>)["Authorization"]).toBeUndefined();
  });
});

describe("plain-HTTP deployments", () => {
  it("falls back to a non-crypto idempotency key when randomUUID is unavailable", async () => {
    const original = crypto.randomUUID;
    Object.defineProperty(crypto, "randomUUID", { value: undefined, configurable: true });
    const fetchMock = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({}), { status: 202 }),
    );
    try {
      await requestJobRun("finance", "operator@example.com", "daily-ledger");
    } finally {
      Object.defineProperty(crypto, "randomUUID", { value: original, configurable: true });
    }

    const [, options] = fetchMock.mock.calls[0] as [string, RequestInit];
    const requestId = (options.headers as Record<string, string>)["X-Request-ID"];
    expect(requestId).toMatch(/^req-\d+-[0-9a-f]+$/);
  });
});
