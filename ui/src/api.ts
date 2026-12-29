import type { ActiveEvent, AuditRecord, BusinessCalendar, BusinessCalendarInput, ChildAirflowHealthSummary, DashboardData, Environment, EnvironmentInput, Job, JobInput, Notification, ResourceCapacity, Run, RunRequest, Schedule, ScheduleInput } from "./types";

const API_BASE = resolveApiBase();

interface ArtioOrchestraRuntimeConfig {
  apiBase?: string;
  busLabel?: string;
  authMode?: string;
  project?: string;
}

function runtimeConfig(): ArtioOrchestraRuntimeConfig {
  return ((globalThis as Record<string, unknown>).__ARTIO_ORCHESTRA_CONFIG__ as ArtioOrchestraRuntimeConfig) ?? {};
}

function resolveApiBase(): string {
  const injected = (globalThis as Record<string, unknown>)["__ARTIO_ORCHESTRA_API_URL__"];
  if (typeof injected === "string" && injected.trim()) return injected.trim();
  const configured = runtimeConfig().apiBase;
  if (configured && configured.trim()) return configured.trim();
  return import.meta.env.VITE_ARTIO_ORCHESTRA_API_URL ?? "/api";
}

// The project that the console opens: the one in its address (?project=...), or else the
// one this deployment names. With neither it asks, and guesses no name.
export function initialProject(): string {
  const asked = new URLSearchParams(window.location.search).get("project")?.trim();
  return asked || runtimeConfig().project?.trim() || import.meta.env.VITE_ARTIO_ORCHESTRA_PROJECT?.trim() || "";
}

// The address follows the project, so a reload and a link open the same one.
export function rememberProject(projectId: string): void {
  const address = new URL(window.location.href);
  address.searchParams.set("project", projectId);
  window.history.replaceState(window.history.state, "", address);
}

export function transportLabel(): string {
  return runtimeConfig().busLabel || import.meta.env.VITE_ARTIO_ORCHESTRA_BUS_LABEL || "Kafka";
}

// Production Masters default to JWKS/OIDC authentication (compatibility
// header mode is opt-in). When the deployment injects a token — via build
// variable or a runtime-configured window property — every call carries it
// as a bearer credential. Without one the console only works against
// explicitly configured header-auth deployments.
function bearerToken(): string | undefined {
  const injected = (globalThis as Record<string, unknown>)["__ARTIO_ORCHESTRA_API_TOKEN__"];
  if (typeof injected === "string" && injected.trim()) return injected.trim();
  const fromEnv = import.meta.env.VITE_ARTIO_ORCHESTRA_API_TOKEN;
  if (typeof fromEnv === "string" && fromEnv.trim()) return fromEnv.trim();
  return undefined;
}

export function consoleAuthState(): "authenticated" | "compat" | "jwks-unconfigured" {
  const mode = (runtimeConfig().authMode ?? "").toLowerCase();
  if (bearerToken()) return "authenticated";
  if (mode === "jwks" || mode === "jwt") return "jwks-unconfigured";
  return "compat";
}

// crypto.randomUUID() requires a secure context; on-prem consoles served
// over plain HTTP still need idempotency keys.
function requestId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `req-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

async function get<T>(path: string, projectId: string, operatorId: string): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    headers: headers(projectId, operatorId),
  });
  if (!response.ok) {
    const body = await response.json().catch(() => ({ detail: response.statusText }));
    throw new Error(body.detail ?? `Request failed with ${response.status}`);
  }
  return response.json() as Promise<T>;
}

async function mutation<T>(
  path: string,
  projectId: string,
  operatorId: string,
  method: "POST" | "PUT" | "DELETE",
  body?: unknown,
): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    method,
    headers: {
      ...headers(projectId, operatorId),
      "Content-Type": "application/json",
      "X-Request-ID": requestId(),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) {
    const value = await response.json().catch(() => ({ detail: response.statusText }));
    throw new Error(value.detail ?? `Request failed with ${response.status}`);
  }
  return response.status === 204 ? undefined as T : response.json() as Promise<T>;
}

function headers(projectId: string, operatorId: string): Record<string, string> {
  const result: Record<string, string> = {
    "X-Artio-Orchestra-Project-ID": projectId,
    "X-Artio-Orchestra-Operator-ID": operatorId,
  };
  const token = bearerToken();
  if (token) result["Authorization"] = `Bearer ${token}`;
  return result;
}

export async function loadDashboard(projectId: string, operatorId: string): Promise<DashboardData> {
  const prefix = `/projects/${encodeURIComponent(projectId)}`;
  const [calendars, resources, events, environments, jobs, schedules, runRequests, runs, notifications, audit, childHealth] = await Promise.all([
    get<BusinessCalendar[]>(`${prefix}/calendars`, projectId, operatorId),
    get<ResourceCapacity[]>(`${prefix}/resources`, projectId, operatorId),
    get<ActiveEvent[]>(`${prefix}/events`, projectId, operatorId),
    get<Environment[]>(`${prefix}/environments`, projectId, operatorId),
    get<Job[]>(`${prefix}/jobs`, projectId, operatorId),
    get<Schedule[]>(`${prefix}/schedules`, projectId, operatorId),
    get<RunRequest[]>(`${prefix}/run-requests?limit=50`, projectId, operatorId),
    get<Run[]>(`${prefix}/runs?limit=200`, projectId, operatorId),
    get<Notification[]>(`${prefix}/notifications?limit=50`, projectId, operatorId),
    get<AuditRecord[]>(`${prefix}/audit?limit=25`, projectId, operatorId),
    get<ChildAirflowHealthSummary>(`${prefix}/child-airflows/health`, projectId, operatorId),
  ]);
  return { calendars, resources, events, environments, jobs, schedules, runRequests, runs, notifications, audit, childHealth };
}

export function publishEvent(
  projectId: string,
  operatorId: string,
  eventKey: string,
  occurrenceId?: string,
): Promise<ActiveEvent> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/events/${encodeURIComponent(eventKey)}`,
    projectId,
    operatorId,
    "POST",
    occurrenceId ? { occurrence_id: occurrenceId } : {},
  );
}

export function setResourceCapacity(
  projectId: string,
  operatorId: string,
  resource: string,
  capacity: number,
): Promise<ResourceCapacity> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/resources/${encodeURIComponent(resource)}`,
    projectId,
    operatorId,
    "PUT",
    { capacity },
  );
}

export function createCalendar(
  projectId: string,
  operatorId: string,
  calendar: BusinessCalendarInput,
): Promise<BusinessCalendar> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/calendars`,
    projectId,
    operatorId,
    "POST",
    calendar,
  );
}

export function createEnvironment(
  projectId: string,
  operatorId: string,
  environment: EnvironmentInput,
): Promise<Environment> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/environments`,
    projectId,
    operatorId,
    "POST",
    environment,
  );
}

export function createJob(
  projectId: string,
  operatorId: string,
  job: JobInput,
): Promise<Job> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/jobs`,
    projectId,
    operatorId,
    "POST",
    job,
  );
}

export function setJobEnabled(
  projectId: string,
  operatorId: string,
  job: Job,
  enabled: boolean,
): Promise<Job> {
  const { project_id: _projectId, version, ...definition } = job;
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/jobs/${encodeURIComponent(job.job_id)}?expected_version=${version}`,
    projectId,
    operatorId,
    "PUT",
    { ...definition, enabled },
  );
}

export function requestJobRun(
  projectId: string,
  operatorId: string,
  jobId: string,
  parameters: Record<string, string> = {},
): Promise<RunRequest> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/jobs/${encodeURIComponent(jobId)}/runs`,
    projectId,
    operatorId,
    "POST",
    Object.keys(parameters).length ? { parameters } : undefined,
  );
}

export function cancelRunRequest(
  projectId: string,
  operatorId: string,
  requestId: string,
): Promise<void> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/run-requests/${encodeURIComponent(requestId)}`,
    projectId,
    operatorId,
    "DELETE",
  );
}

export function cancelRun(
  projectId: string,
  operatorId: string,
  runId: string,
  reason = "operator request from Artio Orchestra console",
): Promise<unknown> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/runs/${encodeURIComponent(runId)}/cancel`,
    projectId,
    operatorId,
    "POST",
    { reason },
  );
}

export function createSchedule(
  projectId: string,
  operatorId: string,
  jobId: string,
  schedule: ScheduleInput,
): Promise<Schedule> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/jobs/${encodeURIComponent(jobId)}/schedule`,
    projectId,
    operatorId,
    "POST",
    schedule,
  );
}

export function deleteSchedule(
  projectId: string,
  operatorId: string,
  jobId: string,
  expectedVersion: number,
): Promise<void> {
  return mutation(
    `/projects/${encodeURIComponent(projectId)}/jobs/${encodeURIComponent(jobId)}/schedule?expected_version=${expectedVersion}`,
    projectId,
    operatorId,
    "DELETE",
  );
}