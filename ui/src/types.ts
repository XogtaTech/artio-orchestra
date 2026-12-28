export type Environment = {
  environment_id: string;
  name: string;
  kind: "K8S_CLUSTER" | "CLOUD_PROJECT";
  project_id: string;
  region: string;
  runtime_identity_ref: string;
  serving_agents: string[];
  endpoints: Record<string, string>;
  version: number;
};

export type EnvironmentInput = Omit<Environment, "project_id" | "version">;

export type BusinessCalendar = {
  calendar_id: string;
  project_id: string;
  time_zone: string;
  working_weekdays: number[];
  holidays: string[];
  additional_business_days: string[];
  version: number;
};

export type BusinessCalendarInput = Omit<BusinessCalendar, "project_id" | "version">;

export type ResourceCapacity = {
  project_id: string;
  resource: string;
  capacity: number;
  available: number;
};

export type ActiveEvent = {
  project_id: string;
  event_key: string;
  occurrence_id: string;
  occurred_at: string;
};

export type Job = JobInput & {
  project_id: string;
  version: number;
};

export type JobInput = {
  job_id: string;
  name: string;
  job_type: string;
  launch_spec: {
    runtime_type: string;
    target_environment_ref: string;
    execution_mode: "LOCAL_POD" | "REMOTE";
    resources?: {
      cpu?: string;
      memory?: string;
      gpu: number;
      pool?: string;
      amount: number;
      max_concurrent?: number;
      lock_mode: "SHARED" | "EXCLUSIVE";
    };
    image?: string;
    entrypoint?: string;
    command?: string[];
    args?: string[];
    env?: Record<string, string>;
    artifact_ref?: string;
    target_ref?: Record<string, string>;
    runtime_identity_ref?: string;
  };
  dependencies: string[];
  priority: number;
  timeout_seconds?: number;
  extra_attributes_base64: string;
  enabled: boolean;
};

export type Schedule = {
  project_id: string;
  job_id: string;
  version: number;
  tenant_id: string;
  child_airflow_ref: string;
  environment_name: string;
  time_trigger?: { time_zone: string; cron?: string; run_times: string[] };
  event_trigger?: { event_key: string };
  event_triggers?: Array<{ event_key: string }>;
  global_resource?: { resource: string; amount: number };
  misfire_policy: "SKIP" | "RUN_ONCE" | "CATCH_UP";
  group_id?: string;
  // The API returns the full condition list; lineage is derived from it.
  dependencies?: ScheduleInput["dependencies"];
  dependency_logic?: "ALL" | "ANY";
};

export type ScheduleInput = {
  tenant_id: string;
  child_airflow_ref: string;
  environment_name: string;
  time_trigger?: {
    time_zone: string;
    cron: string;
    run_times: string[];
    days_of_week: number[];
    months: number[];
    business_calendar_id?: string;
    nth_business_day?: number;
  };
  // Any one of these events releases the schedule.
  event_triggers?: Array<{ event_key: string }>;
  global_resource?: { resource: string; amount: number };
  // Schedules sharing a group_id form a group that others can depend on.
  group_id?: string;
  // Exactly one of job_id, named_token, or group_id identifies each condition.
  // A group condition waits for every schedule carrying that group_id.
  dependencies: Array<{
    condition: "SUCCESS" | "FAILURE" | "DONE" | "STARTED";
    job_id?: string;
    named_token?: string;
    group_id?: string;
    cross_project: false;
    exit_codes: number[];
    lookback_seconds?: number;
  }>;
  dependency_logic: "ALL" | "ANY";
  local_trigger_details: Record<string, string>;
  actions: Array<{
    on: "SUCCESS" | "FAILURE" | "LATE" | "SLA_BREACH";
    action_type: "SET_SIGNAL" | "RERUN" | "FORCE_DOWNSTREAM" | "NOTIFY";
    parameters: { signal?: string; job_id?: string; channel?: string };
  }>;
  earliest_start?: string;
  latest_start?: string;
  must_complete_by?: string;
  misfire_policy: "SKIP" | "RUN_ONCE" | "CATCH_UP";
};

export type AuditRecord = {
  audit_id: string;
  request_id: string;
  occurred_at: string;
  operator_id: string;
  project_id: string;
  method: string;
  path: string;
  status_code: number;
};

/** The bundle's `delivery`: what happened to the run's rows and checkpoint. */
export type RunDelivery = {
  data?: string | null;
  checkpoint?: string | null;
  rows_must_not_be_resent?: boolean | null;
};

/** One data-quality verdict. not_applicable is a check with nothing to
 *  compare; indeterminate is a comparison that could not be made. Neither is
 *  a pass. */
export type DQResult = {
  check: string;
  verdict: "pass" | "warn" | "fail" | "not_applicable" | "indeterminate" | string;
  detail?: string | null;
  reason?: string | null;
  on_fail?: string | null;
};

/** artio-run's run-state.json, as the Agent read it when the run ended. */
export type RunStateRecord = {
  native_run_id?: string | null;
  data?: string | null;
  checkpoint?: string | null;
  evidence?: string | null;
  evidence_error?: string | null;
  rows_must_not_be_resent?: boolean | null;
  /** The job declared, when it ran, that running it a second time does no harm. */
  repeatable?: boolean | null;
  guidance?: string | null;
  run_dir?: string | null;
  pending: string[];
};

/** A run's evidence: DELIVERED (Orchestra holds the signed bundle),
 *  PENDING (expected, not yet arrived), REJECTED (refused; run_state's
 *  evidence_error says why), MISSING (a failed run left none) or
 *  NOT_REQUESTED. */
export type RunEvidence = {
  evidence: "DELIVERED" | "PENDING" | "REJECTED" | "MISSING" | "NOT_REQUESTED" | string;
  signature?: "RECORDED" | "NOT_RECORDED" | string;
  agent_id?: string | null;
  native_run_id?: string | null;
  pending: string[];
  run_state?: RunStateRecord | null;
  delivery?: RunDelivery | null;
  dq: DQResult[];
  resolved_at?: string | null;
};

export type Run = {
  project_id: string;
  job_id: string;
  run_id: string;
  correlation_id: string;
  /** COMMITTED_PENDING: the rows are in the destination and the evidence,
   *  checkpoint or archive is still pending. Never retried. */
  status: "SUCCESS" | "FAILED" | "RUNNING" | "SKIPPED" | "CANCELLED" | "COMMITTED_PENDING";
  started_at?: string;
  ended_at?: string;
  duration_ms?: number;
  exit_code?: number;
  error?: string;
  metrics: Record<string, number>;
  outputs: Record<string, string>;
  artifact_refs: string[];
  produced_datasets: string[];
  downstream_signals: string[];
  updated_at: string;
  evidence?: RunEvidence | null;
  /** The egress proxy (scheme://host:port, credentials REDACTED) the Agent ran it with; null when direct. */
  proxy?: string | null;
};

export type RunRequest = {
  request_id: string;
  project_id: string;
  job_id: string;
  requested_by: string;
  requested_at: string;
  status: "PENDING" | "CLAIMED" | "DISPATCHED" | "REJECTED" | "CANCELLED";
  message_id?: string;
  correlation_id?: string;
  dispatched_at?: string;
};

export type Notification = {
  notification_id: string;
  project_id: string;
  channel: string;
  subject: string;
  message: string;
  created_at: string;
  status: "PENDING" | "CLAIMED" | "SENT";
  attempt_count: number;
  available_at: string | null;
  claimed_at: string | null;
  last_error: string | null;
  via_proxy?: boolean;
  proxy?: string | null;
};

export type ChildAirflowHealth = {
  project_id: string;
  child_airflow_ref: string;
  status: "HEALTHY" | "PAUSED" | "STALE" | "UNREPORTED";
  /** Since when the Agent takes no work, and why. */
  paused_since?: string | null;
  paused_reason?: string | null;
  agent_id: string | null;
  reported_at: string | null;
  airflow_version: string | null;
  executor: string | null;
  triggerer_enabled: boolean | null;
  generic_dag_version: string | null;
};

export type ChildAirflowHealthSummary = {
  project_id: string;
  evaluated_at: string;
  stale_after_seconds: number;
  healthy: number;
  paused?: number;
  stale: number;
  unreported: number;
  children: ChildAirflowHealth[];
};

export type DashboardData = {
  calendars: BusinessCalendar[];
  resources: ResourceCapacity[];
  events: ActiveEvent[];
  environments: Environment[];
  jobs: Job[];
  schedules: Schedule[];
  runRequests: RunRequest[];
  runs: Run[];
  notifications: Notification[];
  audit: AuditRecord[];
  childHealth: ChildAirflowHealthSummary;
};