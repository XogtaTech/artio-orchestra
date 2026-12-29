import { Fragment, useEffect, useMemo, useState } from "react";
import { cancelRun, cancelRunRequest, consoleAuthState, createCalendar, createEnvironment, createJob, createSchedule, deleteSchedule, initialProject, publishEvent, rememberProject, requestJobRun, setJobEnabled, setResourceCapacity, transportLabel } from "./api";
import { navigation, NavigationPalette, useTheme } from "./components/Navigation";
import type { Page } from "./components/Navigation";
import { useDashboard } from "./useDashboard";
import { buildLineage } from "./lineage";
import type { LineageNode } from "./lineage";
import type { ActiveEvent, AuditRecord, BusinessCalendar, BusinessCalendarInput, ChildAirflowHealthSummary, DashboardData, Environment, EnvironmentInput, Job, JobInput, Notification, ResourceCapacity, Run, RunEvidence, RunRequest, Schedule, ScheduleInput } from "./types";

const emptyData: DashboardData = { calendars: [], resources: [], events: [], environments: [], jobs: [], schedules: [], runRequests: [], runs: [], notifications: [], audit: [], childHealth: { project_id: "", evaluated_at: "", stale_after_seconds: 90, healthy: 0, stale: 0, unreported: 0, children: [] } };

const BUS_LABEL = transportLabel();

export function App() {
  const [page, setPage] = useState<Page>("overview");
  const [projectInput, setProjectInput] = useState(initialProject);
  const [projectId, setProjectId] = useState(projectInput);
  const [operatorId, setOperatorId] = useState("artio-orchestra-ui");
  const { theme } = useTheme();
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [navOpen, setNavOpen] = useState(false);
  const [runStatus, setRunStatus] = useState("");
  const dashboard = useDashboard(projectId, operatorId);
  const { loading, error, refresh } = dashboard;
  const data = dashboard.data ?? emptyData;
  function navigate(next: Page) {
    setPage(next); setNavOpen(false); setRunStatus("");
    // Closing the mobile disclosure must not leave focus on a hidden item.
    if (navOpen) document.getElementById("main")?.focus();
  }
  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setPaletteOpen((open) => !open);
      }
    }
    document.addEventListener("keydown", shortcut);
    return () => document.removeEventListener("keydown", shortcut);
  }, []);

  const title = navigation.find((item) => item.id === page)?.label ?? "Overview";
  useEffect(() => {
    document.title = `${title} · Artio Orchestra Orchestration`;
  }, [title]);
  const content = useMemo(() => {
    if (!projectId) return <Empty message="Enter a project above and press Apply. A platform operator can have the console open one by itself." />;
    if (loading) return <LoadingState />;
    if (error && !dashboard.data) return <ErrorState message={error} retry={refresh} />;
    switch (page) {
      case "jobs": return <JobsPage jobs={data.jobs} schedules={data.schedules} environments={data.environments} calendars={data.calendars} onCreate={async (value) => { await createJob(projectId, operatorId, value); await refresh(); }} onSchedule={async (jobId, value) => { await createSchedule(projectId, operatorId, jobId, value); await refresh(); }} onDeleteSchedule={async (jobId, version) => { await deleteSchedule(projectId, operatorId, jobId, version); await refresh(); }} onSetEnabled={async (job, enabled) => { await setJobEnabled(projectId, operatorId, job, enabled); await refresh(); }} onRun={async (jobId, parameters) => { await requestJobRun(projectId, operatorId, jobId, parameters); }} />;
      case "runs": return <RunsPage statusFilter={runStatus} setStatusFilter={setRunStatus} runs={data.runs} requests={data.runRequests} jobs={data.jobs} environments={data.environments} onCancelRequest={async (requestId) => { await cancelRunRequest(projectId, operatorId, requestId); await refresh(); }} onCancelRun={async (runId) => { await cancelRun(projectId, operatorId, runId); await refresh(); }} />;
      case "lineage": return <LineagePage jobs={data.jobs} schedules={data.schedules} runs={data.runs} />;
      case "airflow": return <AirflowPage jobs={data.jobs} schedules={data.schedules} environments={data.environments} childHealth={data.childHealth} />;
      case "environments": return <EnvironmentsPage environments={data.environments} onCreate={async (value) => { await createEnvironment(projectId, operatorId, value); await refresh(); }} />;
      case "calendars": return <CalendarsPage calendars={data.calendars} onCreate={async (value) => { await createCalendar(projectId, operatorId, value); await refresh(); }} />;
      case "resources": return <ResourcesPage resources={data.resources} onSet={async (resource, capacity) => { await setResourceCapacity(projectId, operatorId, resource, capacity); await refresh(); }} />;
      case "events": return <EventsPage events={data.events} onPublish={async (eventKey, occurrenceId) => { await publishEvent(projectId, operatorId, eventKey, occurrenceId); await refresh(); }} />;
      case "notifications": return <NotificationsPage notifications={data.notifications} />;
      case "audit": return <AuditPage records={data.audit} />;
      default: return <Overview data={data} navigate={navigate} inspectRuns={(status) => { setRunStatus(status); setPage("runs"); }} />;
    }
  }, [data, error, loading, page, refresh, runStatus, projectId, operatorId, navOpen]);

  function chooseProject(event: React.FormEvent) {
    event.preventDefault();
    const normalized = projectInput.trim();
    if (normalized) { setProjectId(normalized); setProjectInput(normalized); setRunStatus(""); rememberProject(normalized); }
  }

  return (
    <>
    <div className="app-shell" aria-hidden={paletteOpen || undefined}>
      <a className="skip-link" href="#main">Skip to main content</a>
      <aside className="rail">
        <a className="brand" href="#main" aria-label="Artio Orchestra home" onClick={() => navigate("overview")}>
          <img className="brand-mark" src="/apple-touch-icon.png" alt="" />
          <span><strong>Artio Orchestra</strong><small>by XogtaTech</small></span>
        </a>
        <button className="secondary-button mobile-nav-toggle" aria-expanded={navOpen} aria-controls="primary-navigation" onClick={() => setNavOpen(!navOpen)}>Menu · {navigation.find((item) => item.id === page)?.label}</button>
        <nav id="primary-navigation" className={navOpen ? "is-open" : ""} aria-label="Primary navigation">
          {["Workspace", "Operations", "Platform"].map((group) => <div className="nav-group" key={group}><p className="nav-group-label">{group}</p>{navigation.filter((item) => item.group === group).map((item) => (
            <button
              className={page === item.id ? "nav-item active" : "nav-item"}
              key={item.id}
              onClick={() => navigate(item.id)}
              aria-current={page === item.id ? "page" : undefined}
            >
              <span aria-hidden="true">{item.glyph}</span>{item.label}
            </button>
          ))}</div>)}
        </nav>
        <div className="rail-footer">
          <span className="eyebrow">Control plane</span>
          <span className={`health ${dashboard.status}`} role="status"><i />{!projectId ? "No project chosen" : ({ checking: "Checking API…", connected: "Connected to API", unavailable: "API unavailable", stale: "Stale data" })[dashboard.status]}</span>
          <small>{dashboard.updatedAt === undefined ? "No successful update yet" : <>Last updated <time dateTime={new Date(dashboard.updatedAt).toISOString()}>{new Date(dashboard.updatedAt).toLocaleTimeString()}</time></>}</small>
        </div>
      </aside>
      <main id="main" tabIndex={-1} aria-label="Main content">
        <header className="topbar">
          <div className="page-heading"><div className="breadcrumb"><span>Artio Orchestra</span><span aria-hidden="true">/</span><span>{projectId || "no project"}</span><span aria-hidden="true">/</span><span>{navigation.find((item) => item.id === page)?.group}</span></div><h1>{title}</h1></div>
          <div className="topbar-actions">
            <form onSubmit={chooseProject} className="project-form">
              <label htmlFor="project">Project</label>
              <input id="project" value={projectInput} onChange={(event) => setProjectInput(event.target.value)} />
              <button className="secondary-button" type="submit">Apply</button>
            </form>
            <label className="operator-field">Operator
              <input value={operatorId} onChange={(event) => setOperatorId(event.target.value)} />
            </label>
            <button className="secondary-button palette-trigger" onClick={() => setPaletteOpen(true)} aria-keyshortcuts="Meta+K Control+K">Go to… <kbd>⌘ / Ctrl K</kbd></button>
            <span className="theme-indicator" role="status" aria-live="polite" aria-atomic="true">System theme: {theme}</span>
            <button className="secondary-button" onClick={() => void refresh()}>Refresh</button>
          </div>
        </header>
        <section className="content" key={JSON.stringify([projectId, operatorId])}>
          {dashboard.status === "stale" && <p className="freshness-notice" role="status">Showing the last successful snapshot, not live data. {error ?? "No successful update in at least 45 seconds."} <button className="link-button" onClick={() => void refresh()}>Retry update</button></p>}
          {consoleAuthState() === "jwks-unconfigured" && (
            <p className="inline-notice">
              This Master requires OIDC authentication, but the console was opened without a
              session token. Sign in through your identity provider or ask the platform operator
              to configure console access; requests will fail until then.
            </p>
          )}
          {content}
        </section>
      </main>
    </div>
    {paletteOpen && <NavigationPalette navigate={navigate} close={() => setPaletteOpen(false)} />}
    </>
  );
}

function Overview({ data, navigate, inspectRuns }: { data: DashboardData; navigate: (page: Page) => void; inspectRuns: (status: string) => void }) {
  const scheduled = new Set(data.schedules.map((item) => item.job_id));
  return <>
    <div className="intro-row">
      <div><h2>Orchestration at a glance</h2><p>Definitions and placement currently registered for this project.</p></div>
      <span className="snapshot-label">Project snapshot</span>
    </div>
    <div className="metric-grid">
      <Metric label="Jobs" value={data.jobs.length} detail={`${data.jobs.filter((job) => job.enabled).length} enabled`} />
      <Metric label="Schedules" value={data.schedules.length} detail={`${data.jobs.length - scheduled.size} jobs unscheduled`} />
      <Metric label="Environments" value={data.environments.length} detail={`${new Set(data.environments.flatMap((item) => item.serving_agents)).size} serving agents`} />
      <Metric label="Recent runs" value={data.runs.length} detail={`${data.runs.filter((run) => run.status === "RUNNING").length} currently running`} />
    </div>
    <section className="attention-section" aria-labelledby="attention-title">
      <div className="section-heading"><div><h3 id="attention-title">Needs attention</h3><p>Observed in the loaded snapshot · up to 200 runs and 50 requests. Counts are not an SLA or overall health score.</p></div></div>
      <div className="attention-grid">
        <button className="attention-card" onClick={() => inspectRuns("FAILED")}><span className="status-text error">Failed runs</span><strong>{data.runs.filter((run) => run.status === "FAILED").length}</strong><span>Inspect failed outcomes <span aria-hidden="true">→</span></span></button>
        <button className="attention-card" onClick={() => inspectRuns("COMMITTED_PENDING")}><span className="status-text warning">Committed, evidence pending</span><strong>{data.runs.filter((run) => run.status === "COMMITTED_PENDING").length}</strong><span>Rows landed · deliver what is pending <span aria-hidden="true">→</span></span></button>
        <button className="attention-card" onClick={() => inspectRuns("PENDING")}><span className="status-text warning">Pending requests</span><strong>{data.runRequests.filter((request) => request.status === "PENDING").length}</strong><span>Review dispatch requests <span aria-hidden="true">→</span></span></button>
        <button className="attention-card" onClick={() => navigate("airflow")}><span className="status-text warning">Unreported children</span><strong>{data.childHealth.unreported ?? "—"}</strong><span>Inspect Airflow reports <span aria-hidden="true">→</span></span></button>
      </div>
    </section>
    <div className="split-grid">
      <Panel title="Schedule sheet" action="View jobs" onAction={() => navigate("jobs")}>
        {data.schedules.length ? data.schedules.slice(0, 6).map((item) => <ScheduleRow key={item.job_id} schedule={item} />) : <Empty message="No schedules are registered." />}
      </Panel>
      <Panel title="Run activity" action="View runs" onAction={() => navigate("runs")}>
        {data.runs.length ? data.runs.slice(0, 6).map((run) => <RunRow run={run} key={run.run_id} />) : <Empty message="No outcomes have been recorded for this project." />}
      </Panel>
    </div>
  </>;
}

function RunsPage({ runs, requests, jobs, environments, statusFilter, setStatusFilter, onCancelRequest, onCancelRun }: { runs: Run[]; requests: RunRequest[]; jobs: Job[]; environments: Environment[]; statusFilter: string; setStatusFilter: (status: string) => void; onCancelRequest: (requestId: string) => Promise<void>; onCancelRun: (runId: string) => Promise<void> }) {
  const [jobFilter, setJobFilter] = useState("");
  const [search, setSearch] = useState("");
  const query = search.trim().toLowerCase();
  const hasFilters = Boolean(query || jobFilter || statusFilter);
  const matchesJob = (jobId: string) => `${jobId} ${jobs.find((job) => job.job_id === jobId)?.name ?? ""}`.toLowerCase().includes(query);
  const filtered = runs.filter((run) =>
    (!jobFilter || run.job_id === jobFilter)
    && (!statusFilter || run.status === statusFilter)
    && (!query
      || matchesJob(run.job_id)
      || run.run_id.toLowerCase().includes(query)
      || run.correlation_id.toLowerCase().includes(query)),
  );
  const filteredRequests = requests.filter((request) => (!jobFilter || request.job_id === jobFilter)
    && (!statusFilter || request.status === statusFilter)
    && (!query || matchesJob(request.job_id) || `${request.request_id} ${request.correlation_id ?? ""}`.toLowerCase().includes(query)));
  const groups = useMemo(
    () => groupRunsByEnvironment(filtered, jobs, environments),
    [environments, filtered, jobs],
  );
  const jobsById = new Map(jobs.map((job) => [job.job_id, job]));
  return <div className="page-stack">
    <div className="intro-row">
      <div><h2>Runs</h2></div>
      <div className="button-group filter-bar">
        <select aria-label="Filter by status" value={statusFilter} onChange={(event) => setStatusFilter(event.target.value)}>
          <option value="">All statuses</option>
          {[...new Set(["FAILED", "COMMITTED_PENDING", "RUNNING", "SUCCESS", "CANCELLED", "PENDING", "DISPATCHED", "REJECTED", ...runs.map((run) => run.status), ...requests.map((request) => request.status)])].map((status) => <option key={status} value={status}>{pretty(status)}</option>)}
        </select>
        <select aria-label="Filter by job" value={jobFilter} onChange={(event) => setJobFilter(event.target.value)}>
          <option value="">All jobs</option>
          {jobs.map((job) => <option key={job.job_id} value={job.job_id}>{job.name}</option>)}
        </select>
        <input
          aria-label="Search runs"
          placeholder="Search job, run or correlation ID…"
          value={search}
          onChange={(event) => setSearch(event.target.value)}
        />
        {hasFilters && <button className="secondary-button" onClick={() => { setJobFilter(""); setSearch(""); setStatusFilter(""); }}>Clear filters</button>}
      </div>
    </div>
    <p className="result-count" role="status">{filtered.length} of {runs.length} runs · {filteredRequests.length} of {requests.length} requests</p>
    <Panel title="Run requests" subtitle="Manual commands accepted by the control plane">
    {filteredRequests.length ? <div className="table-scroll"><table><thead><tr><th>Request</th><th>Job</th><th>Operator</th><th>Requested</th><th>Dispatch correlation</th><th>Status</th><th>Actions</th></tr></thead><tbody>
      {filteredRequests.map((request) => <tr key={request.request_id}><td><strong>{request.request_id}</strong></td><td>{request.job_id}</td><td>{request.requested_by}</td><td>{new Date(request.requested_at).toLocaleString()}</td><td>{request.correlation_id ?? "—"}</td><td><span className={`status-text ${request.status === "DISPATCHED" ? "success" : request.status === "REJECTED" || request.status === "CANCELLED" ? "error" : "muted"}`}>{pretty(request.status)}</span></td><td>{request.status === "PENDING" ? <RunRequestCancel requestId={request.request_id} onCancel={onCancelRequest} /> : "—"}</td></tr>)}
    </tbody></table></div> : <Empty message={hasFilters ? "No requests match these filters." : "No manual run requests have been recorded."} />}
  </Panel>
  {groups.length ? groups.map((group) => <Panel key={group.key} title={group.title} subtitle={group.subtitle} aside={<RunTally runs={group.runs} />}>
    <div className="table-scroll"><table><thead><tr><th>Run</th><th>Job</th><th>Started</th><th>Duration</th><th>Exit</th><th>Status</th><th>Action</th></tr></thead><tbody>
      {group.runs.map((run) => <Fragment key={run.run_id}><tr><td><strong>{run.run_id}</strong><small>{run.correlation_id}</small></td><td>{run.job_id}</td><td>{run.started_at ? new Date(run.started_at).toLocaleString() : "—"}</td><td>{duration(run.duration_ms)}</td><td>{run.exit_code ?? "—"}</td><td><RunStatus status={run.status} /></td><td>{run.status === "RUNNING" && jobsById.get(run.job_id)?.launch_spec.execution_mode === "REMOTE" ? <ActiveRunCancel runId={run.run_id} onCancel={onCancelRun} /> : "—"}</td></tr>
        {run.evidence && <tr className="evidence-row"><td colSpan={7}><RunEvidenceSummary run={run} evidence={run.evidence} /></td></tr>}</Fragment>)}
    </tbody></table></div>
  </Panel>) : <Panel title="Run history" subtitle="Progress and terminal outcomes from serving agents">
    <Empty message={hasFilters ? "No runs match these filters. Clear filters to see all loaded outcomes." : "No outcomes have been recorded for this project."} />
  </Panel>}
  </div>;
}

type RunGroup = { key: string; title: string; subtitle: string; runs: Run[] };

function groupRunsByEnvironment(runs: Run[], jobs: Job[], environments: Environment[]): RunGroup[] {
  const jobsById = new Map(jobs.map((job) => [job.job_id, job]));
  const environmentsById = new Map(environments.map((environment) => [environment.environment_id, environment]));
  const groups = new Map<string, RunGroup>();
  for (const run of runs) {
    const reference = jobsById.get(run.job_id)?.launch_spec.target_environment_ref ?? "";
    const environment = environmentsById.get(reference);
    const group = groups.get(reference);
    if (group) {
      group.runs.push(run);
      continue;
    }
    groups.set(reference, {
      key: reference || "unplaced",
      title: environment?.name || reference || "Unplaced",
      subtitle: environment ? `${pretty(environment.kind)} · ${environment.region}` : reference ? "Environment is no longer registered" : "No job definition holds these runs",
      runs: [run],
    });
  }
  return [...groups.values()].sort((left, right) => left.title.localeCompare(right.title));
}

function RunTally({ runs }: { runs: Run[] }) {
  const counted = (status: Run["status"]) => runs.filter((run) => run.status === status).length;
  return <div className="run-tally">
    <span className="status-text success">✓ {counted("SUCCESS")}</span>
    <span className="status-text warning">● {counted("RUNNING")}</span>
    <span className="status-text error">× {counted("FAILED")}</span>
    {counted("COMMITTED_PENDING") > 0 && <span className="status-text warning" title="Committed, evidence pending">◐ {counted("COMMITTED_PENDING")}</span>}
    <span className="status-text muted">{runs.length} total</span>
  </div>;
}

function AirflowPage({ jobs, schedules, environments, childHealth }: { jobs: Job[]; schedules: Schedule[]; environments: Environment[]; childHealth: ChildAirflowHealthSummary }) {
  const jobsById = new Map(jobs.map((job) => [job.job_id, job]));
  const environmentsById = new Map(environments.map((environment) => [environment.environment_id, environment]));
  const children = Array.from(schedules.reduce<Map<string, Schedule[]>>((grouped, schedule) => {
    const childSchedules = grouped.get(schedule.child_airflow_ref) ?? [];
    childSchedules.push(schedule);
    grouped.set(schedule.child_airflow_ref, childSchedules);
    return grouped;
  }, new Map()));
  const healthByChild = new Map(childHealth.children.map((child) => [child.child_airflow_ref, child]));
  const healthyChildren = childHealth.healthy;
  return <>
    <div className="intro-row"><div><h2>Child Airflow topology</h2><p>Execution engines routed by schedule. Jobs are defined and operated here — the platform maintains one generic DAG per Child, so nothing is authored or deployed to Airflow.</p></div><span className={`status-text ${healthyChildren === children.length && children.length ? "success" : "warning"}`}>{healthyChildren} of {children.length} healthy</span></div>
    <div className="airflow-route" aria-label="Artio Orchestra execution route">
      <div><span className="eyebrow">Control plane</span><strong>Master dispatcher</strong><small>Global schedules</small></div><span aria-hidden="true">→</span>
      <div><span className="eyebrow">Event bus</span><strong>{BUS_LABEL}</strong><small>Work and outcomes</small></div><span aria-hidden="true">→</span>
      <div><span className="eyebrow">Execution engine</span><strong>Child Airflow</strong><small>One generic DAG — no DAGs to write</small></div><span aria-hidden="true">→</span>
      <div><span className="eyebrow">Placement</span><strong>Target runtime</strong><small>Local or managed</small></div>
    </div>
    {children.length ? <div className="airflow-grid">{children.map(([childRef, childSchedules]) => {
      const childJobs = childSchedules.map((schedule) => jobsById.get(schedule.job_id)).filter((job): job is Job => Boolean(job));
      const childEnvironments = Array.from(new Set(childJobs.map((job) => job.launch_spec.target_environment_ref))).map((environmentId) => environmentsById.get(environmentId)).filter((environment): environment is Environment => Boolean(environment));
      const agents = Array.from(new Set(childEnvironments.flatMap((environment) => environment.serving_agents)));
      const runtimes = Array.from(new Set(childJobs.map((job) => pretty(job.launch_spec.runtime_type))));
      const endpoint = childEnvironments.flatMap((environment) => Object.entries(environment.endpoints)).find(([name, value]) => /airflow|webserver/i.test(name) && /^https?:\/\//.test(value))?.[1];
      const heartbeat = healthByChild.get(childRef);
      const state = heartbeat?.status.toLowerCase() ?? "unreported";
      return <article className="airflow-child" key={childRef}>
        <header><div><span className="eyebrow">Child Airflow</span><h3>{childRef}</h3></div><div className="airflow-child-actions"><span className={`status-text ${state === "healthy" ? "success" : state === "stale" || state === "paused" ? "warning" : "muted"}`}>{state === "healthy" ? "● Healthy" : state === "paused" ? "● Paused" : state === "stale" ? "● Stale" : "— Not reported"}</span>{endpoint && <a className="secondary-button airflow-link" href={endpoint} target="_blank" rel="noreferrer">Open Airflow UI</a>}</div></header>
        {state === "paused" && <p className="inline-notice">Takes no work since {heartbeat?.paused_since ? new Date(heartbeat.paused_since).toLocaleString() : "a while"}: {heartbeat?.paused_reason || "no reason given"}. Jobs that run go on.</p>}
        <div className="airflow-facts"><div><span>Generic DAG</span><strong>artio_orchestra_generic{heartbeat?.generic_dag_version ? ` · v${heartbeat.generic_dag_version}` : ""}</strong></div><div><span>Airflow</span><strong>{heartbeat?.airflow_version ?? "Not reported"}</strong></div><div><span>Executor</span><strong>{heartbeat?.executor ?? "Not reported"}</strong></div><div><span>Triggerer</span><strong>{heartbeat?.triggerer_enabled == null ? "Not reported" : heartbeat.triggerer_enabled ? "Enabled" : "Disabled"}</strong></div></div>
        <dl><div><dt>Tenant</dt><dd>{Array.from(new Set(childSchedules.map((schedule) => schedule.tenant_id))).join(", ")}</dd></div><div><dt>Execution environment</dt><dd>{Array.from(new Set(childSchedules.map((schedule) => schedule.environment_name))).join(", ")}</dd></div><div><dt>Target environments</dt><dd>{childEnvironments.length ? childEnvironments.map((environment) => environment.name).join(", ") : "Not resolved"}</dd></div><div><dt>Serving agents</dt><dd>{agents.length ? agents.join(", ") : "Not resolved"}</dd></div><div><dt>Reporting agent</dt><dd>{heartbeat?.agent_id ?? "Not reported"}</dd></div><div><dt>Last heartbeat</dt><dd>{heartbeat?.reported_at ? new Date(heartbeat.reported_at).toLocaleString() : "Not reported"}</dd></div><div><dt>Runtimes</dt><dd>{runtimes.length ? runtimes.join(", ") : "No matching jobs"}</dd></div><div><dt>Triggers</dt><dd>{childSchedules.filter((schedule) => schedule.time_trigger).length} time · {childSchedules.filter((schedule) => schedule.event_trigger).length} event</dd></div></dl>
        <div className="airflow-jobs"><span className="eyebrow">Routed jobs</span>{childSchedules.map((schedule) => <div key={schedule.job_id}><strong>{jobsById.get(schedule.job_id)?.name ?? schedule.job_id}</strong><span>{scheduleLabel(schedule)}</span><small>{schedule.job_id}</small></div>)}</div>
      </article>;
    })}</div> : <Empty message="No schedules route work to a Child Airflow yet." />}
  </>;
}

function NotificationsPage({ notifications }: { notifications: Notification[] }) {
  return <Panel title="Notification outbox" subtitle="Durable messages awaiting or recording transport delivery">
    {notifications.length ? <div className="table-scroll"><table><thead><tr><th>Subject</th><th>Channel</th><th>Message</th><th>Attempts</th><th>Created</th><th>Status</th></tr></thead><tbody>
      {notifications.map((notification) => <tr key={notification.notification_id}><td><strong>{notification.subject}</strong><small>{notification.notification_id}</small></td><td>{notification.channel}</td><td>{notification.message}{notification.last_error && <small>{notification.last_error}</small>}{notification.via_proxy && <small>via egress proxy {notification.proxy}</small>}</td><td>{notification.attempt_count}</td><td>{new Date(notification.created_at).toLocaleString()}</td><td><span className={`status-text ${notification.status === "SENT" ? "success" : "muted"}`}>{pretty(notification.status)}</span></td></tr>)}
    </tbody></table></div> : <Empty message="No post-run notifications have been queued." />}
  </Panel>;
}

function RunRequestCancel({ requestId, onCancel }: { requestId: string; onCancel: (requestId: string) => Promise<void> }) {
  const [confirming, setConfirming] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  async function cancel() {
    if (!confirming) {
      setConfirming(true);
      return;
    }
    setSubmitting(true);
    setError(undefined);
    try {
      await onCancel(requestId);
      setConfirming(false);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to cancel request");
      setConfirming(false);
    } finally {
      setSubmitting(false);
    }
  }
  return <div className="table-action"><button className={confirming ? "danger-button" : "link-button"} disabled={submitting} onClick={cancel}>{submitting ? "Cancelling…" : confirming ? "Confirm cancel" : "Cancel request"}</button>{error && <small className="form-error">{error}</small>}</div>;
}

function ActiveRunCancel({ runId, onCancel }: { runId: string; onCancel: (runId: string) => Promise<void> }) {
  const [confirming, setConfirming] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  async function cancel() {
    if (!confirming) {
      setConfirming(true);
      return;
    }
    setSubmitting(true);
    setError(undefined);
    try {
      await onCancel(runId);
      setConfirming(false);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to cancel run");
      setConfirming(false);
    } finally {
      setSubmitting(false);
    }
  }
  return <div className="table-action"><button className={confirming ? "danger-button" : "link-button"} disabled={submitting} onClick={cancel}>{submitting ? "Cancelling…" : confirming ? "Confirm cancel" : "Cancel run"}</button>{error && <small className="form-error">{error}</small>}</div>;
}

function JobsPage({ jobs, schedules, environments, calendars, onCreate, onSchedule, onDeleteSchedule, onSetEnabled, onRun }: { jobs: Job[]; schedules: Schedule[]; environments: Environment[]; calendars: BusinessCalendar[]; onCreate: (value: JobInput) => Promise<void>; onSchedule: (jobId: string, value: ScheduleInput) => Promise<void>; onDeleteSchedule: (jobId: string, version: number) => Promise<void>; onSetEnabled: (job: Job, enabled: boolean) => Promise<void>; onRun: (jobId: string, parameters: Record<string, string>) => Promise<void> }) {
  const byJob = new Map(schedules.map((item) => [item.job_id, item]));
  const unscheduled = jobs.filter((job) => !byJob.has(job.job_id));
  const [authoring, setAuthoring] = useState<"job" | "schedule">();
  const [search, setSearch] = useState("");
  const query = search.trim().toLowerCase();
  const filtered = jobs.filter((job) => [job.job_id, job.name, job.launch_spec.runtime_type, pretty(job.launch_spec.runtime_type), job.launch_spec.target_environment_ref, environments.find((environment) => environment.environment_id === job.launch_spec.target_environment_ref)?.name ?? ""].some((value) => value.toLowerCase().includes(query)));
  return <><div className="intro-row"><div><h2>Job definitions</h2><p>Define jobs and schedules here as data — no DAG files to write, deploy, or version. The platform maps every definition onto one generic DAG per Child.</p></div><div className="button-group"><button className="secondary-button" disabled={!unscheduled.length} onClick={() => setAuthoring(authoring === "schedule" ? undefined : "schedule")}>New schedule</button><button className="primary-button" disabled={!environments.length} onClick={() => setAuthoring(authoring === "job" ? undefined : "job")}>New job</button></div></div>
    {!environments.length && <p className="inline-notice">Register a target environment before creating a job.</p>}
    {authoring === "job" && <JobForm environments={environments} onCreate={async (value) => { await onCreate(value); setAuthoring(undefined); }} />}
    {authoring === "schedule" && <ScheduleForm jobs={unscheduled} predecessors={jobs} calendars={calendars} knownGroups={[...new Set(schedules.map((item) => item.group_id).filter((value): value is string => Boolean(value)))].sort()} onCreate={async (jobId, value) => { await onSchedule(jobId, value); setAuthoring(undefined); }} />}
  <Panel title="Registered jobs">
    <div className="filter-bar jobs-toolbar"><label htmlFor="job-search">Search jobs</label><input id="job-search" placeholder="Job, name, runtime or environment…" value={search} onChange={(event) => setSearch(event.target.value)} />{search && <button className="secondary-button" onClick={() => setSearch("")}>Clear search</button>}<span className="result-count" role="status">{filtered.length} of {jobs.length} jobs</span></div>
    {filtered.length ? <div className="table-scroll"><table><thead><tr><th>Job</th><th>Runtime</th><th>Environment</th><th>Schedule</th><th>Priority</th><th>State</th><th>Actions</th></tr></thead><tbody>
      {filtered.map((job) => { const schedule = byJob.get(job.job_id); return <tr key={job.job_id}><td><strong>{job.name}</strong><small>{job.job_id}</small>{repeatable(job) !== undefined && <small>{repeatable(job) ? "Repeatable" : "Not repeatable"}</small>}</td><td>{pretty(job.launch_spec.runtime_type)}</td><td>{job.launch_spec.target_environment_ref}</td><td>{schedule ? scheduleLabel(schedule) : "Not scheduled"}</td><td>{job.priority}</td><td><span className={`status-text ${job.enabled ? "success" : "muted"}`}>{job.enabled ? "✓ Enabled" : "— Disabled"}</span></td><td><div className="table-actions">{schedule && job.enabled && <RunNow jobId={job.job_id} onRun={onRun} />}<JobActivation job={job} onSetEnabled={onSetEnabled} />{schedule && <ScheduleDelete jobId={job.job_id} version={schedule.version} onDelete={onDeleteSchedule} />}</div></td></tr>; })}
    </tbody></table></div> : <Empty message={query ? "No jobs match your search. Try a job name, runtime or environment." : "No job definitions are registered."} />}
  </Panel></>;
}

function RunNow({ jobId, onRun }: { jobId: string; onRun: (jobId: string, parameters: Record<string, string>) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [queued, setQueued] = useState(false);
  const [error, setError] = useState<string>();
  // Run parameters, as name=value pairs: what makes one job run in a
  // different mode — a full reload, one day's file — without a second
  // job definition. The job reads them as ARTIO_ORCHESTRA_PARAM_<NAME>.
  const [params, setParams] = useState("");
  async function run() {
    setSubmitting(true);
    setError(undefined);
    try {
      const parameters: Record<string, string> = {};
      for (const pair of params.split(/[,\s]+/).filter(Boolean)) {
        const eq = pair.indexOf("=");
        if (eq <= 0) throw new Error(`parameter "${pair}" is not name=value`);
        parameters[pair.slice(0, eq)] = pair.slice(eq + 1);
      }
      await onRun(jobId, parameters);
      setQueued(true);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to request run");
    } finally {
      setSubmitting(false);
    }
  }
  return <div className="table-action"><button className="link-button" disabled={submitting || queued} onClick={run}>{submitting ? "Queuing…" : queued ? "Queued" : "Run now"}</button><input className="run-params" placeholder="name=value" aria-label={`Run parameters for ${jobId}`} value={params} onChange={(e) => setParams(e.target.value)} disabled={submitting || queued} />{error && <small className="form-error">{error}</small>}</div>;
}

function JobActivation({ job, onSetEnabled }: { job: Job; onSetEnabled: (job: Job, enabled: boolean) => Promise<void> }) {
  const [confirming, setConfirming] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  async function update() {
    if (job.enabled && !confirming) {
      setConfirming(true);
      return;
    }
    setSubmitting(true);
    setError(undefined);
    try {
      await onSetEnabled(job, !job.enabled);
      setConfirming(false);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to update job");
      setConfirming(false);
    } finally {
      setSubmitting(false);
    }
  }
  const label = submitting ? "Updating…" : job.enabled ? confirming ? "Confirm disable" : "Disable" : "Enable";
  return <div className="table-action"><button className={confirming ? "danger-button" : "link-button"} disabled={submitting} onClick={update}>{label}</button>{error && <small className="form-error">{error}</small>}</div>;
}

function ScheduleDelete({ jobId, version, onDelete }: { jobId: string; version: number; onDelete: (jobId: string, version: number) => Promise<void> }) {
  const [confirming, setConfirming] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  async function remove() {
    if (!confirming) {
      setConfirming(true);
      return;
    }
    setSubmitting(true);
    setError(undefined);
    try {
      await onDelete(jobId, version);
      setConfirming(false);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to remove schedule");
      setConfirming(false);
    } finally {
      setSubmitting(false);
    }
  }
  return <div className="table-action"><button className={confirming ? "danger-button" : "link-button"} disabled={submitting} onClick={remove}>{submitting ? "Removing…" : confirming ? "Confirm remove" : "Remove schedule"}</button>{error && <small className="form-error">{error}</small>}</div>;
}

function ScheduleForm({ jobs, predecessors, calendars, knownGroups, onCreate }: { jobs: Job[]; predecessors: Job[]; calendars: BusinessCalendar[]; knownGroups: string[]; onCreate: (jobId: string, value: ScheduleInput) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  const [triggerKind, setTriggerKind] = useState<"time" | "event">("time");
  const [actionKind, setActionKind] = useState<"none" | "SET_SIGNAL" | "RERUN" | "FORCE_DOWNSTREAM" | "NOTIFY">("none");
  const [jobId, setJobId] = useState(jobs[0]?.job_id ?? "");
  const [dependencies, setDependencies] = useState<DependencyRow[]>([]);
  const [eventKeys, setEventKeys] = useState<string[]>([""]);

  const available = predecessors.filter((job) => job.job_id !== jobId);
  function addDependency(kind: DependencyRow["kind"]) {
    setDependencies((current) => [...current, { ...emptyDependency, kind, job_id: kind === "JOB" ? available[0]?.job_id ?? "" : "" }]);
  }
  function updateDependency(index: number, patch: Partial<DependencyRow>) {
    setDependencies((current) => current.map((row, position) => (position === index ? { ...row, ...patch } : row)));
  }
  function removeDependency(index: number) {
    setDependencies((current) => current.filter((_, position) => position !== index));
  }

  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    setSubmitting(true);
    setError(undefined);
    try {
      const resource = String(values.get("resource")).trim();
      const calendarId = String(values.get("business_calendar_id")).trim();
      const nthBusinessDay = String(values.get("nth_business_day")).trim();
      const resolvedDependencies = dependencies.map(buildDependency);
      const actionSignal = String(values.get("action_signal")).trim();
      const downstreamJobId = String(values.get("downstream_job_id")).trim();
      const notificationChannel = String(values.get("notification_channel")).trim();
      const timestamp = (name: string) => {
        const value = String(values.get(name)).trim();
        return value ? new Date(value).toISOString() : undefined;
      };
      const earliestStart = timestamp("earliest_start");
      const latestStart = timestamp("latest_start");
      const mustCompleteBy = timestamp("must_complete_by");
      if (nthBusinessDay && (!calendarId || Number(nthBusinessDay) === 0)) {
        throw new Error("Nth business day requires a calendar and cannot be zero");
      }
      if (earliestStart && latestStart && earliestStart > latestStart) {
        throw new Error("Earliest start cannot be after latest start");
      }
      if (mustCompleteBy && ((earliestStart && earliestStart >= mustCompleteBy) || (latestStart && latestStart >= mustCompleteBy))) {
        throw new Error("Completion deadline must be after start guards");
      }
      const trigger = triggerKind === "time" ? {
        time_trigger: {
          time_zone: String(values.get("time_zone")),
          cron: String(values.get("cron")),
          run_times: [],
          days_of_week: [],
          months: [],
          ...(calendarId ? { business_calendar_id: calendarId } : {}),
          ...(calendarId && nthBusinessDay ? { nth_business_day: Number(nthBusinessDay) } : {}),
        },
      } : { event_triggers: buildEventTriggers(eventKeys) };
      await onCreate(jobId, {
        tenant_id: String(values.get("tenant_id")),
        child_airflow_ref: String(values.get("child_airflow_ref")),
        environment_name: String(values.get("environment_name")),
        ...trigger,
        ...(resource ? { global_resource: { resource, amount: Number(values.get("resource_amount")) } } : {}),
        dependencies: resolvedDependencies,
        ...(String(values.get("group_id")).trim() ? { group_id: String(values.get("group_id")).trim() } : {}),
        dependency_logic: values.get("dependency_logic") as "ALL" | "ANY",
        local_trigger_details: {},
        actions: actionKind !== "none" ? [{
          on: values.get("action_on") as "SUCCESS" | "FAILURE" | "LATE" | "SLA_BREACH",
          action_type: actionKind,
          parameters: actionKind === "SET_SIGNAL" ? { signal: actionSignal } : actionKind === "FORCE_DOWNSTREAM" ? { job_id: downstreamJobId } : actionKind === "NOTIFY" ? { channel: notificationChannel } : {},
        }] : [],
        ...(earliestStart ? { earliest_start: earliestStart } : {}),
        ...(latestStart ? { latest_start: latestStart } : {}),
        ...(mustCompleteBy ? { must_complete_by: mustCompleteBy } : {}),
        misfire_policy: values.get("misfire_policy") as ScheduleInput["misfire_policy"],
      });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to create schedule");
    } finally {
      setSubmitting(false);
    }
  }

  return <form className="authoring-panel" onSubmit={submit}>
    <header><div><span className="eyebrow">Trigger</span><h3>Create schedule</h3></div><p>Choose one global trigger and an optional capacity guard.</p></header>
    <div className="form-grid">
      <label>Job<select name="job_id" value={jobId} onChange={(event) => setJobId(event.target.value)}>{jobs.map((job) => <option value={job.job_id} key={job.job_id}>{job.name}</option>)}</select></label>
      <label>Tenant ID<input name="tenant_id" required placeholder="xogta" /></label>
      <label>Airflow child<input name="child_airflow_ref" required placeholder="finance-child" /></label>
      <label>Execution environment<input name="environment_name" required defaultValue="production" /></label>
      <label>Trigger type<select value={triggerKind} onChange={(event) => setTriggerKind(event.target.value as "time" | "event")}><option value="time">Time / cron</option><option value="event">Event</option></select></label>
      {triggerKind === "time" && <><label>Time zone<input name="time_zone" required defaultValue="UTC" placeholder="America/New_York" /></label><label>Cron<input name="cron" required defaultValue="0 9 * * 1-5" /></label></>}
      <label>Schedule group<input name="group_id" list="artio-orchestra-schedule-groups" placeholder="nightly-extracts" /></label>
      {triggerKind === "time" && <><label>Business calendar<select name="business_calendar_id"><option value="">None</option>{calendars.map((calendar) => <option value={calendar.calendar_id} key={calendar.calendar_id}>{calendar.calendar_id}</option>)}</select></label><label>Nth business day<input name="nth_business_day" type="number" placeholder="-1 for last" /></label></>}
      <label>Misfire policy<select name="misfire_policy"><option>SKIP</option><option>RUN_ONCE</option><option>CATCH_UP</option></select></label>
      <label>Resource guard<input name="resource" placeholder="oracle-licenses" /></label>
      <label>Resource amount<input name="resource_amount" type="number" min="1" defaultValue="1" /></label>
      <label>Dependency grouping<select name="dependency_logic"><option>ALL</option><option>ANY</option></select></label>
      <label>Earliest start<input name="earliest_start" type="datetime-local" /></label>
      <label>Latest start<input name="latest_start" type="datetime-local" /></label>
      <label>Must complete by<input name="must_complete_by" type="datetime-local" /></label>
      <label>Post-run action<select value={actionKind} onChange={(event) => setActionKind(event.target.value as typeof actionKind)}><option value="none">None</option><option value="SET_SIGNAL">Set signal</option><option value="RERUN">Rerun once</option><option value="FORCE_DOWNSTREAM">Force downstream</option><option value="NOTIFY">Notify channel</option></select></label>
      {actionKind !== "none" && <label>Action event<select name="action_on" defaultValue={actionKind === "RERUN" ? "FAILURE" : "SUCCESS"}><option>SUCCESS</option><option>FAILURE</option><option>LATE</option><option>SLA_BREACH</option></select></label>}
      {actionKind === "SET_SIGNAL" && <label className="span-two">Signal name<input name="action_signal" required placeholder="finance.ledger.complete" /></label>}
      {actionKind === "FORCE_DOWNSTREAM" && <label className="span-two">Downstream job<select name="downstream_job_id" required>{predecessors.filter((job) => job.job_id !== jobId).map((job) => <option value={job.job_id} key={job.job_id}>{job.name}</option>)}</select></label>}
      {actionKind === "NOTIFY" && <label className="span-two">Notification channel<input name="notification_channel" required placeholder="finance-ops" /></label>}
    </div>
    <datalist id="artio-orchestra-schedule-groups">{knownGroups.map((group) => <option value={group} key={group} />)}</datalist>
    {triggerKind === "event" && <section className="repeat-list">
      <header>
        <div><span className="eyebrow">Events</span><p>Any one of these events releases the schedule.</p></div>
        <div className="button-group"><button type="button" className="secondary-button" onClick={() => setEventKeys((current) => [...current, ""])}>Add event</button></div>
      </header>
      {eventKeys.map((key, index) => (
        <div className="repeat-row event-row" key={index}>
          <label>Event key<input value={key} onChange={(event) => setEventKeys((current) => current.map((value, position) => (position === index ? event.target.value : value)))} placeholder="finance.ledger.ready" /></label>
          {eventKeys.length > 1 && <button type="button" className="danger-button" onClick={() => setEventKeys((current) => current.filter((_, position) => position !== index))} aria-label={`Remove event ${index + 1}`}>Remove</button>}
        </div>
      ))}
    </section>}
    <section className="repeat-list">
      <header>
        <div><span className="eyebrow">Conditions</span><p>Every upstream job and named signal this schedule waits for. Dependency grouping decides whether all or any must be met.</p></div>
        <div className="button-group">
          <button type="button" className="secondary-button" disabled={!available.length} onClick={() => addDependency("JOB")}>Add job</button>
          <button type="button" className="secondary-button" onClick={() => addDependency("SIGNAL")}>Add signal</button>
          <button type="button" className="secondary-button" onClick={() => addDependency("GROUP")}>Add group</button>
        </div>
      </header>
      {dependencies.length ? dependencies.map((row, index) => (
        <div className="repeat-row" key={index}>
          <label>Type<select value={row.kind} onChange={(event) => updateDependency(index, { kind: event.target.value as DependencyRow["kind"] })}><option value="JOB">Upstream job</option><option value="SIGNAL">Named signal</option><option value="GROUP">Job group</option></select></label>
          {row.kind === "JOB"
            ? <label>Upstream job<select value={row.job_id} onChange={(event) => updateDependency(index, { job_id: event.target.value })}>{available.map((job) => <option value={job.job_id} key={job.job_id}>{job.name}</option>)}</select></label>
            : row.kind === "GROUP"
              ? <label>Group name<input value={row.group_id} onChange={(event) => updateDependency(index, { group_id: event.target.value })} list="artio-orchestra-schedule-groups" placeholder="nightly-extracts" /></label>
              : <label>Signal token<input value={row.named_token} onChange={(event) => updateDependency(index, { named_token: event.target.value })} placeholder="finance.ledger.ready" /></label>}
          <label>Condition<select value={row.condition} disabled={row.kind === "SIGNAL"} onChange={(event) => updateDependency(index, { condition: event.target.value as DependencyRow["condition"] })}><option>SUCCESS</option><option>FAILURE</option><option>DONE</option><option>STARTED</option></select></label>
          <label>Exit codes<input value={row.exit_codes} disabled={row.kind === "SIGNAL"} onChange={(event) => updateDependency(index, { exit_codes: event.target.value })} placeholder="0, 2" /></label>
          <label>Lookback seconds<input value={row.lookback_seconds} type="number" min="0" disabled={row.kind === "SIGNAL"} onChange={(event) => updateDependency(index, { lookback_seconds: event.target.value })} placeholder="3600" /></label>
          <button type="button" className="danger-button" onClick={() => removeDependency(index)} aria-label={`Remove condition ${index + 1}`}>Remove</button>
        </div>
      )) : <p className="empty-inline">No conditions. This schedule fires on its trigger alone.</p>}
    </section>
    {error && <p className="form-error" role="alert">{error}</p>}
    <footer><button className="primary-button" disabled={submitting}>{submitting ? "Scheduling…" : "Create schedule"}</button></footer>
  </form>;
}

type DependencyRow = {
  kind: "JOB" | "SIGNAL" | "GROUP";
  job_id: string;
  named_token: string;
  group_id: string;
  condition: "SUCCESS" | "FAILURE" | "DONE" | "STARTED";
  exit_codes: string;
  lookback_seconds: string;
};

const emptyDependency: DependencyRow = { kind: "JOB", job_id: "", named_token: "", group_id: "", condition: "SUCCESS", exit_codes: "", lookback_seconds: "" };

export function buildEventTriggers(keys: string[]): Array<{ event_key: string }> {
  const trimmed = keys.map((key) => key.trim()).filter(Boolean);
  if (!trimmed.length) throw new Error("An event trigger needs at least one event key");
  if (new Set(trimmed).size !== trimmed.length) throw new Error("Event keys must be distinct");
  return trimmed.map((event_key) => ({ event_key }));
}

export function buildDependency(row: DependencyRow): ScheduleInput["dependencies"][number] {
  const lookback = row.lookback_seconds.trim();
  if (row.kind === "SIGNAL") {
    const token = row.named_token.trim();
    if (!token) throw new Error("Every signal condition needs a token");
    // The scheduler matches a raised signal by name; run predicates do not apply.
    return { condition: "SUCCESS", named_token: token, cross_project: false, exit_codes: [] };
  }
  const exitCodes = row.exit_codes.split(",").map((value) => value.trim()).filter(Boolean).map(Number);
  if (exitCodes.some((value) => !Number.isInteger(value))) throw new Error("Exit codes must be comma-separated integers");
  const predicates = {
    condition: row.condition,
    cross_project: false as const,
    exit_codes: exitCodes,
    ...(lookback ? { lookback_seconds: Number(lookback) } : {}),
  };
  if (row.kind === "GROUP") {
    const group = row.group_id.trim();
    if (!group) throw new Error("Every group condition needs a group name");
    // Every schedule carrying this group must satisfy the condition.
    return { ...predicates, group_id: group };
  }
  if (!row.job_id.trim()) throw new Error("Every job condition needs an upstream job");
  return { ...predicates, job_id: row.job_id.trim() };
}

type JobRuntime = "PYTHON" | "JAR" | "SHELL" | "SPARK" | "SQL" | "CONTAINER" | "DATABRICKS" | "LAMBDA" | "DATAFLOW" | "CLOUD_FUNCTION" | "EMR" | "DATAPROC" | "GLUE" | "AZURE_SYNAPSE" | "AZURE_FUNCTIONS";
type RuntimeTargetField = { name: string; label: string; required?: boolean; multiline?: boolean; placeholder: string };
type RuntimeDefinition = { mode: "LOCAL_POD" | "REMOTE"; environmentKind: Environment["kind"]; fields: RuntimeTargetField[] };

const localRuntimes: JobRuntime[] = ["PYTHON", "JAR", "SHELL", "SPARK", "SQL", "CONTAINER"];
const managedRuntimes: JobRuntime[] = ["DATABRICKS", "LAMBDA", "DATAFLOW", "CLOUD_FUNCTION", "EMR", "DATAPROC", "GLUE", "AZURE_SYNAPSE", "AZURE_FUNCTIONS"];
const localDefinition: RuntimeDefinition = { mode: "LOCAL_POD", environmentKind: "K8S_CLUSTER", fields: [] };
const runtimeDefinitions: Record<JobRuntime, RuntimeDefinition> = {
  PYTHON: localDefinition,
  JAR: localDefinition,
  SHELL: localDefinition,
  SPARK: localDefinition,
  SQL: localDefinition,
  CONTAINER: localDefinition,
  DATABRICKS: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "json", label: "Run configuration", required: true, multiline: true, placeholder: '{"spark_python_task":{"python_file":"dbfs:/jobs/ledger.py"}}' }] },
  LAMBDA: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "function_name", label: "Function name", required: true, placeholder: "daily-ledger" }, { name: "payload", label: "Payload", multiline: true, placeholder: '{"date":"2026-07-29"}' }] },
  DATAFLOW: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "project_id", label: "GCP project ID", placeholder: "finance-prod" }, { name: "location", label: "Location", required: true, placeholder: "us-central1" }, { name: "body", label: "Flex Template launch body", required: true, multiline: true, placeholder: '{"launchParameter":{"jobName":"daily-ledger","containerSpecGcsPath":"gs://templates/ledger.json"}}' }] },
  CLOUD_FUNCTION: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "project_id", label: "GCP project ID", placeholder: "finance-prod" }, { name: "location", label: "Location", required: true, placeholder: "us-central1" }, { name: "function_id", label: "Function ID", required: true, placeholder: "daily-ledger" }, { name: "input_data", label: "Input data", multiline: true, placeholder: '{"date":"2026-07-29"}' }] },
  EMR: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "job_flow_id", label: "Cluster ID", placeholder: "j-2AXXXXXXGAPLF" }, { name: "job_flow_name", label: "Cluster name", placeholder: "finance-spark" }, { name: "steps", label: "Steps", required: true, multiline: true, placeholder: '[{"Name":"daily-ledger","HadoopJarStep":{"Jar":"command-runner.jar","Args":["spark-submit","s3://jobs/ledger.py"]}}]' }] },
  DATAPROC: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "project_id", label: "GCP project ID", placeholder: "finance-prod" }, { name: "region", label: "Region", required: true, placeholder: "us-central1" }, { name: "job", label: "Job", required: true, multiline: true, placeholder: '{"placement":{"clusterName":"finance-spark"},"pysparkJob":{"mainPythonFileUri":"gs://jobs/ledger.py"}}' }] },
  GLUE: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "job_name", label: "Glue job name", required: true, placeholder: "daily-ledger" }, { name: "arguments", label: "Arguments", multiline: true, placeholder: '{"--date":"2026-07-29"}' }] },
  AZURE_SYNAPSE: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "spark_pool", label: "Spark pool", required: true, placeholder: "finance-spark" }, { name: "payload", label: "Batch payload", required: true, multiline: true, placeholder: '{"name":"daily-ledger","file":"abfss://jobs/ledger.py"}' }] },
  AZURE_FUNCTIONS: { mode: "REMOTE", environmentKind: "CLOUD_PROJECT", fields: [{ name: "http_conn_id", label: "Airflow HTTP connection", required: true, placeholder: "azure_functions_finance" }, { name: "endpoint", label: "Function endpoint", required: true, placeholder: "api/daily-ledger" }, { name: "payload", label: "Payload", multiline: true, placeholder: '{"date":"2026-07-29"}' }] },
};

function JobForm({ environments, onCreate }: { environments: Environment[]; onCreate: (value: JobInput) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  const [runtime, setRuntime] = useState<JobRuntime>("PYTHON");
  const definition = runtimeDefinitions[runtime];
  const compatibleEnvironments = environments.filter((environment) => environment.kind === definition.environmentKind);

  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    setSubmitting(true);
    setError(undefined);
    try {
      const timeout = String(values.get("timeout_seconds")).trim();
      const targetEnvironment = String(values.get("target_environment_ref")).trim();
      if (!targetEnvironment) throw new Error(`Register a ${definition.environmentKind === "K8S_CLUSTER" ? "Kubernetes cluster" : "cloud project"} environment for this runtime`);
      const targetRef = Object.fromEntries(definition.fields.map((field) => [field.name, String(values.get(field.name)).trim()]).filter(([, value]) => value));
      if (runtime === "EMR" && !targetRef.job_flow_id && !targetRef.job_flow_name) throw new Error("EMR requires a cluster ID or cluster name");
      const image = String(values.get("image") ?? "").trim();
      const command = String(values.get("command") ?? "").trim().split(/\s+/).filter(Boolean);
      const extraAttributes = encodeExtraAttributes(String(values.get("extra_attributes") ?? ""));
      await onCreate({
        job_id: String(values.get("job_id")),
        name: String(values.get("name")),
        job_type: String(values.get("job_type")),
        launch_spec: {
          runtime_type: runtime,
          target_environment_ref: targetEnvironment,
          execution_mode: definition.mode,
          ...(definition.mode === "LOCAL_POD" ? { image, command } : { command: [], target_ref: targetRef }),
        },
        dependencies: [],
        priority: Number(values.get("priority")),
        timeout_seconds: timeout ? Number(timeout) : undefined,
        extra_attributes_base64: extraAttributes,
        enabled: true,
      });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to create job");
    } finally {
      setSubmitting(false);
    }
  }

  return <form className="authoring-panel" onSubmit={submit}>
    <header><div><span className="eyebrow">Definition</span><h3>Create job</h3></div><p>{definition.mode === "LOCAL_POD" ? "Kubernetes runtime" : "Managed service runtime"}</p></header>
    <div className="form-grid">
      <label>Job ID<input name="job_id" required pattern="[a-z0-9](?:[a-z0-9._]|-)*" placeholder="daily-ledger" /></label>
      <label>Display name<input name="name" required placeholder="Daily ledger" /></label>
      <label>Job type<input name="job_type" required defaultValue="batch" /></label>
      <label>Runtime<select name="runtime_type" value={runtime} onChange={(event) => setRuntime(event.target.value as JobRuntime)}><optgroup label="Local / Kubernetes">{localRuntimes.map((value) => <option value={value} key={value}>{pretty(value)}</option>)}</optgroup><optgroup label="Managed services">{managedRuntimes.map((value) => <option value={value} key={value}>{pretty(value)}</option>)}</optgroup></select></label>
      <label>Target environment<select name="target_environment_ref" required key={runtime}><option value="">{compatibleEnvironments.length ? "Select environment" : `No ${definition.environmentKind === "K8S_CLUSTER" ? "Kubernetes" : "cloud project"} environments`}</option>{compatibleEnvironments.map((value) => <option value={value.environment_id} key={value.environment_id}>{value.name}</option>)}</select></label>
      {definition.mode === "LOCAL_POD" ? <><label>Container image<input name="image" required placeholder="registry.example/jobs:latest" /></label><label className="span-two">Command<input name="command" required placeholder="python -m jobs.daily_ledger" /></label></> : definition.fields.map((field) => <label className={field.multiline ? "span-two" : undefined} key={field.name}>{field.label}{field.multiline ? <textarea name={field.name} required={field.required} rows={4} placeholder={field.placeholder} /> : <input name={field.name} required={field.required} placeholder={field.placeholder} />}</label>)}
      <label>Priority<input name="priority" type="number" defaultValue="0" /></label>
      <label>Timeout seconds<input name="timeout_seconds" type="number" min="1" placeholder="900" /></label>
    </div>
    <details className="disclosure">
      <summary>Extra attributes</summary>
      <div className="disclosure-body">
        <p>Opaque to Artio Orchestra. Forwarded to the job runtime byte-for-byte and never interpreted by the platform — anything the platform must act on belongs in a standard field.</p>
        <label>Extra attributes JSON<textarea name="extra_attributes" rows={6} spellCheck={false} placeholder={'{\n  "dataset": "ledger",\n  "region": "emea"\n}'} /></label>
      </div>
    </details>
    {error && <p className="form-error" role="alert">{error}</p>}
    <footer><button className="primary-button" disabled={submitting}>{submitting ? "Creating…" : "Create job"}</button></footer>
  </form>;
}

function EnvironmentsPage({ environments, onCreate }: { environments: Environment[]; onCreate: (value: EnvironmentInput) => Promise<void> }) {
  const [authoring, setAuthoring] = useState(false);
  return <><div className="intro-row"><div><h2>Target environments</h2><p>Runtime placement stays independent from runtime type.</p></div><button className="primary-button" onClick={() => setAuthoring(!authoring)}>{authoring ? "Close" : "New environment"}</button></div>
    {authoring && <EnvironmentForm onCreate={async (value) => { await onCreate(value); setAuthoring(false); }} />}
    {environments.length ? <div className="card-grid">{environments.map((environment) => <article className="environment-card" key={environment.environment_id}>
      <div className="card-heading"><span className="environment-icon">{environment.kind === "K8S_CLUSTER" ? "K8s" : "☁"}</span><div><h3>{environment.name}</h3><p>{environment.environment_id}</p></div><span className="status-text success">● Ready</span></div>
      <dl><div><dt>Kind</dt><dd>{pretty(environment.kind)}</dd></div><div><dt>Region</dt><dd>{environment.region}</dd></div><div><dt>Identity</dt><dd>{environment.runtime_identity_ref}</dd></div><div><dt>Serving agents</dt><dd>{environment.serving_agents.join(", ")}</dd></div></dl>
    </article>)}</div> : <Empty message="No target environments are registered." />}
  </>;
}

function CalendarsPage({ calendars, onCreate }: { calendars: BusinessCalendar[]; onCreate: (value: BusinessCalendarInput) => Promise<void> }) {
  const [authoring, setAuthoring] = useState(false);
  return <><div className="intro-row"><div><h2>Business calendars</h2><p>Shared working-day rules for cron and calendar triggers.</p></div><button className="primary-button" onClick={() => setAuthoring(!authoring)}>{authoring ? "Close" : "New calendar"}</button></div>
    {authoring && <CalendarForm onCreate={async (value) => { await onCreate(value); setAuthoring(false); }} />}
    {calendars.length ? <div className="card-grid">{calendars.map((calendar) => <article className="environment-card" key={calendar.calendar_id}>
      <div className="card-heading"><span className="environment-icon">Cal</span><div><h3>{calendar.calendar_id}</h3><p>{calendar.time_zone}</p></div><span className="status-text success">● Active</span></div>
      <dl><div><dt>Working days</dt><dd>{calendar.working_weekdays.map((day) => weekdayName(day)).join(", ")}</dd></div><div><dt>Version</dt><dd>{calendar.version}</dd></div><div><dt>Holidays</dt><dd>{calendar.holidays.length ? calendar.holidays.join(", ") : "None"}</dd></div><div><dt>Overrides</dt><dd>{calendar.additional_business_days.length ? calendar.additional_business_days.join(", ") : "None"}</dd></div></dl>
    </article>)}</div> : <Empty message="No business calendars are registered." />}
  </>;
}

function ResourcesPage({ resources, onSet }: { resources: ResourceCapacity[]; onSet: (resource: string, capacity: number) => Promise<void> }) {
  const [authoring, setAuthoring] = useState(false);
  return <><div className="intro-row"><div><h2>Global resources</h2><p>Project capacity shared across scheduler dispatches.</p></div><button className="primary-button" onClick={() => setAuthoring(!authoring)}>{authoring ? "Close" : "Set capacity"}</button></div>
    {authoring && <ResourceForm onSet={async (resource, capacity) => { await onSet(resource, capacity); setAuthoring(false); }} />}
    <Panel title="Capacity ledger" subtitle="Availability excludes active reservations">
      {resources.length ? <div className="table-scroll"><table><thead><tr><th>Resource</th><th>Capacity</th><th>Reserved</th><th>Available</th><th>Utilization</th></tr></thead><tbody>{resources.map((resource) => {
        const reserved = resource.capacity - resource.available;
        const utilization = resource.capacity ? Math.round((reserved / resource.capacity) * 100) : 0;
        return <tr key={resource.resource}><td><strong>{resource.resource}</strong></td><td>{resource.capacity}</td><td>{reserved}</td><td>{resource.available}</td><td><span className={`status-text ${utilization >= 90 ? "error" : utilization >= 70 ? "warning" : "success"}`}>{utilization}%</span></td></tr>;
      })}</tbody></table></div> : <Empty message="No project resource capacities are configured." />}
    </Panel>
  </>;
}

function EventsPage({ events, onPublish }: { events: ActiveEvent[]; onPublish: (eventKey: string, occurrenceId?: string) => Promise<void> }) {
  const [authoring, setAuthoring] = useState(false);
  return <><div className="intro-row"><div><h2>Scheduler events</h2><p>Durable project occurrences waiting for event-triggered schedules.</p></div><button className="primary-button" onClick={() => setAuthoring(!authoring)}>{authoring ? "Close" : "Publish event"}</button></div>
    {authoring && <EventForm onPublish={async (eventKey, occurrenceId) => { await onPublish(eventKey, occurrenceId); setAuthoring(false); }} />}
    <Panel title="Active occurrences" subtitle="Consumed events leave this queue">
      {events.length ? <div className="table-scroll"><table><thead><tr><th>Event key</th><th>Occurrence</th><th>Occurred</th><th>State</th></tr></thead><tbody>{events.map((event) => <tr key={event.occurrence_id}><td><strong>{event.event_key}</strong></td><td>{event.occurrence_id}</td><td>{new Date(event.occurred_at).toLocaleString()}</td><td><span className="status-text warning">● Pending</span></td></tr>)}</tbody></table></div> : <Empty message="No active scheduler events." />}
    </Panel>
  </>;
}

function EventForm({ onPublish }: { onPublish: (eventKey: string, occurrenceId?: string) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    setSubmitting(true);
    setError(undefined);
    try {
      const occurrence = String(values.get("occurrence_id")).trim();
      await onPublish(String(values.get("event_key")), occurrence || undefined);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to publish event");
    } finally {
      setSubmitting(false);
    }
  }
  return <form className="authoring-panel compact-form" onSubmit={submit}>
    <header><div><span className="eyebrow">Occurrence</span><h3>Publish scheduler event</h3></div><p>Reuse an occurrence ID to make producer retries idempotent.</p></header>
    <div className="form-grid"><label>Event key<input name="event_key" required placeholder="finance.ledger.ready" /></label><label>Occurrence ID<input name="occurrence_id" placeholder="ledger-2026-07-31" /></label></div>
    {error && <p className="form-error" role="alert">{error}</p>}
    <footer><button className="primary-button" disabled={submitting}>{submitting ? "Publishing…" : "Publish event"}</button></footer>
  </form>;
}

function ResourceForm({ onSet }: { onSet: (resource: string, capacity: number) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();
  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    setSubmitting(true);
    setError(undefined);
    try {
      await onSet(String(values.get("resource")), Number(values.get("capacity")));
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to set resource capacity");
    } finally {
      setSubmitting(false);
    }
  }
  return <form className="authoring-panel compact-form" onSubmit={submit}>
    <header><div><span className="eyebrow">Capacity</span><h3>Set project resource</h3></div><p>Capacity cannot be reduced below active reservations.</p></header>
    <div className="form-grid"><label>Resource name<input name="resource" required pattern="[a-z0-9](?:[a-z0-9._]|-)*" placeholder="oracle-licenses" /></label><label>Capacity<input name="capacity" type="number" min="0" required defaultValue="1" /></label></div>
    {error && <p className="form-error" role="alert">{error}</p>}
    <footer><button className="primary-button" disabled={submitting}>{submitting ? "Saving…" : "Set capacity"}</button></footer>
  </form>;
}

function CalendarForm({ onCreate }: { onCreate: (value: BusinessCalendarInput) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();

  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    const dates = (name: string) => String(values.get(name)).split(",").map((value) => value.trim()).filter(Boolean);
    setSubmitting(true);
    setError(undefined);
    try {
      await onCreate({
        calendar_id: String(values.get("calendar_id")),
        time_zone: String(values.get("time_zone")),
        working_weekdays: values.getAll("working_weekdays").map(Number),
        holidays: dates("holidays"),
        additional_business_days: dates("additional_business_days"),
      });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to create calendar");
    } finally {
      setSubmitting(false);
    }
  }

  return <form className="authoring-panel" onSubmit={submit}>
    <header><div><span className="eyebrow">Calendar rules</span><h3>Create business calendar</h3></div><p>Dates use ISO format and are evaluated in the selected time zone.</p></header>
    <div className="form-grid">
      <label>Calendar ID<input name="calendar_id" required pattern="[a-z0-9](?:[a-z0-9._]|-)*" placeholder="us-business-days" /></label>
      <label>Time zone<input name="time_zone" required defaultValue="UTC" placeholder="America/New_York" /></label>
      <fieldset className="weekday-field"><legend>Working weekdays</legend>{["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"].map((day, index) => <label key={day}><input type="checkbox" name="working_weekdays" value={index} defaultChecked={index < 5} />{day}</label>)}</fieldset>
      <label className="span-two">Holidays<input name="holidays" placeholder="2026-12-25, 2027-01-01" /></label>
      <label>Additional business days<input name="additional_business_days" placeholder="2026-07-04" /></label>
    </div>
    {error && <p className="form-error" role="alert">{error}</p>}
    <footer><button className="primary-button" disabled={submitting}>{submitting ? "Creating…" : "Create calendar"}</button></footer>
  </form>;
}

function EnvironmentForm({ onCreate }: { onCreate: (value: EnvironmentInput) => Promise<void> }) {
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string>();

  async function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    setSubmitting(true);
    setError(undefined);
    try {
      const airflowUi = String(values.get("airflow_ui")).trim();
      await onCreate({
        environment_id: String(values.get("environment_id")),
        name: String(values.get("name")),
        kind: String(values.get("kind")) as EnvironmentInput["kind"],
        region: String(values.get("region")),
        runtime_identity_ref: String(values.get("runtime_identity_ref")),
        serving_agents: String(values.get("serving_agents")).split(",").map((value) => value.trim()).filter(Boolean),
        endpoints: airflowUi ? { airflow_ui: airflowUi } : {},
      });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to create environment");
    } finally {
      setSubmitting(false);
    }
  }

  return <form className="authoring-panel" onSubmit={submit}>
    <header><div><span className="eyebrow">Registry</span><h3>Create target environment</h3></div><p>Identity references remain handles; credentials never enter Artio Orchestra.</p></header>
    <div className="form-grid">
      <label>Environment ID<input name="environment_id" required pattern="[a-z0-9](?:[a-z0-9._]|-)*" placeholder="finance-prod" /></label>
      <label>Display name<input name="name" required placeholder="Finance production" /></label>
      <label>Kind<select name="kind"><option value="K8S_CLUSTER">Kubernetes cluster</option><option value="CLOUD_PROJECT">Cloud project</option></select></label>
      <label>Region<input name="region" required placeholder="us-east-1" /></label>
      <label>Runtime identity<input name="runtime_identity_ref" required placeholder="irsa:finance-runtime" /></label>
      <label>Serving agents<input name="serving_agents" required placeholder="finance-agent-a, finance-agent-b" /></label>
      <label>Airflow UI URL<input name="airflow_ui" type="url" placeholder="https://airflow.finance.example" /></label>
    </div>
    {error && <p className="form-error" role="alert">{error}</p>}
    <footer><button className="primary-button" disabled={submitting}>{submitting ? "Creating…" : "Create environment"}</button></footer>
  </form>;
}

function LineagePage({ jobs, schedules, runs }: { jobs: Job[]; schedules: Schedule[]; runs: Run[] }) {
  const [jobId, setJobId] = useState(jobs[0]?.job_id ?? "");
  const selected = jobs.some((job) => job.job_id === jobId) ? jobId : jobs[0]?.job_id ?? "";
  const lineage = useMemo(() => buildLineage(selected, jobs, schedules, runs), [jobs, runs, schedules, selected]);

  if (!jobs.length) return <Empty message="No job definitions are registered." />;

  const lanes: Array<{ title: string; detail: string; nodes: LineageNode[]; focus?: boolean }> = [
    { title: "Upstream · 2", detail: "Two levels before", nodes: lineage.parents[1] ?? [] },
    { title: "Upstream · 1", detail: "Directly before", nodes: lineage.parents[0] ?? [] },
    { title: "Selected job", detail: "Lineage centre", nodes: lineage.focus ? [lineage.focus] : [], focus: true },
    { title: "Downstream · 1", detail: "Directly after", nodes: lineage.children[0] ?? [] },
    { title: "Downstream · 2", detail: "Two levels after", nodes: lineage.children[1] ?? [] },
  ];
  const total = lanes.reduce((count, lane) => count + (lane.focus ? 0 : lane.nodes.length), 0);

  return <>
    <div className="intro-row">
      <div><h2>Dependency lineage</h2><p>Two levels of upstream and downstream work around one job. Hover or focus a block for its details.</p></div>
      <label className="operator-field">Job
        <select value={selected} onChange={(event) => setJobId(event.target.value)}>
          {jobs.map((job) => <option value={job.job_id} key={job.job_id}>{job.name}</option>)}
        </select>
      </label>
    </div>
    {total === 0 && <p className="inline-notice">This job has no scheduled dependencies in either direction.</p>}
    <div className="lineage-board">
      {lanes.map((lane) => (
        <section className={lane.focus ? "lineage-lane is-focus" : "lineage-lane"} key={lane.title} aria-label={lane.title}>
          <header><span className="eyebrow">{lane.title}</span><small>{lane.detail}</small></header>
          {lane.nodes.length
            ? lane.nodes.map((node) => <LineageBlock node={node} focus={lane.focus} key={node.key} />)
            : <p className="lineage-empty">—</p>}
        </section>
      ))}
    </div>
  </>;
}

function LineageBlock({ node, focus }: { node: LineageNode; focus?: boolean }) {
  const status = node.run?.status;
  const tone = status ? statusTone(status) : "muted";
  const mark = status ? statusMark(status) : "—";
  return (
    <div className={`lineage-block${focus ? " is-focus" : ""}${node.kind === "SIGNAL" ? " is-signal" : ""}`} tabIndex={0}>
      <span className="eyebrow">{node.kind === "SIGNAL" ? "Signal" : pretty(node.runtime_type ?? "job")}</span>
      <strong>{node.name}</strong>
      {node.kind === "JOB" && <span className={`status-text ${tone}`}>{mark} {status ? pretty(status) : "No runs"}</span>}
      <div className="lineage-details" role="tooltip">
        <dl>
          <div><dt>{node.kind === "SIGNAL" ? "Signal" : "Job"}</dt><dd>{node.job_id}</dd></div>
          {node.kind === "JOB" && <>
            <div><dt>Runtime</dt><dd>{pretty(node.runtime_type ?? "—")}</dd></div>
            <div><dt>Environment</dt><dd>{node.environment_ref ?? "—"}</dd></div>
            <div><dt>Schedule</dt><dd>{node.schedule ? scheduleLabel(node.schedule) : "Not scheduled"}</dd></div>
            <div><dt>State</dt><dd>{node.enabled === false ? "Disabled" : "Enabled"}</dd></div>
            <div><dt>Last run</dt><dd>{status ? `${pretty(status)}${node.run?.duration_ms !== undefined ? ` · ${duration(node.run.duration_ms)}` : ""}` : "None recorded"}</dd></div>
          </>}
          {node.edges.length > 0 && <div className="span-two"><dt>Gated by</dt><dd>{node.edges.map((edge, index) => <span key={index}>{pretty(edge.condition)}{edge.via_group ? ` · group ${edge.via_group}` : ""}{index < node.edges.length - 1 ? ", " : ""}</span>)}</dd></div>}
        </dl>
      </div>
    </div>
  );
}

function AuditPage({ records }: { records: AuditRecord[] }) {
  return <Panel title="Operator audit" subtitle="Mutation metadata only; request bodies are never retained">
    {records.length ? <div className="audit-list">{records.map((record) => <div className="audit-row" key={record.audit_id}><span className={`method method-${record.method.toLowerCase()}`}>{record.method}</span><div><strong>{record.path}</strong><small>{record.operator_id} · {new Date(record.occurred_at).toLocaleString()}</small></div><span className={`status-text ${record.status_code < 400 ? "success" : "error"}`}>{record.status_code}</span></div>)}</div> : <Empty message="No operator mutations have been recorded." />}
  </Panel>;
}

function Metric({ label, value, detail }: { label: string; value: number; detail: string }) { return <article className="metric"><span className="eyebrow">{label}</span><strong>{value}</strong><small>{detail}</small></article>; }
function Panel({ title, subtitle, action, onAction, aside, children }: React.PropsWithChildren<{ title: string; subtitle?: string; action?: string; onAction?: () => void; aside?: React.ReactNode }>) { return <section className="panel"><header><div><h3>{title}</h3>{subtitle && <p>{subtitle}</p>}</div>{aside}{action && <button className="link-button" onClick={onAction}>{action} →</button>}</header>{children}</section>; }
function ScheduleRow({ schedule }: { schedule: Schedule }) { return <div className="schedule-row"><div><strong>{schedule.job_id}</strong><small>{schedule.environment_name} · {schedule.time_trigger?.time_zone ?? "Event driven"}</small></div><span>{scheduleLabel(schedule)}</span><span className="policy">{pretty(schedule.misfire_policy)}</span></div>; }
function RunRow({ run }: { run: Run }) { return <div className="run-row"><div><strong>{run.job_id}</strong><small>{run.started_at ? new Date(run.started_at).toLocaleString() : run.run_id}</small></div><span>{duration(run.duration_ms)}</span><RunStatus status={run.status} /></div>; }
function RunStatus({ status }: { status: Run["status"] }) { return <span className={`status-text ${statusTone(status)}`}>{statusMark(status)} {pretty(status)}</span>; }
function statusTone(status: Run["status"]) { return status === "SUCCESS" ? "success" : status === "FAILED" ? "error" : status === "RUNNING" || status === "COMMITTED_PENDING" ? "warning" : "muted"; }
function statusMark(status: Run["status"]) { return status === "SUCCESS" ? "✓" : status === "FAILED" ? "×" : status === "RUNNING" ? "●" : status === "COMMITTED_PENDING" ? "◐" : "—"; }
function dqTone(verdict: string) { return verdict === "pass" ? "success" : verdict === "fail" ? "error" : verdict === "warn" || verdict === "indeterminate" ? "warning" : "muted"; }

/** What a run's evidence says: whether Orchestra holds the bundle, what is
 *  still pending after a commit, and the bundle's delivery and DQ verdicts —
 *  with the reason for a check that did not apply or could not compare. */
function RunEvidenceSummary({ run, evidence }: { run: Run; evidence: RunEvidence }) {
  const delivery = evidence.delivery;
  const state = evidence.run_state;
  const resend = delivery?.rows_must_not_be_resent || state?.rows_must_not_be_resent;
  return <div className="run-evidence">
    <div className="run-evidence-line">
      <span className="eyebrow">Evidence</span>
      <span className={`status-text ${evidence.evidence === "DELIVERED" ? "success" : evidence.evidence === "PENDING" ? "warning" : evidence.evidence === "REJECTED" || evidence.evidence === "MISSING" ? "error" : "muted"}`}>{pretty(evidence.evidence)}</span>
      {evidence.native_run_id && <small>artio-run {evidence.native_run_id}</small>}
      {(delivery?.data ?? state?.data) && <span>Data {pretty(delivery?.data ?? state?.data ?? "")}</span>}
      {(delivery?.checkpoint ?? state?.checkpoint) && <span>Checkpoint {pretty(delivery?.checkpoint ?? state?.checkpoint ?? "")}</span>}
      {resend && !(run.status === "FAILED" && state?.repeatable) && <strong className="status-text warning">Rows must not be resent</strong>}
      {state?.repeatable && <span>Declared repeatable</span>}
    </div>
    {(evidence.evidence === "REJECTED" || evidence.evidence === "MISSING") && state?.evidence_error && <p className="run-evidence-note">Evidence {evidence.evidence === "REJECTED" ? "refused" : "missing"}: {state.evidence_error}</p>}
    {run.status === "COMMITTED_PENDING" && <p className="run-evidence-note">Rows committed{evidence.pending.length ? ` · pending: ${evidence.pending.join(", ")}` : ""}. Do not rerun this window{evidence.pending.includes("evidence") ? "; deliver what is pending (artio-run evidence retry, then submit the bundle) and the run succeeds" : ""}.</p>}
    {(run.status === "COMMITTED_PENDING" || (run.status === "FAILED" && resend)) && state?.guidance && <p className="run-evidence-note">{state.guidance}</p>}
    {evidence.dq.length > 0 && <ul className="dq-list" aria-label="Data quality">
      {evidence.dq.map((item, index) => <li key={`${item.check}-${index}`}><span className={`status-text ${dqTone(item.verdict)}`}>{pretty(item.verdict)}</span> <strong>{item.check}</strong>{item.reason ? <small> — {item.reason}</small> : item.detail ? <small> — {item.detail}</small> : null}</li>)}
    </ul>}
  </div>;
}
function LoadingState() { return <div className="state"><span className="spinner" /><h2>Loading project</h2><p>Reading registry and schedule state.</p></div>; }
function ErrorState({ message, retry }: { message: string; retry: () => void }) { return <div className="state error-state"><h2>Unable to load project</h2><p>{message}</p><button className="primary-button" onClick={retry}>Try again</button></div>; }
function Empty({ message }: { message: string }) { return <div className="empty"><span aria-hidden="true">◇</span><p>{message}</p></div>; }
function scheduleLabel(schedule: Schedule) { return schedule.time_trigger?.cron ?? schedule.time_trigger?.run_times?.join(", ") ?? schedule.event_trigger?.event_key ?? "Conditional"; }
function duration(value?: number) { if (value === undefined) return "—"; if (value < 1000) return `${value} ms`; return `${(value / 1000).toFixed(value < 10000 ? 1 : 0)} s`; }
function weekdayName(value: number) { return ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][value] ?? String(value); }
function pretty(value: string) { return value.toLowerCase().replaceAll("_", " ").replace(/\b\w/g, (letter) => letter.toUpperCase()); }

/** Whether a governed job declares that a run of it can be repeated without
 *  harm: a run that may have loaded rows is then sent again by itself.
 *  Undefined for a job without governance, which declares nothing. */
export function repeatable(job: Pick<Job, "extra_attributes_base64">): boolean | undefined {
  try {
    const governance = JSON.parse(atob(job.extra_attributes_base64)).artio_orchestra_governance;
    return governance && typeof governance === "object" ? governance.repeatable === true : undefined;
  } catch {
    return undefined;
  }
}

export function encodeExtraAttributes(raw: string) {
  const trimmed = raw.trim();
  if (!trimmed) return "";
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    throw new Error("Extra attributes must be valid JSON");
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("Extra attributes must be a JSON object");
  const bytes = new TextEncoder().encode(trimmed);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
}