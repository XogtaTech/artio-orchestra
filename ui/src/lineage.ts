import type { Job, Run, Schedule } from "./types";

/** How an edge into a node is gated. */
export type LineageEdge = {
  condition: string;
  /** Set when the edge came from a group condition rather than a direct job link. */
  via_group?: string;
};

export type LineageNode = {
  key: string;
  kind: "JOB" | "SIGNAL";
  job_id: string;
  name: string;
  runtime_type?: string;
  environment_ref?: string;
  enabled?: boolean;
  schedule?: Schedule;
  run?: Run;
  /** Every edge that links this node towards the focus job. */
  edges: LineageEdge[];
};

export type Lineage = {
  focus?: LineageNode;
  /** Index 0 is the immediate level; index 1 is one further out. */
  parents: LineageNode[][];
  children: LineageNode[][];
};

const DEPTH = 2;

type JobEdge = { from: string; to: string; edge: LineageEdge };

/**
 * Resolve dependency records into job-to-job edges.
 *
 * A group condition contributes one edge per member of that group, because the
 * schedule waits for every member individually.
 */
export function dependencyEdges(schedules: Schedule[]): JobEdge[] {
  const membersByGroup = new Map<string, string[]>();
  for (const schedule of schedules) {
    if (!schedule.group_id) continue;
    const members = membersByGroup.get(schedule.group_id) ?? [];
    members.push(schedule.job_id);
    membersByGroup.set(schedule.group_id, members);
  }

  const edges: JobEdge[] = [];
  for (const schedule of schedules) {
    for (const dependency of schedule.dependencies ?? []) {
      if (dependency.group_id) {
        for (const member of membersByGroup.get(dependency.group_id) ?? []) {
          if (member === schedule.job_id) continue;
          edges.push({
            from: member,
            to: schedule.job_id,
            edge: { condition: dependency.condition, via_group: dependency.group_id },
          });
        }
        continue;
      }
      if (dependency.job_id) {
        edges.push({
          from: dependency.job_id,
          to: schedule.job_id,
          edge: { condition: dependency.condition },
        });
      }
    }
  }
  return edges;
}

function signalNodes(schedule: Schedule | undefined): LineageNode[] {
  if (!schedule) return [];
  return (schedule.dependencies ?? [])
    .filter((dependency) => Boolean(dependency.named_token))
    .map((dependency) => ({
      key: `signal:${dependency.named_token}`,
      kind: "SIGNAL" as const,
      job_id: dependency.named_token as string,
      name: dependency.named_token as string,
      edges: [{ condition: dependency.condition }],
    }));
}

/**
 * Build the lineage around one job: DEPTH levels of upstream jobs and DEPTH
 * levels of downstream jobs.
 *
 * A job reachable at two distances is kept at the nearest one, so a block never
 * appears twice in the same direction.
 */
export function buildLineage(
  jobId: string,
  jobs: Job[],
  schedules: Schedule[],
  runs: Run[] = [],
): Lineage {
  const jobsById = new Map(jobs.map((job) => [job.job_id, job]));
  const schedulesByJob = new Map(schedules.map((schedule) => [schedule.job_id, schedule]));
  const latestRun = new Map<string, Run>();
  for (const run of runs) {
    if (!latestRun.has(run.job_id)) latestRun.set(run.job_id, run);
  }

  const node = (id: string, edges: LineageEdge[]): LineageNode => {
    const job = jobsById.get(id);
    return {
      key: `job:${id}`,
      kind: "JOB",
      job_id: id,
      name: job?.name ?? id,
      runtime_type: job?.launch_spec.runtime_type,
      environment_ref: job?.launch_spec.target_environment_ref,
      enabled: job?.enabled,
      schedule: schedulesByJob.get(id),
      run: latestRun.get(id),
      edges,
    };
  };

  if (!jobsById.has(jobId)) return { parents: [], children: [] };

  const edges = dependencyEdges(schedules);
  const walk = (direction: "up" | "down"): LineageNode[][] => {
    const levels: LineageNode[][] = [];
    const seen = new Set<string>([jobId]);
    let frontier = [jobId];
    for (let depth = 0; depth < DEPTH; depth += 1) {
      const collected = new Map<string, LineageEdge[]>();
      for (const current of frontier) {
        const matches = edges.filter((item) => (direction === "up" ? item.to : item.from) === current);
        for (const match of matches) {
          const neighbour = direction === "up" ? match.from : match.to;
          if (seen.has(neighbour)) continue;
          collected.set(neighbour, [...(collected.get(neighbour) ?? []), match.edge]);
        }
      }
      if (!collected.size) break;
      for (const id of collected.keys()) seen.add(id);
      levels.push(
        [...collected.entries()]
          .map(([id, itemEdges]) => node(id, itemEdges))
          .sort((left, right) => left.name.localeCompare(right.name)),
      );
      frontier = [...collected.keys()];
    }
    return levels;
  };

  const parents = walk("up");
  // Signals gate the focus job directly, so they belong on the nearest level.
  const signals = signalNodes(schedulesByJob.get(jobId));
  if (signals.length) {
    parents[0] = [...(parents[0] ?? []), ...signals];
  }

  return { focus: node(jobId, []), parents, children: walk("down") };
}
