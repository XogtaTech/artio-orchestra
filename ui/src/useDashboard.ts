import { useCallback, useEffect, useRef, useState } from "react";
import { loadDashboard } from "./api";
import type { DashboardData } from "./types";

export const STALE_AFTER_MS = 45_000;
type Snapshot = { scope: string; data?: DashboardData; updatedAt?: number; error?: string; checking: boolean };

// Only a complete dashboard response is a successful update. Snapshots are
// in-memory and scoped to BOTH project and operator; no credentials are cached.
export function useDashboard(projectId: string, operatorId: string) {
  const scope = JSON.stringify([projectId, operatorId]);
  const currentScope = useRef(scope);
  currentScope.current = scope;
  const generation = useRef(0);
  const inFlight = useRef(false);
  const mounted = useRef(true);
  const [snapshot, setSnapshot] = useState<Snapshot>({ scope, checking: false });
  const [now, setNow] = useState(Date.now);

  const refresh = useCallback(async (options?: { background?: boolean }) => {
    if (!projectId || !mounted.current || currentScope.current !== scope || document.visibilityState === "hidden") return;
    if (options?.background && inFlight.current) return;
    const requestGeneration = ++generation.current;
    const isCurrent = () => mounted.current && currentScope.current === scope && requestGeneration === generation.current;
    inFlight.current = true;
    setSnapshot((previous) => ({ ...(previous.scope === scope ? previous : { scope }), checking: true }));
    try {
      const data = await loadDashboard(projectId, operatorId);
      if (!isCurrent()) return;
      const updatedAt = Date.now();
      setNow(updatedAt);
      setSnapshot({ scope, data, updatedAt, checking: false });
    } catch {
      // Do not surface provider response bodies in shared console status.
      if (!isCurrent()) return;
      setSnapshot((previous) => ({ ...previous, checking: false, error: "Could not update this project. Check API access and authentication, then retry." }));
    } finally {
      if (isCurrent()) inFlight.current = false;
    }
  }, [scope, projectId, operatorId]);

  useEffect(() => {
    mounted.current = true;
    inFlight.current = false;
    void refresh();
    const timer = window.setInterval(() => {
      if (document.visibilityState !== "hidden") void refresh({ background: true });
    }, 15_000);
    const clock = window.setInterval(() => {
      if (document.visibilityState !== "hidden") setNow(Date.now());
    }, 5_000);
    const resume = () => {
      if (document.visibilityState !== "hidden") {
        setNow(Date.now());
        void refresh();
      }
    };
    document.addEventListener("visibilitychange", resume);
    return () => {
      mounted.current = false;
      ++generation.current;
      window.clearInterval(timer);
      window.clearInterval(clock);
      document.removeEventListener("visibilitychange", resume);
    };
  }, [refresh]);

  const current = snapshot.scope === scope ? snapshot : { scope, checking: true };
  const aged = current.updatedAt !== undefined && now - current.updatedAt >= STALE_AFTER_MS;
  const status = current.data && (current.error || aged) ? "stale" : current.checking ? "checking" : current.error ? "unavailable" : current.data ? "connected" : "checking";
  return { ...current, status, refresh, loading: !current.data && !current.error };
}