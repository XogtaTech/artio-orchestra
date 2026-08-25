# tests — integration & end-to-end

## What to build here
- E2E: define a job → Master scheduler fires → ③ dispatched → agent consumes →
  generic DAG launches a driver → ④ returns → downstream signal fires.
- Contract tests against `schemas/` (compat gate).
- Multi-environment matrix (local pod + a mocked remote driver).
