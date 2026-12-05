# Spot-first execution and preemption recovery

Artio Orchestra dispatches eligible workloads to a preferred spot pool and falls back to
a distinct on-demand pool when spot capacity is unavailable or an active spot
execution is preempted. The policy is explicit in `RuntimeResources`:

```python
RuntimeResources(
    pool="spark-spot",
    capacity_class=CapacityClass.SPOT_FIRST,
    fallback_pool="spark-on-demand",
    checkpoint_enabled=True,
)
```

`SPOT_FIRST` requires both pool names and rejects identical pools. Standard
workloads cannot set a fallback. Capacity selection tries the spot pool first
and acquires on-demand only when the preferred pool cannot satisfy the request.
The selected pool is passed to the runtime plan and persisted with the active
execution.

## Driver contract

Drivers report interruption with a typed `PreemptionNotice`; Artio Orchestra does not
classify free-form stderr. A notice contains a non-empty provider reason and may
carry a checkpoint reference. When checkpointing is enabled and the notice has
no reference, a driver implementing `CheckpointingRuntimeDriver` is asked to
create one. The same protocol resumes the fallback execution.

Drivers without checkpoint support restart the workload on on-demand. Jobs
that are not restart-safe must not opt into `SPOT_FIRST` without a
checkpoint-capable driver.

## Delivery and recovery

Artio Orchestra does not publish a terminal outcome or acknowledge the work record when
spot is preempted. It durably records the reason, checkpoint, fallback pool,
selected pool, and preemption count while retaining the original run identity.
The in-process consumer advances the pending fallback even though a live Kafka
consumer will not receive the uncommitted record again. After a process crash,
Kafka redelivers the uncommitted record and the execution store directs the new
consumer straight to the fallback pool and checkpoint.

This recovery state is intentionally not a retry-attempt graph. Cross-system
attempt linking remains the separate XG-12 requirement.

## Validation boundary

Unit tests cover spot-first capacity selection, no early acknowledgement,
checkpoint creation, on-demand resume, journal close/reopen, and consumer
restart. Deployment acceptance still requires each cloud adapter to translate
its provider interruption signal into `PreemptionNotice` and a fault run that
forces real spot reclamation while observing the configured checkpoint store.