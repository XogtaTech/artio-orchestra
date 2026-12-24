"""How a retention purge spends its time, for the Master and the Agent alike."""

from time import monotonic
from typing import Callable, Dict, Mapping, Set, Tuple

# A run purges in batches, one table after another, for about a second in all,
# and while any table still has overdue rows the next run follows ten seconds
# later. A backlog drains without holding up the process, whose own thread
# runs the purge.
PURGE_SECONDS = 1.0
BACKLOG_INTERVAL_SECONDS = 10.0


def drain(
    purges: Mapping[str, Callable[[], int]], batch_size: int
) -> Tuple[Dict[str, int], Set[str]]:
    """Batches, each its own short transaction, until none is due or time is up.

    Each purge removes one batch and says how many rows that was. A pass takes
    one batch from every table still behind, so each gets at least one a run
    and none can use up the others' time. Returns the rows removed by table,
    and the tables whose last batch was full: rows may still be overdue there.
    """
    deadline = monotonic() + PURGE_SECONDS
    purged = {name: 0 for name in purges}
    behind = dict(purges)
    while behind:
        for name, purge in list(behind.items()):
            count = purge()
            purged[name] += count
            if count < batch_size:
                del behind[name]
        if monotonic() >= deadline:
            break
    return purged, set(behind)
