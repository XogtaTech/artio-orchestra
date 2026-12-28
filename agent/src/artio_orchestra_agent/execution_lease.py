"""How the replicas of an Agent, and the process after this one, know that
this one lives.

A local job lives and dies with the Agent process that started it, as far as
its outcome goes: nobody else can say how it ended. The bus gives a dispatch
to another replica when its lease there runs out, or a partition moves,
whether or not that process is still at work on it. So the journal has a
lease of its own, which this renews from a thread for as long as the process
lives, however long its loop waits for a broker or a job.
"""

import logging
import threading
from typing import Callable
from uuid import uuid4

import psycopg

from artio_orchestra_kafka.outage import connect as network_connect

LOGGER = logging.getLogger(__name__)


class ExecutionLease:
    def __init__(
        self,
        dsn: str,
        seconds: float = 60.0,
        connect: Callable = network_connect,
    ) -> None:
        self._dsn = dsn
        self._connect = connect
        self._renew_seconds = seconds / 4
        self.seconds = seconds
        #: How long this process has to have seen a lease run out before it
        #: takes an execution over. A holder that could not reach the database
        #: renews within this once it can.
        self.patience_seconds = seconds / 2
        self.owner = "agent-{}".format(uuid4())
        # A connection that has silently gone must fail in time for another to
        # renew the lease before it runs out.
        patience = max(1, int(self._renew_seconds))
        self._network = {
            "connect_timeout": max(2, patience), "keepalives": 1, "keepalives_idle": patience,
            "keepalives_interval": max(1, patience // 3), "keepalives_count": 3,
            "tcp_user_timeout": patience * 1000, "answer_seconds": max(1.0, self._renew_seconds),
        }
        self._over = threading.Event()
        self._thread = threading.Thread(target=self._keep, name="execution-lease", daemon=True)

    def start(self) -> "ExecutionLease":
        self._thread.start()
        return self

    def _keep(self) -> None:
        connection = None
        while not self._over.wait(self._renew_seconds):
            try:
                if connection is None or connection.closed:
                    connection = self._connect(self._dsn, autocommit=True, **self._network)
                connection.execute(
                    "UPDATE agent_executions SET lease_expires_at = now() + %s * interval '1 second' "
                    "WHERE owner = %s AND status = 'ACTIVE'", (self.seconds, self.owner))
            except psycopg.Error as error:
                LOGGER.warning("the leases of this Agent's executions were not renewed: %s", type(error).__name__)
                if connection is not None:
                    connection.close()
                connection = None
        if connection is not None:
            connection.close()

    def close(self) -> None:
        """Let go of what is left, so that the next process need not wait."""
        if self._over.is_set():
            return
        self._over.set()
        if self._thread.is_alive():
            self._thread.join(timeout=5)
        try:
            with self._connect(self._dsn, autocommit=True, **self._network) as connection:
                connection.execute(
                    "UPDATE agent_executions SET owner = '', lease_expires_at = NULL "
                    "WHERE owner = %s AND status = 'ACTIVE'", (self.owner,))
        except psycopg.Error as error:
            LOGGER.warning("the leases of this Agent's executions run out by themselves: %s", type(error).__name__)
