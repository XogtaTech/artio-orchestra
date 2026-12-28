"""A database or a broker that does not answer, told apart from everything
else that can go wrong with one.

An outage passes by itself, and whoever waits for its end finds everything as
it was. A password that is refused does not, nor does a database that is not
there: for those the process has to end and be started with other settings.
"""

import re
import time
from typing import Any, Dict, Optional

import psycopg
from psycopg.conninfo import conninfo_to_dict

#: A connection that has silently gone must fail in time.
_NETWORK = {
    "connect_timeout": 10, "keepalives": 1, "keepalives_idle": 10, "keepalives_interval": 5, "keepalives_count": 3,
    "tcp_user_timeout": 20_000,
}

# What a server says to a client it does not let in, now or later. libpq gives
# no code for it: the text is all there is.
_REFUSED = re.compile(
    r"authentication failed|no password supplied|no pg_hba\.conf entry|(role|database) \".*\" does not exist"
    r"|certificate|permission denied for database|not permitted to log in",
    re.IGNORECASE)

#: After a failover the old primary can take connections and refuse to write.
_READ_ONLY = "25006"


class BrokerUnavailable(RuntimeError):
    """Kafka did not take, give or commit something, and may in a while."""


#: An OperationalError by its class, and none that waiting helps: a statement
#: somebody cancelled, a lock not given, a statement too large.
_NO_OUTAGE = re.compile(r"^(28|3D|54)|^(57014|55P03)$")

#: How long a server may take over one answer. One that has taken a
#: connection and hangs would hold the process for ever.
ANSWER_SECONDS = 60.0


def is_outage(error: BaseException) -> bool:
    """By the SQLSTATE where there is one. libpq gives none for a connection
    that was not made, and what the server said then is in its language: a
    refusal that is not recognised counts as an outage, which is why the
    Agent says again and again that it waits, and what to look at."""
    if isinstance(error, BrokerUnavailable):
        return True
    if not isinstance(error, psycopg.Error):
        return False
    if error.sqlstate:
        return error.sqlstate == _READ_ONLY or (
            isinstance(error, psycopg.OperationalError) and not _NO_OUTAGE.search(error.sqlstate))
    return isinstance(error, (psycopg.OperationalError, psycopg.InterfaceError)) and not _REFUSED.search(str(error))


class AnsweringConnection(psycopg.Connection):
    """A connection that is given up when an answer takes too long."""

    #: None: however long it takes, as for DDL.
    answer_seconds: Optional[float] = ANSWER_SECONDS

    def wait(self, gen, *arguments, **keywords):
        if self.answer_seconds is None:
            return super().wait(gen, *arguments, **keywords)
        return super().wait(self._in_time(gen, time.monotonic() + self.answer_seconds), *arguments, **keywords)

    def _in_time(self, gen, until: float):
        try:
            wanted = next(gen)
            while True:
                ready = yield wanted
                if not ready and time.monotonic() > until:
                    self.pgconn.finish()
                    raise psycopg.OperationalError(
                        "the server has not answered for {:g} seconds".format(self.answer_seconds))
                wanted = gen.send(ready)
        except StopIteration as done:
            return done.value


def connect(dsn: str, answer_seconds: Optional[float] = ANSWER_SECONDS, **keywords: Any) -> AnsweringConnection:
    """psycopg.connect, with limits on how long it and what follows can hang.
    What the DSN itself says about them stands. A DSN from a file is read
    again: its password can have changed."""
    reread = getattr(dsn, "reread", None)
    dsn = reread() if reread is not None else dsn
    said = conninfo_to_dict(dsn)
    network: Dict[str, Any] = {name: value for name, value in _NETWORK.items() if name not in said}
    connection = AnsweringConnection.connect(dsn, **{**network, **keywords})
    connection.answer_seconds = answer_seconds
    return connection
