"""A database or a broker that does not answer, told apart from everything
else that can go wrong with one.

An outage passes by itself, and whoever waits for its end finds everything as
it was. A password that is refused does not, nor does a database that is not
there: for those the process has to end and be started with other settings.
"""

import re
from typing import Any, Dict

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


def is_outage(error: BaseException) -> bool:
    if isinstance(error, BrokerUnavailable):
        return True
    if not isinstance(error, psycopg.Error):
        return False
    if error.sqlstate == _READ_ONLY:
        return True
    return isinstance(error, (psycopg.OperationalError, psycopg.InterfaceError)) and not (
        (error.sqlstate or "").startswith("28") or _REFUSED.search(str(error)))


def connect(dsn: str, **keywords: Any) -> "psycopg.Connection[Any]":
    """psycopg.connect, with limits on how long it and what follows can hang.
    What the DSN itself says about them stands."""
    said = conninfo_to_dict(dsn)
    network: Dict[str, Any] = {name: value for name, value in _NETWORK.items() if name not in said}
    return psycopg.connect(dsn, **{**network, **keywords})
