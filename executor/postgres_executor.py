import re
from pathlib import Path
from typing import Any

from engine.IEngine import IEngine
from entities.postgres_shutdown_mode import PostgresShutdownMode
from errors.base import AppError
from executor.executor_errors import (
    ExecutorError, InitDbError, PgBaseBackupError, PgHbaError,
    ReplicationSlotError, PgConnectionError, PgCtlError,
)
from utils.logger import get_logger

logger = get_logger(__name__)


_PG_ERROR_PATTERNS = [
    (re.compile(r"no pg_hba\.conf entry for host \"(?P<host>[^\"]+)\", "
                r"user \"(?P<user>[^\"]+)\", database \"(?P<db>[^\"]+)\""),
     PgHbaError,
     "The master does not allow {user}@{host} to connect to {db}. Check pg_hba.conf on the master "
     "(a line like `host replication all 0.0.0.0/0 trust` is required).",
     ),
    (re.compile(r"replication slot \"(?P<slot>[^\"]+)\" already exists"),
     ReplicationSlotError,
     "Slot {slot} already exists on the master. Drop it or recreate the environment (`-e`).",
     ),
    (re.compile(r"could not connect to server|connection to server .* failed|"
                r"FATAL:\s+the database system is starting up|"
                r"FATAL:\s+the database system is shutting down"),
     PgConnectionError,
     "Could not connect to the master. Make sure it is running, listens on `listen_addresses`, "
     "and port 5432 is reachable from the replica container.",
     ),
    (re.compile(r"FATAL:\s+(?P<msg>.+)"),
     PgBaseBackupError,
     "Postgres returned FATAL: {msg}. See the master log.",
     ),
]

_PG_CTL_PATTERNS = [
    (re.compile(r"pg_ctl: another server might be running|"
                r"pg_ctl: server is running|"
                r"is already running"),
     PgCtlError,
     "The server is already running (or a stale lock file exists). Check `pg_ctl status` "
     "and `postmaster.pid`.",
     ),
    (re.compile(r"pg_ctl: could not start server|"
                r"pg_ctl: cannot start server"),
     PgCtlError,
     "pg_ctl could not start the server. See the log in pgdata (logfile) or run with `-l`.",
     ),
    (re.compile(r"pg_ctl: PID file .* does not exist|"
                r"pg_ctl: no server running"),
     PgCtlError,
     "The server is not running. This is expected for stop but not for start.",
     ),
]


def _first_line(text: str) -> str:
    for line in (text or "").splitlines():
        line = line.strip()
        if line:
            return line
    return "<empty stderr>"


def _match(patterns, stderr: str, base_msg: str):
    for pattern, exc_cls, hint in patterns:
        m = pattern.search(stderr or "")
        if m:
            kwargs = {k: v for k, v in m.groupdict().items() if v is not None}
            try:
                hint_fmt = hint.format(**kwargs)
            except (KeyError, IndexError):
                hint_fmt = hint
            return exc_cls(message=f"{base_msg}: {_first_line(stderr)}",
                           hint=hint_fmt, stderr=stderr)
    return None


class PostgresExecutor:

    def __init__(self, host: str, port: int, engine: IEngine, data_path: Path):
        self.__engine = engine
        self.__host = host
        self.__port = port
        self.__bin_path = Path(data_path, "bin")

    def _run(self, cmd: list[str], *, base_msg: str,
             patterns, exc_default, env: dict[str, Any] | None = None):
        try:
            self.__engine.exec_cmd(host=self.__host, port=self.__port, cmd=cmd, env=env)
        except AppError as e:
            # e.stderr is populated by the engine; do domain-level interpretation here
            stderr = e.stderr or ""
            parsed = _match(patterns, stderr, base_msg)
            if parsed is not None:
                raise parsed from e
            raise exc_default(message=f"{base_msg}: {_first_line(stderr)}",
                              hint=e.hint, stderr=stderr) from e

    def pg_basebackup(self, host: str, port: int, slot_name: str, postgres_data_path: Path):
        cmd = [str(Path(self.__bin_path, "pg_basebackup")), "-h", host, "-p", str(port),
               "-P", "-C", "-S", f"{slot_name}", "-v", "-D", str(postgres_data_path), "-R"]
        env = {"LD_LIBRARY_PATH": f"{self.__bin_path.parent}/lib/"}
        self._run(cmd, base_msg=f"pg_basebackup to `{host}:{port}` failed",
                  patterns=_PG_ERROR_PATTERNS, exc_default=PgBaseBackupError, env=env)

    def initdb(self, postgres_data_path: Path):
        cmd = [str(Path(self.__bin_path, "initdb")), "-D", str(postgres_data_path)]
        env = {"LD_LIBRARY_PATH": f"{self.__bin_path.parent}/lib/"}
        self._run(cmd, base_msg="initdb failed",
                  patterns=_PG_ERROR_PATTERNS, exc_default=InitDbError, env=env)

    def pg_ctl_start(self, options: str, postgres_data_path: Path,
                     env: dict[str, Any] | None = None):
        cmd = [str(Path(self.__bin_path, "pg_ctl")), "start",
               "-D", str(postgres_data_path), "-o", f"'{options}'", "-l", str(Path(postgres_data_path, "..", "postgres_init.log"))]
        self._run(cmd, base_msg="pg_ctl start failed",
                  patterns=_PG_CTL_PATTERNS, exc_default=PgCtlError, env=env)

    def pg_ctl_stop(self, options: str, postgres_data_path: Path, mode: PostgresShutdownMode,
                    env: dict[str, Any] | None = None):
        cmd = [str(Path(self.__bin_path, "pg_ctl")), "stop", "-m", mode.value,
               "-D", str(postgres_data_path), "-o", f"'{options}'"]
        self._run(cmd, base_msg="pg_ctl stop failed",
                  patterns=_PG_CTL_PATTERNS, exc_default=PgCtlError, env=env)