from pathlib import Path

from config.connection_info import ConnectionInfo
from engine.IEngine import IEngine
from errors.base import AppError
from executor.executor_errors import ExecutorError
from utils.logger import get_logger

logger = get_logger(__name__)


class PsqlError(ExecutorError):
    pass


class PsqlExecutor:
    """Runs psql in the container identified by (host, port) and connects
    to the target node given per-query.

    - (host, port)      — where psql is executed (usually the observer container).
    - target_conninfo   — where psql connects to (`-h`, `-p`).
    """

    def __init__(self, host: str, port: int, engine: IEngine, data_path: Path):
        self.__engine = engine
        self.__host = host
        self.__port = port
        self.__psql_path = Path(data_path, "bin", "psql")

    @property
    def host(self) -> str:
        return self.__host

    @property
    def port(self) -> int:
        return self.__port

    def psql_argv(
        self,
        target_conninfo: ConnectionInfo,
        sql: str,
        user: str = "ubuntu",
        db: str = "postgres",
    ) -> list[str]:
        """argv of psql itself; `-h`/`-p` come from `target_conninfo`."""
        return [
            str(self.__psql_path),
            "-h", target_conninfo.host,
            "-p", str(target_conninfo.port),
            "-U", user,
            "-d", db,
            "-x", "-c", sql,
        ]

    def run(self, target_conninfo: ConnectionInfo, sql: str) -> str:
        """Execute `sql` via psql against `target_conninfo`. Returns stdout."""
        try:
            stdout, _ = self.__engine.exec_cmd(
                host=self.__host,
                port=self.__port,
                cmd=self.psql_argv(target_conninfo, sql),
            )
            return stdout
        except AppError as e:
            raise PsqlError(
                message=f"psql against `{target_conninfo.host}` failed: {_first_line(e.stderr or '')}",
                hint="Check that the target node is up and accepts connections "
                     "(listen_addresses, pg_hba.conf, port 5432 reachable from "
                     f"`{self.__host}`).",
                stderr=e.stderr,
            ) from e

    # Convenience queries
    def pg_stat_replication(self, target_conninfo: ConnectionInfo) -> str:
        return self.run(target_conninfo, "select * from pg_stat_replication;")

    def pg_stat_wal_receiver(self, target_conninfo: ConnectionInfo) -> str:
        return self.run(
            target_conninfo,
            "select status, receive_start_lsn, received_lsn, latest_end_lsn, "
            "last_msg_send_time, last_msg_receipt_time "
            "from pg_stat_wal_receiver;",
        )

    def replica_lag(self, target_conninfo: ConnectionInfo) -> str:
        return self.run(
            target_conninfo,
            "select pg_is_in_recovery() as in_recovery, "
            "pg_last_wal_receive_lsn() as last_received_lsn, "
            "pg_last_wal_replay_lsn() as last_replayed_lsn, "
            "pg_last_xact_replay_timestamp() as last_xact_replay_timestamp;",
        )


def _first_line(text: str) -> str:
    for line in (text or "").splitlines():
        if line.strip():
            return line.strip()
    return "<empty stderr>"