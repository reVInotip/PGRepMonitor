import subprocess

from config.connection_info import ConnectionInfo
from entities.postgres_cluster import PostgresCluster
from entities.postgres_node import PostgresNode
from executor.psql_executor import PsqlExecutor
from utils.logger import get_logger

logger = get_logger(__name__)


class TmuxView:
    def __init__(self, postgres_cluster: PostgresCluster):
        self.cluster = postgres_cluster
        self.engine = postgres_cluster.engine
        self.psql = PsqlExecutor(
            host=self.engine.observer_conninfo.host,
            port=self.engine.observer_conninfo.port,
            engine=self.engine,
            data_path=postgres_cluster.path_to_bins,
        )
        self.session = "postgres_monitor"
        self.window = f"{self.session}:0"

    # --- tmux primitives (no SQL) ---------------------------------------

    @property
    def watch_prefix(self) -> list[str]:
        return ["watch", "-d", "-n", "2"]

    def kill_session(self) -> None:
        subprocess.run(
            ["tmux", "kill-session", "-t", self.session],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def select_tiled_layout(self) -> None:
        subprocess.run(
            ["tmux", "select-layout", "-t", self.window, "tiled"],
            check=True,
        )

    def attach(self) -> None:
        subprocess.run(["tmux", "attach", "-t", self.session], check=True)

    # --- SQL panes (via engine.exec_cmd + cmd_prefix) --------------------

    def _spawn_sql_pane(
        self,
        tmux_cmd: list[str],
        target_conninfo: ConnectionInfo,
        sql: str,
    ) -> None:
        """Run `tmux <tmux_cmd> watch ... psql ...` via engine.exec_cmd.

        `-d` on new-session/split-window makes tmux fork and return, so
        exec_cmd is not blocked by the long-running `watch`.
        """
        self.engine.exec_cmd(
            host=self.psql.host,
            port=self.psql.port,
            cmd=self.psql.psql_argv(target_conninfo, sql),
            cmd_prefix=["tmux", *tmux_cmd, *self.watch_prefix],
        )

    def create_session_with_watch(
        self,
        target_conninfo: ConnectionInfo,
        sql: str,
    ) -> None:
        self._spawn_sql_pane(
            ["new-session", "-d", "-s", self.session, "-n", "PG_Monitor"],
            target_conninfo,
            sql,
        )

    def split_pane_with_watch(
        self,
        split_dir: str,
        target_pane: str,
        target_conninfo: ConnectionInfo,
        sql: str,
    ) -> None:
        self._spawn_sql_pane(
            ["split-window", split_dir, "-d", "-t", target_pane],
            target_conninfo,
            sql,
        )

    # --- orchestration ---------------------------------------------------

    def show_nodes(self) -> None:
        nodes = list(self.cluster.bfs())
        if not nodes:
            raise RuntimeError("Cluster has no nodes")

        master: PostgresNode = next(n for n in nodes if n.is_master())

        self.kill_session()
        self.create_session_with_watch(
            master.inner_conninfo,
            "select * from pg_stat_replication;",
        )

        idx = 1
        for node in nodes:
            if node is master:
                continue
            postgres_node: PostgresNode = node

            if postgres_node.is_last_replica():
                sql = (
                    "select pg_is_in_recovery() as in_recovery, "
                    "pg_last_wal_receive_lsn() as last_received_lsn, "
                    "pg_last_wal_replay_lsn() as last_replayed_lsn, "
                    "pg_last_xact_replay_timestamp() as last_xact_replay_timestamp;"
                )
            else:
                sql = (
                    "select * from pg_stat_replication;"
                )

            split_dir = "-v" if idx % 2 == 1 else "-h"
            self.split_pane_with_watch(
                split_dir,
                f"{self.window}.{idx - 1}",
                postgres_node.inner_conninfo,
                sql,
            )
            self.select_tiled_layout()
            idx += 1

        self.select_tiled_layout()
        self.attach()
