from enum import StrEnum
from pathlib import Path
from textwrap import dedent

from config.connection_info import ConnectionInfo
from config.node_config import NodeConfig
from config.config_entities.wait_for import WaitFor

class PostgresConfigType(StrEnum):
    POSTGRESQL_CONF = "postgresql.conf"
    POSTGRESQL_AUTO_CONF = "postgresql.auto.conf"
    PG_HBA_CONF = "pg_hba.conf"

class PostgresConfig:

    def __init__(self, node_config: NodeConfig, pgdata: Path):
        self.name = node_config.name
        self.wal_level = "replica"
        self.max_wal_senders = node_config.count_replicas \
            if node_config.count_replicas is not None else 10
        self.max_connections = node_config.max_connections \
            if node_config.max_connections is not None else 10

        self.__enable_logging = False
        if node_config.logging:
            self.log_replication_commands = "on"
            self.log_min_messages = "debug2"
            self.logging_collector = "on"
            self.log_directory = pgdata
            self.log_filename = "postgres.log"
            self.log_destination = "stderr"
            self.__enable_logging = True

        self.__enable_sync_rep = \
            node_config.sync_standby_names is not None \
            and node_config.wait_for is not None \
            and node_config.sync_type is not None

        if self.__enable_sync_rep:
            self.synchronous_standby_names = self.__build_sync_standby_names(node_config=node_config)
            self.synchronous_commit = self.__build_synchronous_commit(node_config=node_config)

        self.cascade_sync_replication = "on" if node_config.cascade_sync_replication else "off"

    def __build_sync_standby_names(self, node_config: NodeConfig):
        names = ", ".join(node_config.sync_standby_names)

        if node_config.sync_type == "base":
            return names
        elif node_config.sync_type == "priority":
            return f"FIRST {node_config.count_sync} ({names})"
        else:
            return f"ANY {node_config.count_sync} ({names})"

    def __build_synchronous_commit(self, node_config: NodeConfig):
        match node_config.wait_for:
            case WaitFor.WRITE:
                return "remote_write"
            case WaitFor.FLUSH:
                return "on"
            case WaitFor.APPLY:
                return "remote_apply"

    def get_postgres_config_str(self) -> str:
        config = \
            dedent(f"""
            listen_addresses='*'
            wal_level={self.wal_level}
            max_wal_senders={self.max_wal_senders}
            max_connections={self.max_connections}
            """)
        
        if self.__enable_logging:
            config += \
                dedent(f"""
                log_replication_commands={self.log_replication_commands}
                log_min_messages={self.log_min_messages}
                logging_collector={self.logging_collector}
                log_directory='{self.log_directory}'
                log_filename='{self.log_filename}'
                log_destination={self.log_destination}
                """)

        if self.__enable_sync_rep:
            config += \
                dedent(f"""
                synchronous_standby_names='{self.synchronous_standby_names}'
                synchronous_commit={self.synchronous_commit}
                cascade_sync_replication={self.cascade_sync_replication}
                """)

        return config

    def get_postgres_auto_config_str(self, connect_to: ConnectionInfo | None = None) -> str:
        return (
            f"primary_conninfo='host={connect_to.host} port={connect_to.port} user=ubuntu "
            f"application_name={self.name} replication=true'"
        )

    def get_pg_hba_config_str(self) -> str:
        return "host replication all 0.0.0.0/0 trust\n" + \
                "host all all 0.0.0.0/0 trust\n"