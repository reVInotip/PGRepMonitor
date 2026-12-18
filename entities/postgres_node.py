from itertools import count
from pathlib import Path

from config.config_entities.role import Role
from config.connection_info import ConnectionInfo
from config.node_config import NodeConfig
from engine.IEngine import IEngine
from entities.postgres_shutdown_mode import PostgresShutdownMode
from executor.postgres_executor import PostgresExecutor
from postgres_config.postgres_config import PostgresConfig, PostgresConfigType
from utils.logger import get_logger
from utils.tree import TreeNode

logger = get_logger(__name__)

class PostgresNode(TreeNode):
    __id_gen = count(start=1)

    @staticmethod
    def is_node_master(node_conf: NodeConfig):
        return node_conf.role == "master"

    def __init__(
            self,
            node_config: NodeConfig,
            data_path: Path,
            bins_path: Path,
            engine: IEngine,
            conninfo: ConnectionInfo,
            inner_conninfo: ConnectionInfo
        ):
        super().__init__()
        self.config = node_config
        self.data_path = data_path
        self.bins_path = bins_path
        self.engine = engine
        self.inner_conninfo = inner_conninfo
        self.conninfo = conninfo
        self.__id = next(self.__id_gen)
    
    @property
    def name(self) -> str:
        return self.config.name

    @property
    def connect_to(self) -> str | None:
        return self.config.connect_to

    def configure_node(self, connect_to: ConnectionInfo | None = None):
        logger.info(f"Configure node {self.__id} ({self.config.name})...")

        logger.debug(f"Writing {PostgresConfigType.POSTGRESQL_CONF}")
        postgres_conf = PostgresConfig(self.config, self.data_path).get_postgres_config_str()
        logger.debug(f"{postgres_conf}")
        self.engine.write_file(
            host=self.conninfo.host,
            port=self.conninfo.port,
            content=postgres_conf,
            rewrite=True,
            filepath=Path(self.data_path, PostgresConfigType.POSTGRESQL_CONF)
        )

        logger.debug(f"Writing {PostgresConfigType.PG_HBA_CONF}")
        postgres_conf = PostgresConfig(self.config, self.data_path).get_pg_hba_config_str()
        self.engine.write_file(
            host=self.conninfo.host,
            port=self.conninfo.port,
            content=postgres_conf,
            filepath=Path(self.data_path, PostgresConfigType.PG_HBA_CONF)
        )

        if self.config.role in [Role.REPLICA, Role.LAST_REPLICA]:
            logger.debug(f"Writing {PostgresConfigType.POSTGRESQL_AUTO_CONF}")
            postgres_conf = PostgresConfig(self.config, self.data_path) \
                .get_postgres_auto_config_str(connect_to=connect_to)
            self.engine.write_file(
                host=self.conninfo.host,
                port=self.conninfo.port,
                content=postgres_conf,
                rewrite=True,
                filepath=Path(self.data_path, PostgresConfigType.POSTGRESQL_AUTO_CONF)
            )

        logger.info(f"Node {self.__id} configured successfully")

    def init_node(self, connect_to: ConnectionInfo | None = None):
        logger.info(f"Init node {self.__id}...")
        executor = PostgresExecutor(host=self.conninfo.host,
                                    port=self.conninfo.port,
                                    engine=self.engine,
                                    data_path=self.bins_path)

        match (self.config.role):
            case Role.MASTER:
                executor.initdb(postgres_data_path=self.data_path)
            case Role.REPLICA | Role.LAST_REPLICA:
                slot_name = f"slot_{self.__id}"
                executor.pg_basebackup(
                    host=connect_to.host,
                    port=connect_to.port,
                    slot_name=slot_name,
                    postgres_data_path=self.data_path)
        logger.info(f"Node {self.__id} initialized successfully")

    def start_node(self):
        logger.info(f"Start node {self.__id}...")
        executor = PostgresExecutor(host=self.conninfo.host,
                                    port=self.conninfo.port,
                                    engine=self.engine,
                                    data_path=self.bins_path)

        env = {"LD_LIBRARY_PATH": f"{self.bins_path}/lib/"}
        executor.pg_ctl_start(options="-d 2", postgres_data_path=self.data_path, env=env)
        logger.info(f"Node {self.__id} started successfully")

    def stop_node(self, mode: PostgresShutdownMode = PostgresShutdownMode.SMART):
        logger.info(f"Stop node {self.__id}...")
        executor = PostgresExecutor(host=self.conninfo.host,
                                    port=self.conninfo.port,
                                    engine=self.engine,
                                    data_path=self.bins_path)

        env = {"LD_LIBRARY_PATH": f"{self.bins_path}/lib/"}
        executor.pg_ctl_stop(options="-d 2", postgres_data_path=self.data_path, mode=mode, env=env)
        logger.info(f"Node {self.__id} stopped successfully")

    def rm_pgdata(self):
        logger.info(f"Remove pgdata on node {self.__id}...")
        self.engine.rminode(
            host=self.conninfo.host,
            port=self.conninfo.port,
            path=self.data_path)
        logger.info(f"Pgdata on node {self.__id} removed successfully")

    def is_master(self):
        return self.config.role == Role.MASTER

    def is_replica(self):
        return self.config.role == Role.REPLICA

    def is_last_replica(self):
        return self.config.role == Role.LAST_REPLICA
