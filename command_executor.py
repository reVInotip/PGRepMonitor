from argparse import ArgumentParser, Namespace
from typing import Any, Generator, Literal

from config.config import Config
from engine.IEngine import IEngine
from engine.SEngineFactory import SEngineFactory
from entities.postgres_cluster import PostgresCluster
from entities.postgres_node import PostgresNode
from entities.postgres_shutdown_mode import PostgresShutdownMode
from errors.base import AppError
from utils.logger import get_logger
from view.SViewFactory import SViewFactory

logger = get_logger(__name__)

class CommandExecutor:
    namespace: Namespace

    engine: IEngine | None = None
    postgres_cluster: PostgresCluster | None = None

    def __init__(
        self, config: Config,
        parser: ArgumentParser,
        engine_type: str = "docker_local",
        view_type: str = "tmux"
    ):
        self._config = config
        self._engine_type = engine_type
        self._view_type = view_type

        parser.add_argument(
            '-r', '--rebuild',
            action='store_true',
            help='If set PostgreSQL sources will be rebuild'
        )

        parser.add_argument(
            '-e', '--env',
            action='store_true',
            help='If set new environment will be created'
        )

        parser.add_argument(
            '-i', '--init',
            action='store_true',
            help='If set PostgreSQL cluster will be init'
        )

        parser.add_argument(
            '-d', '--debug',
            action='store_true',
            help='If set PostgreSQL cluster will be started in debug mode'
        )

        parser.add_argument(
            '-s', '--shutdown',
            action='store_true',
            help='If set environment will be destroyed'
        )

        parser.add_argument(
            '-dc', '--destroy-cluster',
            action='store_true',
            help='If set PostgreSQL cluster will be destroyed'
        )

        parser.add_argument(
            '-st', '--start',
            action='store_true',
            help='If set PostgreSQL cluster will be started'
        )

        parser.add_argument(
            '-sp', '--stop',
            action='store_true',
            help='If set PostgreSQL cluster will be stopped'
        )

        parser.add_argument(
            '-spn', '--stop-node',
            type=str,
            help='If set PostgreSQL node will be stopped'
        )

        parser.add_argument(
            '-stn', '--start-node',
            type=str,
            help='If set PostgreSQL node will be started'
        )

        parser.add_argument(
            '-v', '--view',
            action='store_true',
            help='Create view (defaults tmux) for watching replication in cluster'
        )

        self.namespace = parser.parse_args()

    def __prepare_engine(self) -> IEngine:
        if self.engine is None:
            self.engine = SEngineFactory.create_engine(config=self._config, engine_type=self._engine_type)

        return self.engine

    def __prepare_postgres_cluster(self) -> PostgresCluster:
        if self.postgres_cluster is None:
            self.postgres_cluster = PostgresCluster(config=self._config, engine=self.engine)
    
        return self.postgres_cluster

    def get_generator(self) -> Generator[bool, Any, Literal[False]]:
        if self.namespace.env:
            result = self.create_environment()
            yield result

        if self.namespace.destroy_cluster:
            result = self.destroy_cluster()
            yield result

        if self.namespace.shutdown:
            result = self.destroy_environment()
            yield result
        
        if self.namespace.rebuild:
            result = self.rebuild_sources(debug=self.namespace.debug)
            yield result

        if self.namespace.init:
            result = self.init_nodes()
            yield result

        if self.namespace.start:
            result = self.start_cluster()
            yield result

        if self.namespace.stop:
            result = self.stop_cluster()
            yield result

        if self.namespace.start_node is not None:
            result = self.start_node(name=self.namespace.start_node)
            yield result

        if self.namespace.stop_node is not None:
            result = self.stop_node(name=self.namespace.stop_node)
            yield result

        if self.namespace.view:
            result = self.create_view()
            yield result

        yield False

    def create_environment(self) -> bool:
        self.__prepare_engine()

        logger.info("Execute command: 'create environment'")
        self.engine.create()
        logger.info("Command: 'create environment' finished")

        return False

    def destroy_environment(self) -> bool:
        self.__prepare_engine()

        logger.info("Execute command: 'destroy environment'")
        self.engine.destroy()
        logger.info("Command: 'destroy environment' finished")

        return False

    def destroy_cluster(self) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info("Execute command: 'destroy cluster'")
        for node in self.postgres_cluster.bfs():
            postgres_node: PostgresNode = node

            try:
                postgres_node.stop_node(mode=PostgresShutdownMode.IMMEDIATE)
            except AppError as e:
                logger.warning(e.message)
            
            try:
                postgres_node.rm_pgdata()
            except AppError as e:
                logger.warning(e.message)

        logger.info("Command: 'destroy cluster' finished")

        return False

    def rebuild_sources(self, debug: bool) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info("Execute command: 'rebuild sources'")
        self.postgres_cluster.build_sources(debug=debug)
        logger.info("Command: 'rebuild sources' finished")

        return True

    def init_nodes(self) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info("Execute command: 'init nodes'")
        self.postgres_cluster.init_nodes()
        logger.info("Command: 'init nodes' finished")

        return False

    def start_cluster(self) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info("Execute command: 'start cluster'")
        self.postgres_cluster.start()
        logger.info("Command: 'start cluster' finished")

        return False

    def stop_cluster(self) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info("Execute command: 'stop cluster'")
        self.postgres_cluster.stop()
        logger.info("Command: 'stop cluster' finished")

        return False

    def start_node(self, name: str) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info(f"Execute command: 'start node' for node {name}")
        postgres_node: PostgresNode | None = None

        for node in self.postgres_cluster.nodes:
            if node.name == name:
                postgres_node = node

        if postgres_node is None:
            logger.warning(f"Not found node with name - {name} in cluster")
            logger.error(f"Command: 'start node' for node {name} failed")

            return False

        postgres_node.start_node()

        logger.info(f"Command: 'start node' for node {name} finished")

        return False

    def stop_node(self, name: str) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info(f"Execute command: 'stop node' for node {name}")
        postgres_node: PostgresNode | None = None

        for node in self.postgres_cluster.nodes:
            if node.name == name:
                postgres_node = node

        if postgres_node is None:
            logger.warning(f"Not found node with name - {name} in cluster")
            logger.error(f"Command: 'stop node' for node {name} failed")

            return False

        postgres_node.stop_node()
        
        logger.info(f"Command: 'stop node' for node {name} finished")

        return False

    def create_view(self) -> bool:
        self.__prepare_engine()
        self.__prepare_postgres_cluster()

        logger.info("Execute command: 'create view'")
        view = SViewFactory.create_view(view_type=self._view_type, postgres_cluster=self.postgres_cluster)
        view.show_nodes()
        logger.info("Command: 'create view' finished")

        return False
