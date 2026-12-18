import os
from pathlib import Path

from config.config import Config
from engine.IEngine import IEngine
from entities.postgres_node import PostgresNode
from utils.logger import get_logger
from utils.tree import Tree

logger = get_logger(__name__)

class PostgresCluster(Tree):

    def __init__(self, config: Config, engine: IEngine):
        self.config = config.cluster
        self.engine = engine
        self.path_to_source = config.inner_path_to_source
        self.path_to_build_dir = config.path_to_build_dir
        self.path_to_bins = config.path_to_bins
        self.path_to_pgdata = config.path_to_pgdata
        self.nodes = self.__build_nodes()

        super().__init__(self.nodes)

    def __build_nodes(self) -> list[PostgresNode]:
        nodes: list[PostgresNode] = []
        replica_index = 0

        for node_conf, (conninfo, inner_conninfo) in \
            zip(self.config.nodes, zip(self.engine.nodes_conninfo, self.engine.nodes_inner_conninfo)):
            
            node = PostgresNode(node_conf, self.path_to_pgdata, self.path_to_bins, self.engine, conninfo=conninfo, inner_conninfo=inner_conninfo)
            nodes.append(node)

            if not node.is_master():
                replica_index += 1

        return nodes

    def build_sources(self, debug=False):
        logger.info("Create directory for building")
        self.engine.mkdir(host=self.engine.observer_conninfo.host, port=self.engine.observer_conninfo.port, path=self.path_to_build_dir)
        self.engine.set_dir_for_exec_cmd(path=self.path_to_build_dir)

        logger.info("Running configure...")
        configure_cmd = [f"{self.path_to_source}/configure", f"--prefix={self.path_to_bins}", "--without-icu"]
        env = None
        if debug:
            configure_cmd.extend(["--enable-cassert", "--enable-debug"])
            env = {"CFLAGS": "-ggdb -Og -g3 -fno-omit-frame-pointer"}
        
        self.engine.exec_cmd(host=self.engine.observer_conninfo.host, port=self.engine.observer_conninfo.port, cmd=configure_cmd, env=env)
        logger.info("Configure success")

        logger.info("Build Postgres...")
        build_cmd = ["make", "-j8", "world-bin"]
        self.engine.exec_cmd(host=self.engine.observer_conninfo.host, port=self.engine.observer_conninfo.port, cmd=build_cmd, env=env)
        logger.info("Build success")

        logger.info("Install Postgres...")
        install_cmd = ["make", "-j8", "install-world"]
        self.engine.exec_cmd(host=self.engine.observer_conninfo.host, port=self.engine.observer_conninfo.port, cmd=install_cmd, env=env)
        logger.info("Install success")

        self.engine.set_dir_for_exec_cmd(path=None)

    def init_nodes(self):
        logger.info("Running cluster initialization...")
        
        for node in self.bfs():
            postgres_node: PostgresNode = node

            if postgres_node.is_master():
                postgres_node.init_node()
                postgres_node.configure_node()
            else:
                parent: PostgresNode = self.find_parent_node(postgres_node.name)
                postgres_node.init_node(connect_to=parent.inner_conninfo)
                postgres_node.configure_node(connect_to=parent.inner_conninfo)
            
            postgres_node.start_node()

        logger.info("Cluster initialized")

    def start(self):
        logger.info("Starting cluster...")
        for node in self.bfs():
            postgres_node: PostgresNode = node
            postgres_node.start_node()
        logger.info("Cluster started")

    def stop(self, check: bool = False):
        logger.info("Stopping cluster...")
        for node in self.bfs():
            postgres_node: PostgresNode = node
            postgres_node.stop_node()
        logger.info("Cluster stopped")

    def remove_pgdata(self, check: bool = False):
        logger.info("Remove pgdata on nodes...")
        for node in self.bfs():
            postgres_node: PostgresNode = node
            postgres_node.rm_pgdata()
        logger.info("Pgdata removed successfully")