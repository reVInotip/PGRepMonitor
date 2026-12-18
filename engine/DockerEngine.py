from pathlib import Path
import shlex
from typing import Any
from config.config import Config
from config.connection_info import ConnectionInfo
from engine.IEngine import IEngine
from engine.environment.LocalDockerEnvironment import LocalDockerEnvironment
from engine.exceptions import NotFoundNodesError, NotFoundObserverError
from utils.errors_parser import parse_exec_error
from utils.logger import get_logger

logger = get_logger(__name__)

class DockerEngine(IEngine):
    def __init__(self, config: Config, local: bool = True):
        if local:
            self.__environment = LocalDockerEnvironment(
                count_replicas=len(config.cluster.nodes) - 1,
                path_to_source=config.path_to_source,
                inner_path_to_source=config.inner_path_to_source,
                path_to_bins=config.path_to_bins,
                path_to_build_dir=config.path_to_build_dir
            )
        self.__dir_to_exec_cmd: Path | None = None
        self._bins_lib_dir = f"{config.path_to_bins}/lib/"

    @property
    def nodes(self) -> list[str]:
        return self.__environment.get_container_names() 

    @property
    def observer_conninfo(self) -> ConnectionInfo:
        for container in self.nodes:
            if "observer" in container:
                return ConnectionInfo(host=container, port=-1)

        raise NotFoundObserverError()

    @property
    def nodes_conninfo(self) -> list[ConnectionInfo]:
        nodes = [
            ConnectionInfo(host=container, port=-1)
            for container in self.nodes
            if "observer" not in container
        ]

        if len(nodes) == 0:
            raise NotFoundNodesError()

        return nodes

    @property
    def nodes_inner_conninfo(self) -> list[ConnectionInfo]:
        nodes = [
            ConnectionInfo(host=container, port=5432)
            for container in self.nodes
            if "observer" not in container
        ]

        if len(nodes) == 0:
            raise NotFoundNodesError()

        return nodes
    
    def create(self):
        logger.info("Prepare environment...")
        self.__environment.create_containers()
        logger.info("Environment created")

    def destroy(self):
        logger.info("Destroy environment...")
        self.__environment.destroy_containers()
        logger.info("Environment destroyed")

    def set_dir_for_exec_cmd(self, path: Path | None):
        self.__dir_to_exec_cmd = path

    def exec_cmd(
        self,
        host: str,
        port: int,
        cmd: list[str],
        cmd_prefix: list[str] | None = None,
        input: str | None = None,
        env: dict[str, Any] | None = None
    ):
        cmd_str = shlex.join(cmd)

        docker_cmd = ["docker", "exec", "-i", "-u",
                      f"{self.__environment.uid}:{self.__environment.gid}"]
        
        if self.__dir_to_exec_cmd:
            docker_cmd += ["-w", f"{self.__dir_to_exec_cmd}"]
        if cmd_prefix is not None:
            # If a prefix (e.g. tmux/watch) is used, the whole `docker exec ... bash -c '<cmd>'`
            # must be a single shell-quoted argument for the prefix's shell.
            docker_cmd = [*cmd_prefix, *docker_cmd]
            docker_cmd += [host, "bash", "-c", shlex.quote(cmd_str)]
        else:
            docker_cmd += [host, "bash", "-c", cmd_str]

        lib_dir = self._bins_lib_dir

        def _parser(stderr: str, _cmd: list[str], _err: str) -> Exception:
            return parse_exec_error(stderr, _cmd, host=host, lib_dir=lib_dir)

        self.__environment.exec_cmd(
            cmd=docker_cmd,
            env=env,
            error_msg="Can not exec command",
            input=input,
            error_parser=_parser,
        )

    def write_file(
        self,
        host: str,
        port: int,
        content: str,
        filepath: Path,
        rewrite: bool = False,
        env: dict[str, Any] | None = None
    ):
        operator = ">" if rewrite else ">>"
        cmd = ["bash", "-c", f"cat {operator} {shlex.quote(str(filepath))}"]
        self.exec_cmd(host=host, port=port, cmd=cmd, env=env, input=content)

    def mkdir(
        self,
        host: str,
        port: int,
        path: Path,
        parents: bool = True,
        env: dict[str, Any] | None = None
    ):
        cmd = ["mkdir"]
        if parents:
            cmd.append("-p")
        cmd.append(str(path))
        self.exec_cmd(host=host, port=port, cmd=cmd, env=env)

    def rminode(
        self,
        host: str,
        port: int,
        path: Path,
        recursive: bool = True,
        force: bool = False,
        env: dict[str, Any] | None = None
    ):
        cmd = ["rm"]
        if recursive:
            cmd.append("-r")
        if force:
            cmd.append("-f")

        cmd.append(str(path))
        self.exec_cmd(host=host, port=port, cmd=cmd, env=env)

