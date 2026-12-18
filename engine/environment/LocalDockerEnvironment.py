from os import getenv
from pathlib import Path
import subprocess
from typing import Any, Callable
from engine.engine_errors import EngineError
from engine.environment.IEnvironment import IEnvironment
from utils.errors_parser import parse_docker_error
from utils.logger import get_logger

logger = get_logger(__name__)

class LocalDockerEnvironment(IEnvironment):
    _instance = None
    uid = getenv("UID") or str(1000)
    gid = getenv("GID") or str(1000)

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def __init__(
        self,
        count_replicas: int,
        path_to_source: Path,
        inner_path_to_source: Path,
        path_to_bins: Path,
        path_to_build_dir: Path
    ):
        self.__env = {\
            "PATH_TO_SOURCE": str(path_to_source),
            "INNER_PATH_TO_SOURCE": str(inner_path_to_source),
            "PATH_TO_BUILD_DIR": str(path_to_build_dir),
            "PATH_TO_BINS": str(path_to_bins),
            "COUNT_REPLICAS": str(count_replicas),
            "START_PORT": str(10000),
            "END_PORT": str(10000 + count_replicas),
            "LD_LIBRARY_PATH": "",
            "UID": self.uid,
            "GID": self.gid
        }

        self.exec_cmd(cmd=["mkdir", "-p", "./pg-bin"], error_msg="Can not create local directory for binaries", env=None)
        self.exec_cmd(cmd=["mkdir", "-p", "./pg-build"], error_msg="Can not create local directory for build", env=None)
        self.__containers_created = len(self.get_container_names()) > 1

    def get_container_names(self) -> list[str]:
        out, _ = self.exec_cmd(
            cmd=["docker", "compose", "ps", "--format", '"{{.Name}}"'],
            env=self.__env,
            error_msg="Can not get container names"
        )
        out = out.split("\n")
        out = [item.replace('"', "") for item in out]
        out = [item for item in out if len(item) > 0 and "template" not in item]

        return out

    def create_containers(self):
        if self.__containers_created:
            return

        self.exec_cmd(
            cmd=["docker", "compose", "up", "-d"],
            env=self.__env,
            error_msg="Failed to create containers"
        )
        self.__containers_created = True

    def destroy_containers(self):
        if not self.__containers_created:
            return
        
        self.exec_cmd(
            cmd=["docker", "compose", "down", "-v"],
            env=self.__env,
            error_msg="Failed to destroy containers"
        )
        self.__containers_created = False

    def exec_cmd(
        self, cmd: list[str],
        error_msg: str,
        input: str | None = None,
        env: dict[str, Any] | None = None,
        error_parser: Callable[[str, list[str], str], Exception] | None = None,
    ) -> tuple[str, str]:
        logger.debug(f"Running command {' '.join(cmd)}")
        try:
            result = subprocess.run(
                cmd, env=env, check=True, capture_output=True,
                input=input.encode() if input is not None else None
            )
            stdout, stderr = result.stdout.decode(), result.stderr.decode()
            logger.debug(f"Command {' '.join(cmd)} finished\nstdout: {stdout}\nstderr: {stderr}")
            return stdout, stderr
        except subprocess.CalledProcessError as e:
            stderr = e.stderr.decode(errors="replace") if e.stderr else ""
            parser = error_parser or parse_docker_error
            raise parser(stderr, cmd, error_msg) from e
        except FileNotFoundError as e:
            # The docker binary itself is not in PATH
            raise EngineError(
                message=f"Cannot run `{cmd[0]}`: executable not found",
                hint="Make sure Docker is installed and `docker` is in PATH.",
            ) from e
