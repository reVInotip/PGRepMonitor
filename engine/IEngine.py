from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from config.connection_info import ConnectionInfo


class IEngine(ABC):

    @property
    @abstractmethod
    def observer_conninfo(self) -> ConnectionInfo:
        pass

    @property
    @abstractmethod
    def nodes_conninfo(self) -> list[ConnectionInfo]:
        pass

    @property
    @abstractmethod
    def nodes_inner_conninfo(self) -> list[ConnectionInfo]:
        pass

    @property
    @abstractmethod
    def nodes(self) -> list[str]:
        pass

    @abstractmethod
    def exec_cmd(
        self,
        host: str,
        port: int,
        cmd: list[str],
        cmd_prefix: list[str] | None = None,
        input: str | None = None,
        env: dict[str, Any] | None = None
    ):
        pass

    @abstractmethod
    def write_file(
        self,
        host: str,
        port: int,
        content: str,
        filepath: Path,
        rewrite: bool = False,
        env: dict[str, Any] | None = None
    ):
        pass

    @abstractmethod
    def mkdir(
        self,
        host: str,
        port: int,
        path: Path,
        parents: bool = True,
        env: dict[str, Any] | None = None
    ):
        pass

    @abstractmethod
    def rminode(
        self,
        host: str,
        port: int,
        path: Path,
        recursive: bool = True,
        force: bool = False,
        env: dict[str, Any] | None = None
    ):
        pass

    @abstractmethod
    def set_dir_for_exec_cmd(self, path: Path | None):
        pass

    @abstractmethod
    def create(self):
        pass

    @abstractmethod
    def destroy(self):
        pass
