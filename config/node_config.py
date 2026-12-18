from dataclasses import dataclass
from pathlib import Path
from textwrap import dedent
from typing import Any

from config.config_entities.role import Role
from config.config_entities.sync_type import SyncType
from config.config_entities.wait_for import WaitFor
from config.connection_info import ConnectionInfo


@dataclass
class NodeConfig:
    name: str
    role: Role
    logging: bool

    sync_type: SyncType | None = None
    count_sync: int | None = None
    sync_standby_names: list[str] | None = None
    wait_for: WaitFor | None = None
    cascade_sync_replication: bool = False

    count_replicas: int | None = None
    max_connections: int | None = None
    connect_to: str | None = None

    @classmethod
    def from_json(cls, json_data: Any) -> NodeConfig:
        config = cls(**json_data)
        config.__validate_config()
        return config

    def __validate_config(self):
        if self.sync_type == SyncType.BASE.value and (self.count_sync is not None or self.wait_for is None):
            raise ValueError(
                f"Invalid sync configuration in node {self.name}: base type of sync replication can not contains count_sync value"
            )
        elif not all(value is None for value in [self.sync_type, self.sync_standby_names, self.wait_for]) and \
            not all(value is not None for value in [self.sync_type, self.sync_standby_names, self.wait_for]):
            raise ValueError(
                dedent(
                    f"""
                    Invalid sync configuration in node {self.name}: sync_type, sync_standby_names and wait_for
                    should be None or not None together (except base sync replication case)
                    """
                )
            )

        if self.role in ["replica", "last_replica"] and not self.connect_to:
            raise ValueError(f"{self.name} must have connect_to")

        self.__validate_param_values()

    def __validate_param_values(self):
        if self.count_sync is not None and self.count_sync < 0:
            raise ValueError("Invalid count_sync: should be bigger or equal then zero")

        if self.count_replicas is not None and self.count_replicas <= 0:
            raise ValueError("Invalid count_replicas: should be bigger then zero")

        if self.max_connections is not None and self.max_connections <= 0:
            raise ValueError("Invalid max_connections: should be bigger then zero")