
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from config.node_config import NodeConfig

@dataclass(frozen=True)
class ClusterConfig:
    nodes: list[NodeConfig]

    @classmethod
    def from_json(cls, json_data: Any) -> ClusterConfig:
        nodes: list[NodeConfig] = []
        for node in json_data["nodes"]:
            nodes.append(NodeConfig.from_json(json_data=node))

        return cls(nodes)
