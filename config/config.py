from dataclasses import dataclass
import json
from pathlib import Path

from config.cluster_config import ClusterConfig

@dataclass(frozen=True)
class Config:
    path_to_source: Path
    inner_path_to_source: Path
    path_to_build_dir: Path
    path_to_bins: Path
    path_to_pgdata: Path
    cluster: ClusterConfig

    @classmethod
    def from_json(cls, json_str: str) -> Config:
        data = json.loads(json_str)
        data["cluster"] = ClusterConfig.from_json(data["cluster"])

        return cls(**data)