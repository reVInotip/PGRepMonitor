from dataclasses import dataclass
from typing import Any


@dataclass
class ConnectionInfo:
    host: str
    port: int

    @classmethod
    def from_json(cls, json_data: Any) -> ConnectionInfo:
        return cls(**json_data)