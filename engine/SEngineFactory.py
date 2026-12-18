from config.config import Config
from engine.DockerEngine import DockerEngine
from engine.IEngine import IEngine

class UnknownEngineException(Exception):
    def __init__(self, engine_type: str):
        message = f"Unknown engine: {engine_type}"
        super().__init__(message)

class SEngineFactory:

    @staticmethod
    def create_engine(config: Config, engine_type: str) -> IEngine:
        match (engine_type):
            case "docker_local":
                return DockerEngine(config=config)
            case _:
                raise UnknownEngineException(engine_type)