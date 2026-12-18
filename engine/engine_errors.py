from errors.base import AppError


class EngineError(AppError):
    """Base class for engine/environment errors."""


class ContainerNotFoundError(EngineError):
    pass

class DockerNotRunningError(EngineError):
    pass

class DockerPermissionError(EngineError):
    pass

class DockerComposeError(EngineError):
    pass


class ExecCommandError(EngineError):
    """Command inside the container exited with a non-zero code."""

class CommandNotFoundError(ExecCommandError):
    pass

class SharedLibraryError(ExecCommandError):
    pass

class PermissionDeniedError(ExecCommandError):
    pass

class NoSpaceLeftError(ExecCommandError):
    pass

class BuildError(ExecCommandError):
    pass

class PgdataExistsError(ExecCommandError):
    pass