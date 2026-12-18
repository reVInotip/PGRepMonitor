from errors.base import AppError


class ExecutorError(AppError):
    """Base class for domain-level executor errors."""


class InitDbError(ExecutorError):
    pass


class PgBaseBackupError(ExecutorError):
    pass

class PgHbaError(PgBaseBackupError):
    pass

class ReplicationSlotError(PgBaseBackupError):
    pass

class PgConnectionError(PgBaseBackupError):
    pass


class PgCtlError(ExecutorError):
    pass