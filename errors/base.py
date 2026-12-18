class AppError(Exception):
    """Base application error. Does not depend on engine/executor."""

    def __init__(self, message: str, hint: str | None = None, stderr: str | None = None):
        self.message = message
        self.hint = hint
        self.stderr = stderr
        full = message
        if hint:
            full += f"\nHint: {hint}"
        super().__init__(full)


class AppErrorGroup(AppError):
    """For cases where several errors need to be grouped together."""
    pass