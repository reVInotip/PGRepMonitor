from engine.engine_errors import EngineError


class NotFoundObserverError(EngineError):
    def __init__(self):
        super().__init__(
            message="Not found observer in list of created containers",
            hint="The environment does not seem to be created. Run with the `-e` flag.",
        )


class NotFoundNodesError(EngineError):
    def __init__(self):
        super().__init__(
            message="Not found nodes in list of created containers",
            hint="The environment does not seem to be created. Run with the `-e` flag.",
        )