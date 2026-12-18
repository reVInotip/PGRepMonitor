from enum import StrEnum


class WaitFor(StrEnum):
    WRITE = "write"
    FLUSH = "flush"
    APPLY = "apply"