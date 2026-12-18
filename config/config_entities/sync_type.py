from enum import StrEnum


class SyncType(StrEnum):
    BASE = "base",
    QUORUM = "quorum",
    PRIORITY = "priority"
