from enum import StrEnum

class Role(StrEnum):
    MASTER = "master"
    REPLICA = "replica"
    LAST_REPLICA = "last_replica"
