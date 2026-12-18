from enum import StrEnum


class PostgresShutdownMode(StrEnum):
    SMART = "smart",
    FAST = "fast",
    IMMEDIATE = "immediate"
