import re

from engine.engine_errors import (
    ContainerNotFoundError,
    DockerNotRunningError,
    DockerPermissionError,
    DockerComposeError,
    ExecCommandError,
    CommandNotFoundError,
    PgdataExistsError,
    SharedLibraryError,
    PermissionDeniedError,
    NoSpaceLeftError,
    BuildError,
)


_DOCKER_PATTERNS = [
    (re.compile(r"Cannot connect to the Docker daemon|Is the docker daemon running"),
     DockerNotRunningError,
     "Docker daemon is not running. Start Docker and retry.",
     ),
    (re.compile(r"permission denied while trying to connect to the Docker daemon|"
                r"Got permission denied while trying to connect to the Docker daemon"),
     DockerPermissionError,
     "No permission to access the Docker socket. Add your user to the `docker` group or use sudo.",
     ),
    (re.compile(r"No such container|is not running"),
     ContainerNotFoundError,
     "Container not found or not running. Check `docker compose ps` and run with `-e` if needed.",
     ),
    (re.compile(r"No such service|no configuration file provided|"
                r"services\.\w+ must be a mapping"),
     DockerComposeError,
     "docker compose error: check docker-compose.yml and environment variables.",
     ),
]


_EXEC_PATTERNS = [
    (
        re.compile(r"error while loading shared libraries: (?P<lib>[^:]+):"),
        SharedLibraryError,
        "A shared library is missing. Make sure LD_LIBRARY_PATH points to {lib_dir} "
        "or that the libraries are installed.",
    ),
    (
        re.compile(r"(?P<cmd>[\w./-]+): command not found|"
                r"(?P<cmd2>[\w./-]+): No such file or directory"),
        CommandNotFoundError,
        "Command not found. Check the binaries path (PATH_TO_BINS) and that sources are built "
        "(`--rebuild`).",
    ),
    (
        re.compile(r"Permission denied"),
        PermissionDeniedError,
        "Permission denied for a file/directory. Check UID/GID and permissions on pgdata/pg-bin.",
    ),
    (
        re.compile(r"No space left on device"),
        NoSpaceLeftError,
        "No space left on device. Free up some space and retry.",
    ),
    (
        re.compile(r"make(\[\d+\])?: \*\*\* .*Error \d+|"
                r"configure: error:"),
        BuildError,
        "Build failed. See the log above (configure/make).",
    )
]


def _format_hint(template: str, **kwargs) -> str:
    try:
        return template.format(**kwargs)
    except (KeyError, IndexError):
        return template


def parse_docker_error(stderr: str, cmd: list[str], error_msg: str) -> Exception:
    """Parse stderr from docker/docker compose. Returns a ready-to-raise exception."""
    text = stderr or ""
    for pattern, exc_cls, hint in _DOCKER_PATTERNS:
        if pattern.search(text):
            return exc_cls(
                message=f"{error_msg}: {_first_line(text)}",
                hint=hint,
                stderr=text,
            )
    return DockerComposeError(
        message=f"{error_msg}: {_first_line(text)}",
        hint="Could not recognize the docker error. See stderr above.",
        stderr=text,
    )


def parse_exec_error(
    stderr: str,
    cmd: list[str],
    host: str,
    lib_dir: str | None = None,
) -> Exception:
    """Parse stderr from a command executed inside a container. Returns a ready-to-raise exception."""
    text = stderr or ""
    for pattern, exc_cls, hint in _EXEC_PATTERNS:
        m = pattern.search(text)
        if m:
            kwargs = {k: v for k, v in m.groupdict().items() if v is not None}
            if "lib" in kwargs and lib_dir:
                kwargs["lib_dir"] = lib_dir
            return exc_cls(
                message=f"Command `{' '.join(cmd)}` failed on `{host}`: {_first_line(text)}",
                hint=_format_hint(hint, **kwargs),
                stderr=text,
            )
    return ExecCommandError(
        message=f"Command `{' '.join(cmd)}` failed on `{host}`: {_first_line(text)}",
        hint="See stderr above. The command may have been called with wrong arguments.",
        stderr=text,
    )


def _first_line(text: str) -> str:
    for line in (text or "").splitlines():
        line = line.strip()
        if line:
            return line
    return "<empty stderr>"