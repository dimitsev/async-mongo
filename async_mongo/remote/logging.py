import asyncio
import logging
import os
import pathlib


# resolves to `<repo>/docker/logs/server.log`. Inside the docker
# container this lands on the host via the bind mount in `compose.yaml`,
# so logs survive `docker-compose up -d --force-recreate`. The parent
# directory is auto-created by `setup_logging`.
DEFAULT_LOG_PATH = pathlib.Path(__file__).resolve().parents[2] / "docker" / "logs" / "server.log"

LOG_FORMAT = "%(asctime)s %(levelname)-8s [%(name)s] %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def _rotate_existing(log_path: pathlib.Path) -> pathlib.Path:
    r"""If `log_path` exists, rename it to `<log_path>.previous`, overwriting
    any pre-existing `.previous`. Returns the path of the previous log."""
    previous = log_path.with_name(log_path.name + ".previous")
    if log_path.exists():
        os.replace(log_path, previous)
    return previous


def setup_logging(log_path: pathlib.Path) -> logging.Logger:
    r"""Configure logging to both `log_path` and stderr, formatted identically.
    Rotates `log_path` once at startup: if it exists, it's renamed to
    `<name>.previous` (clobbering any prior `.previous`).

    Returns the `async_mongo.server` logger. Other modules should obtain
    loggers via `logging.getLogger("async_mongo.<sub>")`; they all
    propagate to the root and end up in the same sinks."""

    log_path = pathlib.Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    previous = _rotate_existing(log_path)

    formatter = logging.Formatter(fmt=LOG_FORMAT, datefmt=DATE_FORMAT)

    file_handler = logging.FileHandler(log_path, mode="w")
    file_handler.setFormatter(formatter)

    stream_handler = logging.StreamHandler()  # stderr
    stream_handler.setFormatter(formatter)

    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for h in list(root.handlers):
        root.removeHandler(h)
    root.addHandler(file_handler)
    root.addHandler(stream_handler)

    log = logging.getLogger("async_mongo.server")
    log.info("logging to %s (previous run preserved at %s)", log_path, previous)
    return log


def install_asyncio_exception_handler(
    loop: asyncio.AbstractEventLoop,
    log: logging.Logger,
) -> None:
    r"""Route asyncio's unhandled-task and unhandled-callback exceptions
    (the ones that would otherwise only surface as stderr warnings or be
    swallowed entirely) to `log`. Without this, `loop.create_task(...)`
    coroutines that raise without being awaited - here, `_aborter` and
    `_streamer` - go silent."""

    def handler(loop, context):
        message = context.get("message", "asyncio: unhandled exception")
        exc = context.get("exception")
        extras = {k: v for k, v in context.items() if k not in ("message", "exception")}
        if exc is not None:
            log.error("%s | %r", message, extras, exc_info=(type(exc), exc, exc.__traceback__))
        else:
            log.error("%s | %r", message, extras)

    loop.set_exception_handler(handler)
