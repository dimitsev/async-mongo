import asyncio
import argparse
import atexit
import logging
import pathlib
import signal

from .parent import ProcessingService
from .logging import DEFAULT_LOG_PATH, setup_logging, install_asyncio_exception_handler


def serve(
    rpc_bind: str,
    rpc_port: int,
    stream_bind: str,
    stream_port: int,
    log_file: str | pathlib.Path | None = None,
):
    r"""Start the NAS processing server. Blocks until SIGINT/SIGTERM.

    Run from the command line::

        async-mongo-serve --rpc-port 5000

    Logs and unpropagated exceptions are written to `log_file` (default
    `~/.async-mongo/server.log`) and mirrored to stderr. On startup, an
    existing log is preserved as `<log_file>.previous`."""
    
    from sipyco.asyncio_tools import atexit_register_coroutine
    from sipyco.pc_rpc import Server as RPCServer

    log_path = pathlib.Path(log_file) if log_file is not None else DEFAULT_LOG_PATH
    log = setup_logging(log_path)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    install_asyncio_exception_handler(loop, log)
    atexit.register(loop.close)

    service = ProcessingService(loop)

    rpc_server = RPCServer({"processing": service}, allow_parallel=True)
    loop.run_until_complete(rpc_server.start(rpc_bind, rpc_port))
    atexit_register_coroutine(rpc_server.stop, loop=loop)

    stream_server = loop.run_until_complete(
        asyncio.start_server(service._streamer, stream_bind, stream_port)
    )

    log.info("server ready: rpc=%s:%d, stream=%s:%d", rpc_bind, rpc_port, stream_bind, stream_port)

    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, shutdown.set)
    try:
        loop.run_until_complete(shutdown.wait())
    except Exception:
        log.exception("serve(): unhandled exception in main loop")
        raise
    finally:
        log.info("server shutting down")
        stream_server.close()
        loop.run_until_complete(stream_server.wait_closed())


def _cli():
    parser = argparse.ArgumentParser(description="async_mongo NAS processing server")
    parser.add_argument("--rpc-bind", default="0.0.0.0", help="RPC bind address (default: 0.0.0.0)")
    parser.add_argument("--rpc-port", type=int, default=5555, help="RPC port (default: 5555)")
    parser.add_argument("--stream-bind", default="0.0.0.0", help="Stream bind address (default: 0.0.0.0)")
    parser.add_argument("--stream-port", type=int, default=5556, help="Stream port (default: 5556)")
    parser.add_argument("--log-file", default=str(DEFAULT_LOG_PATH), help=f"Log file path (default: {DEFAULT_LOG_PATH})")
    args = parser.parse_args()
    serve(
        rpc_bind = args.rpc_bind,
        rpc_port = args.rpc_port,
        stream_bind = args.stream_bind,
        stream_port = args.stream_port,
        log_file = args.log_file,
    )


if __name__ == "__main__":
    _cli()
